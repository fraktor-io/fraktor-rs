// SPDX-License-Identifier: Apache-2.0
//! One trial of `fraktor-rs` in this process. `Trial.scala` is the same for the JVM.

use std::{
  num::NonZeroUsize,
  panic::{set_hook, take_hook},
  sync::atomic::{AtomicBool, Ordering::Relaxed},
  thread::sleep,
  time::Instant,
};

use serde_json::{json, Value};

use super::{
  cold,
  fraktor_backend::{Executor, FraktorClassic, FraktorTyped},
  plan::{Plan, Suite, COLD_START, RESOURCES},
  process_usage::ProcessUsage,
  protocol::Backend,
  scenarios::{hold_actors, mpsc_contention, ping_pong, spawn_lifecycle, tell_throughput, Repeat},
  stream::Streams,
  tail,
};

/// Whether any thread panicked. The actor runtime catches the panics of its workers.
static PANICKED: AtomicBool = AtomicBool::new(false);

struct Sampler<'a> {
  plan: &'a Plan,
  progress: &'a dyn Fn(),
  result: Option<(Vec<f64>, Value)>,
}

impl Repeat for Sampler<'_> {
  fn repeat(&mut self, mut work: impl FnMut()) {
    let mut batch = || {
      work();
      (self.progress)();
    };
    let warm_up = Instant::now();
    (0..self.plan.warm_up_batches).for_each(|_| batch());
    let warm_up = warm_up.elapsed();
    let (before, start) = (ProcessUsage::read(), Instant::now());
    let samples = (0..self.plan.samples)
      .map(|_| {
        let start = Instant::now();
        (0..self.plan.batches_per_sample).for_each(|_| batch());
        start.elapsed().as_nanos() as f64 / self.plan.batches_per_sample as f64
      })
      .collect();
    let (wall, after) = (start.elapsed(), ProcessUsage::read());
    let figures = json!({
      "measured_batches": self.plan.measured_batches(),
      "wall_ns": wall.as_nanos() as f64,
      "cpu_user_ns": (after.user - before.user).as_nanos() as f64,
      "cpu_system_ns": (after.system - before.system).as_nanos() as f64,
      "warm_up_ms": warm_up.as_millis() as f64,
    });
    self.result = Some((samples, figures));
  }
}

/// A fixed number of batches, without any measurement.
struct Batches<'a> {
  count: usize,
  progress: &'a dyn Fn(),
}

impl Repeat for Batches<'_> {
  fn repeat(&mut self, mut batch: impl FnMut()) {
    for _ in 0..self.count {
      batch();
      (self.progress)();
    }
  }
}

/// What a trial measures, started.
enum Workloads {
  Actors(Box<dyn Backend>),
  Streams(Streams),
}

impl Workloads {
  fn run(&mut self, name: &str, batches: &mut impl Repeat) -> Result<(), String> {
    let unknown = || format!("unknown trial {name:?}");
    match self {
      | Self::Actors(backend) => match name {
        | "ping_pong" => ping_pong(batches, backend.as_mut()),
        | "tell_throughput" => tell_throughput(batches, backend.as_mut()),
        | "mpsc_contention" => mpsc_contention(batches, backend.as_mut()),
        | "spawn_lifecycle" => spawn_lifecycle(batches, backend.as_mut()),
        | _ => return Err(unknown()),
      },
      | Self::Streams(streams) => streams.run(name, batches).ok_or_else(unknown)?,
    }
    Ok(())
  }

  /// Runs `holding` while `count` actors or streams are idle.
  fn hold(&mut self, count: usize, holding: impl FnOnce()) {
    match self {
      | Self::Actors(backend) => hold_actors(backend.as_mut(), count, holding),
      | Self::Streams(streams) => streams.hold(count, holding),
    }
  }

  fn shutdown(self) {
    match self {
      | Self::Actors(backend) => backend.shutdown(),
      | Self::Streams(streams) => streams.shutdown(),
    }
  }
}

fn resources(suite: Suite, workloads: &mut Workloads, plan: &Plan, progress: &dyn Fn()) -> Result<Value, String> {
  for scenario in suite.mixed() {
    workloads.run(scenario.id, &mut Batches { count: plan.memory_batches, progress })?;
  }
  let mut idle = 0.0;
  workloads.hold(plan.held, || {
    progress();
    // Lets the workers park, and the JIT compiler of a JVM finish.
    sleep(plan.settle);
    let (before, start) = (ProcessUsage::read(), Instant::now());
    sleep(plan.idle);
    let after = ProcessUsage::read();
    let cpu = after.user + after.system - before.user - before.system;
    idle = cpu.as_secs_f64() / start.elapsed().as_secs_f64() * 100.0;
    progress();
  });
  let mut figures = json!({ "idle_cpu_pct": idle, "max_rss_kib": ProcessUsage::read().max_rss_kib });
  figures[format!("held_{}", suite.held())] = json!(plan.held);
  Ok(figures)
}

fn measure_batches(
  suite: Suite,
  mut workloads: Workloads,
  name: &str,
  plan: &Plan,
  progress: &dyn Fn(),
) -> Result<(Vec<f64>, Value), String> {
  progress();
  let result = if name == RESOURCES {
    Some((Vec::new(), resources(suite, &mut workloads, plan, progress)?))
  } else {
    let mut sampler = Sampler { plan, progress, result: None };
    workloads.run(name, &mut sampler)?;
    sampler.result
  };
  progress();
  workloads.shutdown();
  result.ok_or_else(|| format!("{name} ran no batches"))
}

/// Returns what belongs into the output besides the names.
fn measure(suite: Suite, name: &str, plan: &Plan, progress: &dyn Fn()) -> Result<Value, String> {
  let executor = Executor::ForkJoin(NonZeroUsize::MIN);
  let workloads = match suite {
    | Suite::Classic => Workloads::Actors(Box::new(FraktorClassic::new(executor))),
    | Suite::Typed => Workloads::Actors(Box::new(FraktorTyped::new(executor))),
    | Suite::Stream => Workloads::Streams(Streams::new()),
    | Suite::Tail => {
      let (latencies, figures) = tail::measure(name, plan, progress)?;
      return Ok(json!({ "samples_ns": [], "latency_ns": latencies, "figures": figures }));
    },
    | Suite::Cold => {
      let figures = match plan.actors(name) {
        | Some(count) => cold::density(count, plan, progress)?,
        | None if name == COLD_START => cold::first_reply(|| println!("{}", cold::FIRST_REPLY))?,
        | None => return Err(format!("unknown trial {name:?}")),
      };
      return Ok(json!({ "samples_ns": [], "figures": figures }));
    },
  };
  let (samples, figures) = measure_batches(suite, workloads, name, plan, progress)?;
  Ok(json!({ "samples_ns": samples, "figures": figures }))
}

/// Measures the trial `name` of `suite`. It panics when a message or an element is lost, a
/// reply is late or an actor does not stop, and calls `progress` after every batch and every phase.
pub(super) fn run(suite: Suite, name: &str, plan: &Plan, progress: &dyn Fn()) -> Result<Value, String> {
  let report_panic = take_hook();
  set_hook(Box::new(move |panic| {
    PANICKED.store(true, Relaxed);
    report_panic(panic);
  }));
  let mut output = measure(suite, name, plan, progress)?;
  if PANICKED.load(Relaxed) {
    return Err("a thread of the implementation panicked".into());
  }
  output["implementation"] = json!(suite.implementations()[0].name);
  output["trial"] = json!(name);
  Ok(output)
}
