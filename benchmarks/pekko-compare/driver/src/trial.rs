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
  fraktor_backend::{Executor, FraktorClassic, FraktorTyped},
  plan::{Plan, Suite, RESOURCES},
  process_usage::ProcessUsage,
  protocol::Backend,
  scenarios::{hold_actors, mpsc_contention, ping_pong, spawn_lifecycle, tell_throughput, Repeat},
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

fn resources(backend: &mut dyn Backend, plan: &Plan, progress: &dyn Fn()) -> Value {
  let mut batches = Batches { count: plan.memory_batches, progress };
  ping_pong(&mut batches, backend);
  tell_throughput(&mut batches, backend);
  let mut idle = 0.0;
  hold_actors(backend, plan.actors, || {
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
  json!({ "held_actors": plan.actors, "idle_cpu_pct": idle, "max_rss_kib": ProcessUsage::read().max_rss_kib })
}

fn measure(suite: Suite, name: &str, plan: &Plan, progress: &dyn Fn()) -> Result<(Vec<f64>, Value), String> {
  let executor = Executor::ForkJoin(NonZeroUsize::MIN);
  let mut backend: Box<dyn Backend> = match suite {
    | Suite::Classic => Box::new(FraktorClassic::new(executor)),
    | Suite::Typed => Box::new(FraktorTyped::new(executor)),
  };
  progress();
  let mut sampler = Sampler { plan, progress, result: None };
  match name {
    | "ping_pong" => ping_pong(&mut sampler, backend.as_mut()),
    | "tell_throughput" => tell_throughput(&mut sampler, backend.as_mut()),
    | "mpsc_contention" => mpsc_contention(&mut sampler, backend.as_mut()),
    | "spawn_lifecycle" => spawn_lifecycle(&mut sampler, backend.as_mut()),
    | RESOURCES => sampler.result = Some((Vec::new(), resources(backend.as_mut(), plan, progress))),
    | _ => return Err(format!("unknown trial {name:?}")),
  }
  progress();
  backend.shutdown();
  sampler.result.ok_or_else(|| format!("{name} ran no batches"))
}

/// Measures `name`, a scenario or [`RESOURCES`]. It panics when a message is lost, a reply is late
/// or an actor does not stop, and calls `progress` after every batch and every phase.
pub(super) fn run(suite: Suite, name: &str, plan: &Plan, progress: &dyn Fn()) -> Result<Value, String> {
  let report_panic = take_hook();
  set_hook(Box::new(move |panic| {
    PANICKED.store(true, Relaxed);
    report_panic(panic);
  }));
  let (samples, figures) = measure(suite, name, plan, progress)?;
  if PANICKED.load(Relaxed) {
    return Err("a thread of the implementation panicked".into());
  }
  Ok(json!({ "implementation": suite.fraktor(), "trial": name, "samples_ns": samples, "figures": figures }))
}
