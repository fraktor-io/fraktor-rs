// SPDX-License-Identifier: Apache-2.0

use std::{
  thread::sleep,
  time::{Duration, Instant},
};

use super::{
  backends::{tokio_runtime, BackendFactory},
  counting_allocator::{stop_counting, HeapCounters},
  process_usage::ProcessUsage,
  protocol::{Backend, Workload, ELEMENTS},
  scenarios::{hold_streams, run_workload, Repeat},
};

/// How much is measured.
pub(super) struct Plan {
  pub smoke:          bool,
  /// How many processes measure each implementation.
  pub trials:         usize,
  pub streams:        usize,
  pub idle:           Duration,
  pub warm_up:        usize,
  pub memory_batches: usize,
  pub cpu_batches:    usize,
}

impl Plan {
  pub fn full() -> Self {
    Self {
      smoke:          false,
      trials:         25,
      streams:        1_000,
      idle:           Duration::from_millis(200),
      warm_up:        3,
      memory_batches: 4,
      cpu_batches:    20,
    }
  }

  pub fn smoke() -> Self {
    Self {
      smoke:          true,
      trials:         5,
      streams:        16,
      idle:           Duration::from_millis(50),
      warm_up:        1,
      memory_batches: 1,
      cpu_batches:    1,
    }
  }
}

/// A workload whose memory and CPU time are measured, with the names of its figures.
pub(super) struct Measured {
  workload:        Workload,
  pub allocs:      &'static str,
  pub bytes:       &'static str,
  pub load:        &'static str,
  pub cost:        &'static str,
  pub sys_ratio:   &'static str,
  /// Wall time per element, from which the rate of the workload is computed.
  pub ns_per_elem: &'static str,
}

macro_rules! measured {
  ($id:literal, $workload:expr) => {
    Measured {
      workload:    $workload,
      allocs:      concat!($id, "_allocs_per_elem"),
      bytes:       concat!($id, "_bytes_per_elem"),
      load:        concat!($id, "_cpu_pct"),
      cost:        concat!($id, "_cpu_ms_per_1m_elem"),
      sys_ratio:   concat!($id, "_sys_ratio_pct"),
      ns_per_elem: concat!($id, "_ns_per_elem"),
    }
  };
}

pub(super) const MEASURED: [Measured; 6] = [
  measured!("linear_pipeline", Workload::LinearPipeline),
  measured!("bounded_backpressure", Workload::BoundedBackpressure),
  measured!("map_async", Workload::MapAsync),
  measured!("map_async_unordered", Workload::MapAsyncUnordered),
  measured!("batch", Workload::Batch),
  measured!("conflate", Workload::Conflate),
];

/// The figures of one trial, by name.
pub(super) type Figures = Vec<(&'static str, f64)>;

/// Reads `read` before and after the measured batches of a scenario.
struct Sampler<T> {
  warm_up: usize,
  batches: usize,
  read:    fn() -> T,
  sample:  Option<(T, T)>,
}

impl<T> Repeat for Sampler<T> {
  fn repeat(&mut self, mut batch: impl FnMut()) {
    for _ in 0..self.warm_up {
      batch();
    }
    let before = (self.read)();
    for _ in 0..self.batches {
      batch();
    }
    self.sample = Some((before, (self.read)()));
  }
}

/// What `read` answers before and after `batches` runs of `workload`.
fn sample<T>(backend: &mut dyn Backend, workload: Workload, plan: &Plan, batches: usize, read: fn() -> T) -> (T, T) {
  let mut sampler = Sampler { warm_up: plan.warm_up, batches, read, sample: None };
  run_workload(&mut sampler, backend, workload);
  sampler.sample.expect("a scenario runs its batches")
}

/// Runs `measure` between the start of an implementation and its complete stop,
/// the Tokio runtime included.
fn with_backend<T>(factory: BackendFactory, measure: impl FnOnce(&mut dyn Backend) -> T) -> T {
  let runtime = tokio_runtime("resource-tokio");
  let mut backend = factory(&runtime);
  let measured = measure(backend.as_mut());
  backend.shutdown();
  measured
}

/// What each of `count` idle streams keeps on the heap.
fn resident_heap(backend: &mut dyn Backend, count: usize) -> Figures {
  // The first stream pays for what the implementation sets up on first use.
  hold_streams(backend, 1, || ());
  let before = HeapCounters::read_at_rest();
  let mut resident = Figures::new();
  hold_streams(backend, count, || {
    let held = HeapCounters::read_at_rest();
    let per_stream = |after: u64, before: u64| (after as f64 - before as f64) / count as f64;
    resident.push(("bytes_per_stream", per_stream(held.live_bytes, before.live_bytes)));
    resident.push(("allocs_per_stream", per_stream(held.live_allocs(), before.live_allocs())));
  });
  resident
}

fn memory(factory: BackendFactory, plan: &Plan) -> Figures {
  let start = HeapCounters::read();
  let mut figures = with_backend(factory, |backend| {
    let mut figures = resident_heap(backend, plan.streams);
    let elements = plan.memory_batches as f64 * ELEMENTS as f64;
    for measured in &MEASURED {
      let (before, after) = sample(backend, measured.workload, plan, plan.memory_batches, HeapCounters::read);
      figures.push((measured.allocs, (after.alloc_count - before.alloc_count) as f64 / elements));
      figures.push((measured.bytes, (after.alloc_bytes - before.alloc_bytes) as f64 / elements));
    }
    figures
  });
  let own = (figures.capacity() * size_of::<(&str, f64)>()) as f64;
  let end = HeapCounters::read_at_rest();
  figures.push(("peak_bytes", (end.peak_bytes - start.live_bytes) as f64));
  figures.push(("post_completion_live_bytes", end.live_bytes as f64 - start.live_bytes as f64 - own));
  figures.push(("max_rss_kib", ProcessUsage::read().max_rss_kib as f64));
  figures
}

struct CpuReading {
  at:    Instant,
  usage: ProcessUsage,
}

impl CpuReading {
  fn read() -> Self {
    Self { usage: ProcessUsage::read(), at: Instant::now() }
  }
}

/// CPU time of all threads of the process over an interval, in seconds.
struct CpuTime {
  wall:   f64,
  total:  f64,
  system: f64,
}

impl CpuTime {
  fn between((before, after): (CpuReading, CpuReading)) -> Self {
    let user = (after.usage.user - before.usage.user).as_secs_f64();
    let system = (after.usage.system - before.usage.system).as_secs_f64();
    Self { wall: (after.at - before.at).as_secs_f64(), total: user + system, system }
  }

  fn load_pct(&self) -> f64 {
    self.total / self.wall * 100.0
  }

  /// The kernel's share, 0 when no CPU time was charged.
  fn sys_ratio_pct(&self) -> f64 {
    if self.total > 0.0 {
      self.system / self.total * 100.0
    } else {
      0.0
    }
  }
}

fn idle_cpu_pct(backend: &mut dyn Backend, plan: &Plan) -> f64 {
  /// Lets the workers park after the last element.
  const PARK: Duration = Duration::from_millis(20);
  let mut load = 0.0;
  hold_streams(backend, plan.streams, || {
    sleep(PARK);
    let before = CpuReading::read();
    sleep(plan.idle);
    load = CpuTime::between((before, CpuReading::read())).load_pct();
  });
  load
}

fn cpu(factory: BackendFactory, plan: &Plan) -> Figures {
  with_backend(factory, |backend| {
    let mut figures = vec![("idle_cpu_pct", idle_cpu_pct(backend, plan))];
    let elements = plan.cpu_batches as f64 * ELEMENTS as f64;
    for measured in &MEASURED {
      let time = CpuTime::between(sample(backend, measured.workload, plan, plan.cpu_batches, CpuReading::read));
      figures.push((measured.load, time.load_pct()));
      figures.push((measured.cost, time.total * 1e9 / elements));
      figures.push((measured.sys_ratio, time.sys_ratio_pct()));
      figures.push((measured.ns_per_elem, time.wall * 1e9 / elements));
    }
    figures
  })
}

/// Measures one implementation once: its memory, then its CPU time on a second
/// start, after counting has stopped. It panics when an element is lost, a stream
/// is late or the implementation does not stop.
///
/// The peak and the end of counting belong to the process, so a process can
/// run only one trial.
pub(super) fn run_trial(factory: BackendFactory, plan: &Plan) -> Figures {
  let mut figures = memory(factory, plan);
  stop_counting();
  figures.extend(cpu(factory, plan));
  figures
}
