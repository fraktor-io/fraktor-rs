// SPDX-License-Identifier: Apache-2.0

use std::{
  num::NonZeroUsize,
  thread::sleep,
  time::{Duration, Instant},
};

use super::{
  backends::{tokio_runtime, BackendFactory},
  counting_allocator::{stop_counting, HeapCounters},
  process_usage::ProcessUsage,
  protocol::Backend,
  scenarios::{hold_actors, mpsc_contention, ping_pong, tell_throughput, Repeat, MESSAGES, ROUNDS},
};

/// A round trip is one ping and one pong.
const PING_PONG_MESSAGES: usize = 2 * ROUNDS;

/// How much is measured.
pub(super) struct Plan {
  pub smoke:          bool,
  /// How many processes measure each implementation.
  pub trials:         usize,
  pub actors:         usize,
  pub idle:           Duration,
  pub warm_up:        usize,
  pub memory_batches: usize,
  pub cpu_batches:    usize,
}

impl Plan {
  pub fn full() -> Self {
    Self {
      smoke:          false,
      trials:         30,
      actors:         1_000,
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
      actors:         16,
      idle:           Duration::from_millis(50),
      warm_up:        1,
      memory_batches: 1,
      cpu_batches:    1,
    }
  }
}

/// The figures of one trial, by name.
pub(super) type Figures = Vec<(&'static str, f64)>;

/// Reads `read` before and after the measured batches of a scenario.
struct Sampler<T> {
  warm_up: usize,
  batches: usize,
  read:    fn() -> T,
  sample:  Option<(T, T)>,
}

impl<T> Sampler<T> {
  fn new(plan: &Plan, batches: usize, read: fn() -> T) -> Self {
    Self { warm_up: plan.warm_up, batches, read, sample: None }
  }

  fn finish(self) -> (T, T) {
    self.sample.expect("a scenario runs its batches")
  }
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

/// Runs `measure` between the start of an implementation and its complete stop,
/// the Tokio runtime included.
fn with_backend<T>(factory: BackendFactory, measure: impl FnOnce(&mut dyn Backend) -> T) -> T {
  let runtime = tokio_runtime("resource-tokio", NonZeroUsize::MIN);
  let _entered = runtime.enter();
  let mut backend = factory(&runtime);
  let measured = measure(backend.as_mut());
  backend.shutdown();
  measured
}

/// What each of `count` idle actors keeps on the heap.
fn resident_heap(backend: &mut dyn Backend, count: usize) -> Figures {
  // The first actor pays for what the implementation sets up on first use.
  hold_actors(backend, 1, || ());
  let before = HeapCounters::read_at_rest();
  let mut resident = Figures::new();
  hold_actors(backend, count, || {
    let held = HeapCounters::read_at_rest();
    let per_actor = |after: u64, before: u64| (after as f64 - before as f64) / count as f64;
    resident.push(("bytes_per_actor", per_actor(held.live_bytes, before.live_bytes)));
    resident.push(("allocs_per_actor", per_actor(held.live_allocs(), before.live_allocs())));
  });
  resident
}

/// Allocations and allocated bytes per message.
fn message_heap(
  plan: &Plan,
  names: [&'static str; 2],
  batch: usize,
  scenario: impl FnOnce(&mut Sampler<HeapCounters>),
) -> Figures {
  let mut sampler = Sampler::new(plan, plan.memory_batches, HeapCounters::read);
  scenario(&mut sampler);
  let (before, after) = sampler.finish();
  let messages = (plan.memory_batches * batch) as f64;
  let counts = [after.alloc_count - before.alloc_count, after.alloc_bytes - before.alloc_bytes];
  names.into_iter().zip(counts.map(|count| count as f64 / messages)).collect()
}

fn memory(factory: BackendFactory, plan: &Plan) -> Figures {
  let start = HeapCounters::read();
  let mut figures = with_backend(factory, |backend| {
    let mut figures = resident_heap(backend, plan.actors);
    let names = ["ping_pong_allocs_per_msg", "ping_pong_bytes_per_msg"];
    figures.extend(message_heap(plan, names, PING_PONG_MESSAGES, |sampler| ping_pong(sampler, backend)));
    let names = ["tell_throughput_allocs_per_msg", "tell_throughput_bytes_per_msg"];
    figures.extend(message_heap(plan, names, MESSAGES, |sampler| tell_throughput(sampler, backend)));
    figures
  });
  let own = (figures.capacity() * size_of::<(&str, f64)>()) as f64;
  let end = HeapCounters::read_at_rest();
  figures.push(("peak_bytes", (end.peak_bytes - start.live_bytes) as f64));
  figures.push(("post_stop_live_bytes", end.live_bytes as f64 - start.live_bytes as f64 - own));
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
  /// Lets the workers park after the last reply.
  const PARK: Duration = Duration::from_millis(20);
  let mut load = 0.0;
  hold_actors(backend, plan.actors, || {
    sleep(PARK);
    let before = CpuReading::read();
    sleep(plan.idle);
    load = CpuTime::between((before, CpuReading::read())).load_pct();
  });
  load
}

/// The load, the cost and the speed of a workload.
fn active_cpu(
  plan: &Plan,
  names: [&'static str; 4],
  batch: usize,
  scenario: impl FnOnce(&mut Sampler<CpuReading>),
) -> Figures {
  let mut sampler = Sampler::new(plan, plan.cpu_batches, CpuReading::read);
  scenario(&mut sampler);
  let time = CpuTime::between(sampler.finish());
  let messages = (plan.cpu_batches * batch) as f64;
  let figures = [time.load_pct(), time.total * 1e9 / messages, time.sys_ratio_pct(), time.wall * 1e9 / messages];
  names.into_iter().zip(figures).collect()
}

fn cpu(factory: BackendFactory, plan: &Plan) -> Figures {
  with_backend(factory, |backend| {
    let mut figures = vec![("idle_cpu_pct", idle_cpu_pct(backend, plan))];
    let names = ["ping_pong_cpu_pct", "ping_pong_cpu_ms_per_1m_msg", "ping_pong_sys_ratio_pct", "ping_pong_ns_per_msg"];
    figures.extend(active_cpu(plan, names, PING_PONG_MESSAGES, |sampler| ping_pong(sampler, backend)));
    let names = [
      "tell_throughput_cpu_pct",
      "tell_throughput_cpu_ms_per_1m_msg",
      "tell_throughput_sys_ratio_pct",
      "tell_throughput_ns_per_msg",
    ];
    figures.extend(active_cpu(plan, names, MESSAGES, |sampler| tell_throughput(sampler, backend)));
    let names = [
      "mpsc_contention_cpu_pct",
      "mpsc_contention_cpu_ms_per_1m_msg",
      "mpsc_contention_sys_ratio_pct",
      "mpsc_contention_ns_per_msg",
    ];
    figures.extend(active_cpu(plan, names, MESSAGES, |sampler| mpsc_contention(sampler, backend)));
    figures
  })
}

/// Measures one implementation once: its memory, then its CPU time on a second
/// start, after counting has stopped. It panics when a message is lost, a reply
/// is late or an actor does not stop.
///
/// The peak and the end of counting belong to the process, so a process can
/// run only one trial.
pub(super) fn run_trial(factory: BackendFactory, plan: &Plan) -> Figures {
  let mut figures = memory(factory, plan);
  stop_counting();
  figures.extend(cpu(factory, plan));
  figures
}
