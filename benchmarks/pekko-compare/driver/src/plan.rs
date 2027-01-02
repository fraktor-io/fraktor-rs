// SPDX-License-Identifier: Apache-2.0

use std::time::Duration;

/// The API that a trial uses. `Suite` in `Main.scala` is the same for the JVM.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Suite {
  Classic,
  Typed,
  Stream,
  /// The latency of single requests, for each garbage collector.
  Tail,
  /// What one more process costs: its start, its memory and its files.
  Cold,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Collector {
  G1,
  Z,
}

impl Collector {
  pub const fn option(self) -> &'static str {
    match self {
      | Self::G1 => "-XX:+UseG1GC",
      | Self::Z => "-XX:+UseZGC",
    }
  }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Runtime {
  Native,
  Jvm(Collector),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct Implementation {
  pub name: &'static str,
  pub runtime: Runtime,
}

const fn native(name: &'static str) -> Implementation {
  Implementation { name, runtime: Runtime::Native }
}

const fn jvm(name: &'static str, collector: Collector) -> Implementation {
  Implementation { name, runtime: Runtime::Jvm(collector) }
}

const CLASSIC: &[Implementation] = &[native("fraktor_classic_std"), jvm("pekko_classic_jvm", Collector::G1)];
const TYPED: &[Implementation] = &[native("fraktor_typed_std"), jvm("pekko_typed_jvm", Collector::G1)];
const STREAM: &[Implementation] = &[native("fraktor_stream_std"), jvm("pekko_stream_jvm", Collector::G1)];
const TAIL: &[Implementation] = &[
  native("fraktor_classic_std"),
  jvm("pekko_classic_jvm_g1gc", Collector::G1),
  jvm("pekko_classic_jvm_zgc", Collector::Z),
];

impl Suite {
  /// The suites that the value of `--suite` names.
  pub fn select(name: &str) -> Option<&'static [Self]> {
    match name {
      | "classic" => Some(&[Self::Classic]),
      | "typed" => Some(&[Self::Typed]),
      | "stream" => Some(&[Self::Stream]),
      | "tail" => Some(&[Self::Tail]),
      | "cold" => Some(&[Self::Cold]),
      | "all" => Some(&[Self::Classic, Self::Typed, Self::Stream, Self::Tail, Self::Cold]),
      | _ => None,
    }
  }

  pub const fn id(self) -> &'static str {
    match self {
      | Self::Classic => "classic",
      | Self::Typed => "typed",
      | Self::Stream => "stream",
      | Self::Tail => "tail",
      | Self::Cold => "cold",
    }
  }

  /// `fraktor-rs` first, then Pekko.
  pub const fn implementations(self) -> &'static [Implementation] {
    match self {
      | Self::Classic | Self::Cold => CLASSIC,
      | Self::Typed => TYPED,
      | Self::Stream => STREAM,
      | Self::Tail => TAIL,
    }
  }

  /// The scenarios, each of which has a trial of its own.
  pub const fn scenarios(self) -> &'static [Scenario] {
    match self {
      | Self::Classic | Self::Typed => &ACTOR_SCENARIOS,
      | Self::Stream => &STREAM_SCENARIOS,
      | Self::Tail => &TAIL_SCENARIOS,
      | Self::Cold => &COLD_SCENARIOS,
    }
  }

  /// The names of all trials.
  pub fn trials(self) -> impl Iterator<Item = &'static str> {
    let others: &[&str] = match self {
      | Self::Classic | Self::Typed | Self::Stream => &[RESOURCES],
      | Self::Tail => &[],
      | Self::Cold => &[DENSITY[0], DENSITY[1], DENSITY[2], ARTIFACTS],
    };
    self.scenarios().iter().map(|scenario| scenario.id).chain(others.iter().copied())
  }

  /// How many samples one process takes of a scenario.
  pub const fn samples(self, plan: &Plan) -> usize {
    match self {
      | Self::Classic | Self::Typed | Self::Stream => plan.samples,
      | Self::Tail => plan.requests,
      | Self::Cold => 1,
    }
  }

  /// The scenarios that the trial [`RESOURCES`] runs before it measures the idle CPU.
  pub fn mixed(self) -> &'static [Scenario] {
    match self {
      | Self::Classic | Self::Typed => &ACTOR_SCENARIOS[..2],
      | Self::Stream => &STREAM_SCENARIOS,
      | Self::Tail | Self::Cold => &[],
    }
  }

  /// What the trial [`RESOURCES`] holds idle.
  pub const fn held(self) -> &'static str {
    match self {
      | Self::Classic | Self::Typed | Self::Tail | Self::Cold => "actors",
      | Self::Stream => "streams",
    }
  }

  /// The name and the unit of the CPU time per message or element.
  pub const fn cost(self) -> (&'static str, &'static str) {
    match self {
      | Self::Classic | Self::Typed | Self::Cold => ("cpu_ms_per_1m_msg", "ms/1M msg"),
      | Self::Tail => ("cpu_ms_per_1m_messages", "ms/1M msg"),
      | Self::Stream => ("cpu_ms_per_1m_elem", "ms/1M elem"),
    }
  }
}

/// The trial that measures memory and idle CPU instead of a scenario.
pub(super) const RESOURCES: &str = "resources";

/// The trial that measures a process from its start to its first reply.
pub(super) const COLD_START: &str = "cold_ttfm";

/// The trials that measure the memory of idle actors. [`Plan::density`] has their numbers.
pub(super) const DENSITY: [&str; 3] = ["density_1k", "density_10k", "density_100k"];

/// The trial that adds up the files of an implementation. The driver does it without a process.
pub(super) const ARTIFACTS: &str = "artifact_size";

/// How much is measured. `Plan` in `Trial.scala` holds the same numbers, and the driver compares
/// them with what each trial reports.
pub(super) struct Plan {
  pub smoke: bool,
  /// How many processes measure each scenario of each implementation.
  pub trials: usize,
  /// The JVM goes on warming up after them until it is steady.
  pub warm_up_batches: usize,
  pub samples: usize,
  pub batches_per_sample: usize,
  /// How many idle actors or streams there are at a time.
  pub held: usize,
  /// How long they are left alone before their idle CPU time is measured.
  pub settle: Duration,
  pub idle: Duration,
  pub memory_batches: usize,
  /// How many requests a tail trial measures.
  pub requests: usize,
  /// The time from one request of a tail trial to the next, whatever the replies do.
  pub interval: Duration,
  /// How many actors each trial of [`DENSITY`] holds.
  pub density: [usize; 3],
  /// How many processes one round starts for [`COLD_START`].
  pub cold_starts: usize,
}

impl Plan {
  pub const FULL: Self = Self {
    smoke: false,
    trials: 3,
    warm_up_batches: 1_000,
    samples: 15,
    batches_per_sample: 500,
    held: 1_000,
    settle: Duration::from_secs(1),
    idle: Duration::from_millis(200),
    memory_batches: 4,
    requests: 1_000_000,
    interval: Duration::from_micros(20),
    density: [1_000, 10_000, 100_000],
    cold_starts: 10,
  };
  pub const SMOKE: Self = Self {
    smoke: true,
    trials: 2,
    warm_up_batches: 1,
    samples: 3,
    batches_per_sample: 1,
    held: 16,
    settle: Duration::from_millis(20),
    idle: Duration::from_millis(50),
    memory_batches: 1,
    requests: 2_000,
    interval: Duration::from_micros(20),
    density: [16, 64, 128],
    cold_starts: 2,
  };

  pub const fn measured_batches(&self) -> usize {
    self.samples * self.batches_per_sample
  }

  /// How often a round runs the trial `name`.
  pub fn repeats(&self, name: &str) -> usize {
    if name == COLD_START {
      self.cold_starts
    } else {
      1
    }
  }

  /// How many actors the trial `name` holds, if it is one of [`DENSITY`].
  pub fn actors(&self, name: &str) -> Option<usize> {
    DENSITY.iter().position(|density| *density == name).map(|index| self.density[index])
  }

  /// The rate at which a tail trial sends requests.
  pub fn offered_per_s(&self) -> f64 {
    1e9 / self.interval.as_nanos() as f64
  }
}

/// What `results.json` shows for a scenario, with the name of its unit.
#[derive(Clone, Copy)]
pub(super) enum Unit {
  /// Milliseconds per operation.
  Millis(&'static str),
  /// Microseconds per operation.
  Micros(&'static str),
  /// Nanoseconds per operation.
  Nanos(&'static str),
  /// Millions of operations per second.
  Millions(&'static str),
}

impl Unit {
  pub const fn name(self) -> &'static str {
    let (Self::Millis(name) | Self::Micros(name) | Self::Nanos(name) | Self::Millions(name)) = self;
    name
  }

  /// The figure for an operation that takes `microseconds`.
  pub fn shown(self, microseconds: f64) -> f64 {
    match self {
      | Self::Millis(_) => microseconds / 1e3,
      | Self::Micros(_) => microseconds,
      | Self::Nanos(_) => microseconds * 1e3,
      | Self::Millions(_) => 1.0 / microseconds,
    }
  }
}

pub(super) struct Scenario {
  pub id: &'static str,
  /// Round trips, messages, actors or elements in a batch.
  pub operations: usize,
  /// Messages or elements in a batch, when the CPU time for each is reported.
  pub items: Option<usize>,
  pub unit: Unit,
}

const fn scenario(id: &'static str, operations: usize, items: Option<usize>, unit: Unit) -> Scenario {
  Scenario { id, operations, items, unit }
}

const ACTOR_SCENARIOS: [Scenario; 4] = [
  scenario("ping_pong", 1_000, Some(2_000), Unit::Micros("us/round-trip")),
  scenario("tell_throughput", 10_000, Some(10_000), Unit::Millions("M msg/s")),
  scenario("mpsc_contention", 10_000, Some(10_000), Unit::Millions("M msg/s")),
  scenario("spawn_lifecycle", 1_000, None, Unit::Micros("us/actor")),
];

const fn workload(id: &'static str) -> Scenario {
  scenario(id, 10_000, Some(10_000), Unit::Nanos("ns/elem"))
}

const STREAM_SCENARIOS: [Scenario; 6] = [
  workload("linear_pipeline"),
  workload("bounded_backpressure"),
  workload("map_async"),
  workload("map_async_unordered"),
  workload("batch"),
  workload("conflate"),
];

const fn load(id: &'static str) -> Scenario {
  // A request and its response.
  scenario(id, 1, Some(2), Unit::Micros("us/request"))
}

const TAIL_SCENARIOS: [Scenario; 2] = [load("tail_steady"), load("tail_alloc_heavy")];

const COLD_SCENARIOS: [Scenario; 1] = [scenario(COLD_START, 1, None, Unit::Millis("ms"))];
