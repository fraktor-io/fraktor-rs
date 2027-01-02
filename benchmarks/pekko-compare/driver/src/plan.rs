// SPDX-License-Identifier: Apache-2.0

use std::time::Duration;

/// The API that a trial uses. `Suite` in `Main.scala` is the same for the JVM.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Suite {
  Classic,
  Typed,
  Stream,
}

impl Suite {
  /// The suites that the value of `--suite` names.
  pub fn select(name: &str) -> Option<&'static [Self]> {
    match name {
      | "classic" => Some(&[Self::Classic]),
      | "typed" => Some(&[Self::Typed]),
      | "stream" => Some(&[Self::Stream]),
      | "all" => Some(&[Self::Classic, Self::Typed, Self::Stream]),
      | _ => None,
    }
  }

  pub const fn id(self) -> &'static str {
    match self {
      | Self::Classic => "classic",
      | Self::Typed => "typed",
      | Self::Stream => "stream",
    }
  }

  pub const fn fraktor(self) -> &'static str {
    match self {
      | Self::Classic => "fraktor_classic_std",
      | Self::Typed => "fraktor_typed_std",
      | Self::Stream => "fraktor_stream_std",
    }
  }

  pub const fn pekko(self) -> &'static str {
    match self {
      | Self::Classic => "pekko_classic_jvm",
      | Self::Typed => "pekko_typed_jvm",
      | Self::Stream => "pekko_stream_jvm",
    }
  }

  pub const fn implementations(self) -> [&'static str; 2] {
    [self.fraktor(), self.pekko()]
  }

  /// The scenarios, each of which has a trial of its own.
  pub const fn scenarios(self) -> &'static [Scenario] {
    match self {
      | Self::Classic | Self::Typed => &ACTOR_SCENARIOS,
      | Self::Stream => &STREAM_SCENARIOS,
    }
  }

  /// The names of all trials.
  pub fn trials(self) -> impl Iterator<Item = &'static str> {
    self.scenarios().iter().map(|scenario| scenario.id).chain([RESOURCES])
  }

  /// The scenarios that the trial [`RESOURCES`] runs before it measures the idle CPU.
  pub fn mixed(self) -> &'static [Scenario] {
    match self {
      | Self::Classic | Self::Typed => &ACTOR_SCENARIOS[..2],
      | Self::Stream => &STREAM_SCENARIOS,
    }
  }

  /// What the trial [`RESOURCES`] holds idle.
  pub const fn held(self) -> &'static str {
    match self {
      | Self::Classic | Self::Typed => "actors",
      | Self::Stream => "streams",
    }
  }

  /// The name and the unit of the CPU time per message or element.
  pub const fn cost(self) -> (&'static str, &'static str) {
    match self {
      | Self::Classic | Self::Typed => ("cpu_ms_per_1m_msg", "ms/1M msg"),
      | Self::Stream => ("cpu_ms_per_1m_elem", "ms/1M elem"),
    }
  }
}

/// The trial that measures memory and idle CPU instead of a scenario.
pub(super) const RESOURCES: &str = "resources";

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
  };

  pub const fn measured_batches(&self) -> usize {
    self.samples * self.batches_per_sample
  }
}

/// What `results.json` shows for a scenario, with the name of its unit.
#[derive(Clone, Copy)]
pub(super) enum Unit {
  /// Microseconds per operation.
  Micros(&'static str),
  /// Nanoseconds per operation.
  Nanos(&'static str),
  /// Millions of operations per second.
  Millions(&'static str),
}

impl Unit {
  pub const fn name(self) -> &'static str {
    let (Self::Micros(name) | Self::Nanos(name) | Self::Millions(name)) = self;
    name
  }

  /// The figure for an operation that takes `microseconds`.
  pub fn shown(self, microseconds: f64) -> f64 {
    match self {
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
