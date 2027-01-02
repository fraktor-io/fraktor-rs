// SPDX-License-Identifier: Apache-2.0

use std::time::Duration;

pub(super) const FRAKTOR: &str = "fraktor_classic_std";
pub(super) const PEKKO: &str = "pekko_classic_jvm";
pub(super) const IMPLEMENTATIONS: [&str; 2] = [FRAKTOR, PEKKO];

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
  pub actors: usize,
  /// How long the actors are left alone before their idle CPU time is measured.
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
    actors: 1_000,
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
    actors: 16,
    settle: Duration::from_millis(20),
    idle: Duration::from_millis(50),
    memory_batches: 1,
  };

  pub const fn measured_batches(&self) -> usize {
    self.samples * self.batches_per_sample
  }
}

pub(super) struct Scenario {
  pub id: &'static str,
  /// Round trips, messages or actors in a batch.
  pub operations: usize,
  /// Messages in a batch, when the CPU time per message is reported.
  pub messages: Option<usize>,
  pub unit: &'static str,
  /// The table shows millions of operations per second instead of microseconds per operation.
  pub is_rate: bool,
}

const fn scenario(
  id: &'static str,
  operations: usize,
  messages: Option<usize>,
  unit: &'static str,
  is_rate: bool,
) -> Scenario {
  Scenario { id, operations, messages, unit, is_rate }
}

pub(super) const SCENARIOS: [Scenario; 4] = [
  scenario("ping_pong", 1_000, Some(2_000), "us/round-trip", false),
  scenario("tell_throughput", 10_000, Some(10_000), "M msg/s", true),
  scenario("mpsc_contention", 10_000, Some(10_000), "M msg/s", true),
  scenario("spawn_lifecycle", 1_000, None, "us/actor", false),
];
