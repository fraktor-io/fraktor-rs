// SPDX-License-Identifier: Apache-2.0
//! The benchmark suites `xtask bench-report` knows: the rows and tables of each report, and the
//! words that differ between them. A change to a suite needs the same change here.

/// A scenario of the Criterion benchmark, which gets one table.
pub(super) struct Scenario {
  pub id:    &'static str,
  pub title: &'static str,
  pub unit:  Unit,
}

/// What the table of a [`Scenario`] shows.
#[derive(Clone, Copy)]
pub(super) enum Unit {
  /// Microseconds per operation, with the name of the unit.
  Micros(&'static str),
  /// Nanoseconds per operation, with the name of the unit.
  Nanos(&'static str),
  /// Millions of operations per second, with the name of the unit.
  Millions(&'static str),
}

impl Unit {
  pub const fn name(self) -> &'static str {
    let (Self::Micros(name) | Self::Nanos(name) | Self::Millions(name)) = self;
    name
  }

  pub const fn is_rate(self) -> bool {
    matches!(self, Self::Millions(_))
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

/// A figure of the suite's `resource_compare`, which gets one table.
pub(super) struct Metric {
  pub id:    &'static str,
  pub title: &'static str,
  pub unit:  &'static str,
  /// The metric belongs to a stream of messages or elements, whose rate the row shows.
  pub rate:  bool,
}

pub(super) struct Suite {
  pub name:            &'static str,
  pub title:           &'static str,
  /// The rows of every table, in their order.
  pub implementations: &'static [&'static str],
  /// The tables of the Criterion results, in their order.
  pub scenarios:       &'static [Scenario],
  pub memory:          &'static [Metric],
  pub cpu:             &'static [Metric],
  /// What `resource_compare` holds idle: `actors` or `streams`.
  pub held:            &'static str,
  /// Whose CPU time the figures include besides the implementation's own.
  pub counted_threads: &'static str,
  /// What the figures must not be compared with.
  pub caveat:          &'static str,
}

const fn scenario(id: &'static str, title: &'static str, unit: Unit) -> Scenario {
  Scenario { id, title, unit }
}

const fn metric(id: &'static str, title: &'static str, unit: &'static str, rate: bool) -> Metric {
  Metric { id, title, unit, rate }
}

pub(super) const ACTOR_COMPARE: Suite = Suite {
  name:            "actor-compare",
  title:           "Actor runtime comparison",
  implementations: &[
    "fraktor_classic_std",
    "fraktor_typed_std",
    "fraktor_classic_tokio",
    "fraktor_typed_tokio",
    "actix",
    "ractor",
    "kameo",
    "xtra",
  ],
  scenarios:       &[
    scenario("ping_pong", "Ping-Pong (µs/rt)", Unit::Micros("us/round-trip")),
    scenario(
      "tell_throughput",
      "Single Sender (M msg/s, higher is better: Min is the slowest sample)",
      Unit::Millions("M msg/s"),
    ),
    scenario(
      "mpsc_contention",
      "4 Senders (M msg/s, higher is better: Min is the slowest sample)",
      Unit::Millions("M msg/s"),
    ),
    scenario("spawn_lifecycle", "Spawn/Stop (µs/actor)", Unit::Micros("us/actor")),
  ],
  memory:          &[
    metric("bytes_per_actor", "Resident heap", "bytes/actor", false),
    metric("allocs_per_actor", "Resident allocations", "allocs/actor", false),
    metric("ping_pong_allocs_per_msg", "Ping-Pong allocations", "allocs/msg", true),
    metric("ping_pong_bytes_per_msg", "Ping-Pong allocated bytes", "bytes/msg", true),
    metric("tell_throughput_allocs_per_msg", "Single Sender allocations", "allocs/msg", true),
    metric("tell_throughput_bytes_per_msg", "Single Sender allocated bytes", "bytes/msg", true),
    metric("peak_bytes", "Peak heap", "bytes", false),
    metric("post_stop_live_bytes", "Heap left after the stop", "bytes", false),
    metric("max_rss_kib", "Maximum resident set size", "KiB", false),
  ],
  cpu:             &[
    metric("idle_cpu_pct", "Idle CPU", "%", false),
    metric("ping_pong_cpu_pct", "Ping-Pong CPU load", "%", true),
    metric("ping_pong_cpu_ms_per_1m_msg", "Ping-Pong CPU time", "ms/1M msg", true),
    metric("ping_pong_sys_ratio_pct", "Ping-Pong kernel share of CPU time", "%", true),
    metric("tell_throughput_cpu_pct", "Single Sender CPU load", "%", true),
    metric("tell_throughput_cpu_ms_per_1m_msg", "Single Sender CPU time", "ms/1M msg", true),
    metric("tell_throughput_sys_ratio_pct", "Single Sender kernel share of CPU time", "%", true),
    metric("mpsc_contention_cpu_pct", "4 Senders CPU load", "%", true),
    metric("mpsc_contention_cpu_ms_per_1m_msg", "4 Senders CPU time", "ms/1M msg", true),
    metric("mpsc_contention_sys_ratio_pct", "4 Senders kernel share of CPU time", "%", true),
  ],
  held:            "actors",
  counted_threads: "the senders included",
  caveat:          "these figures are not comparable with the Apple M4 Pro table in \
                    `benchmarks/actor-compare/README.md`",
};

pub(super) const STREAM_COMPARE: Suite = Suite {
  name:            "stream-compare",
  title:           "Stream implementation comparison",
  implementations: &["fraktor_stream_std", "fraktor_stream_tokio", "tokio_stream_futures", "actix_stream_handler"],
  scenarios:       &[
    scenario("linear_pipeline", "Linear Pipeline (ns/elem)", Unit::Nanos("ns/elem")),
    scenario("bounded_backpressure", "Bounded Backpressure (ns/elem)", Unit::Nanos("ns/elem")),
    scenario("map_async", "Map Async, ordered (ns/elem)", Unit::Nanos("ns/elem")),
    scenario("map_async_unordered", "Map Async, unordered (ns/elem)", Unit::Nanos("ns/elem")),
    scenario("batch", "Batch (ns/elem)", Unit::Nanos("ns/elem")),
    scenario(
      "conflate",
      "Conflate (ns/elem, depends on how much each implementation aggregates)",
      Unit::Nanos("ns/elem"),
    ),
  ],
  memory:          &[
    metric("bytes_per_stream", "Materialized heap", "bytes/stream", false),
    metric("allocs_per_stream", "Materialized allocations", "allocs/stream", false),
    metric("linear_pipeline_allocs_per_elem", "Linear Pipeline allocations", "allocs/elem", true),
    metric("linear_pipeline_bytes_per_elem", "Linear Pipeline allocated bytes", "bytes/elem", true),
    metric("bounded_backpressure_allocs_per_elem", "Bounded Backpressure allocations", "allocs/elem", true),
    metric("bounded_backpressure_bytes_per_elem", "Bounded Backpressure allocated bytes", "bytes/elem", true),
    metric("map_async_allocs_per_elem", "Map Async (ordered) allocations", "allocs/elem", true),
    metric("map_async_bytes_per_elem", "Map Async (ordered) allocated bytes", "bytes/elem", true),
    metric("map_async_unordered_allocs_per_elem", "Map Async (unordered) allocations", "allocs/elem", true),
    metric("map_async_unordered_bytes_per_elem", "Map Async (unordered) allocated bytes", "bytes/elem", true),
    metric("batch_allocs_per_elem", "Batch allocations", "allocs/elem", true),
    metric("batch_bytes_per_elem", "Batch allocated bytes", "bytes/elem", true),
    metric("conflate_allocs_per_elem", "Conflate allocations", "allocs/elem", true),
    metric("conflate_bytes_per_elem", "Conflate allocated bytes", "bytes/elem", true),
    metric("peak_bytes", "Peak heap", "bytes", false),
    metric("post_completion_live_bytes", "Heap left after completion and stop", "bytes", false),
    metric("max_rss_kib", "Maximum resident set size", "KiB", false),
  ],
  cpu:             &[
    metric("idle_cpu_pct", "Idle CPU", "%", false),
    metric("linear_pipeline_cpu_pct", "Linear Pipeline CPU load", "%", true),
    metric("linear_pipeline_cpu_ms_per_1m_elem", "Linear Pipeline CPU time", "ms/1M elem", true),
    metric("linear_pipeline_sys_ratio_pct", "Linear Pipeline kernel share of CPU time", "%", true),
    metric("bounded_backpressure_cpu_pct", "Bounded Backpressure CPU load", "%", true),
    metric("bounded_backpressure_cpu_ms_per_1m_elem", "Bounded Backpressure CPU time", "ms/1M elem", true),
    metric("bounded_backpressure_sys_ratio_pct", "Bounded Backpressure kernel share of CPU time", "%", true),
    metric("map_async_cpu_pct", "Map Async (ordered) CPU load", "%", true),
    metric("map_async_cpu_ms_per_1m_elem", "Map Async (ordered) CPU time", "ms/1M elem", true),
    metric("map_async_sys_ratio_pct", "Map Async (ordered) kernel share of CPU time", "%", true),
    metric("map_async_unordered_cpu_pct", "Map Async (unordered) CPU load", "%", true),
    metric("map_async_unordered_cpu_ms_per_1m_elem", "Map Async (unordered) CPU time", "ms/1M elem", true),
    metric("map_async_unordered_sys_ratio_pct", "Map Async (unordered) kernel share of CPU time", "%", true),
    metric("batch_cpu_pct", "Batch CPU load", "%", true),
    metric("batch_cpu_ms_per_1m_elem", "Batch CPU time", "ms/1M elem", true),
    metric("batch_sys_ratio_pct", "Batch kernel share of CPU time", "%", true),
    metric("conflate_cpu_pct", "Conflate CPU load", "%", true),
    metric("conflate_cpu_ms_per_1m_elem", "Conflate CPU time", "ms/1M elem", true),
    metric("conflate_sys_ratio_pct", "Conflate kernel share of CPU time", "%", true),
  ],
  held:            "streams",
  counted_threads: "the one that starts the streams included",
  caveat:          "these figures are not comparable with those of another run",
};

const SUITES: [&Suite; 2] = [&ACTOR_COMPARE, &STREAM_COMPARE];

impl Suite {
  pub fn named(name: &str) -> Result<&'static Self, String> {
    SUITES
      .into_iter()
      .find(|suite| suite.name == name)
      .ok_or_else(|| format!("unknown suite {name:?}; expected one of {}", SUITES.map(|suite| suite.name).join(", ")))
  }
}
