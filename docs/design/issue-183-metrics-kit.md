# Design: #183 testkit/metrics MetricsKitSpec

English | [日本語](./issue-183-metrics-kit.ja.md)

This document records the design for [Issue #183](https://github.com/fraktor-io/fraktor-rs/issues/183). The target is the single `MetricsKitSpec` node in the testkit of Pekko v2.0.0 (`9fbd2283b1cf701c90a1223bf621942c191db61f`), with no dependent issues. This document covers stage 1 (design only). Implementation, test authoring, and ledger updates happen in stage 2 after design review passes. In stage 2, following the process change (owner instruction, 2026-11-26), the Claude Opus assignee writes the tests first and places them in a red state, and only the implementation matching this design is written to make those tests pass. Tests are not rewritten, weakened, or deleted.

Here is the conclusion first. **The recounted test cases total 5, matching the issue and ledger estimate of 5. This design ports all 5 cases, with no per-case exclusions or not-built proposals.** No corresponding implementation exists in fraktor-rs (§2), so we add a new `metrics_kit` module to `crates/actor-testkit/bundle`. `fraktor-actor` is not modified. None of the 5 cases depend on a multi-threaded executor or dispatcher (§8), so this work can proceed without waiting for [Issue #234](https://github.com/fraktor-io/fraktor-rs/issues/234).

Process rules follow `docs/guides/porting-rules.md`. Design document precedents follow [issue-177-frequency-sketch.md](issue-177-frequency-sketch.md) from [PR #205](https://github.com/fraktor-io/fraktor-rs/pull/205) and the most recent stage 1 precedent, [issue-193-specs.md](issue-193-specs.md). Decision principles follow [porting-rules.md](../guides/porting-rules.md) (prioritize Pekko semantics over speed) and [porting-and-design.md](../guides/porting-and-design.md) (mapping Scala and Java idioms to Rust). Configuration uses typed inputs rather than HOCON strings (following decision D1 of #154 and decision E of G0b).

## 1. What to port

### Case recount

We recounted each case in the upstream `testkit/src/test/scala/org/apache/pekko/testkit/metrics/MetricsKitSpec.scala` (89 lines). Inside `"MetricsKit" must { ... }` of `AnyWordSpec`, there are 5 `in` blocks, matching the estimate of 5. The ledger node is:

- id: `testkit/src/test/scala/org/apache/pekko/testkit/metrics/MetricsKitSpec.scala`
- name: `testkit:MetricsKitSpec`, status: `unported`, `test_cases_approx: 5`, `cases.total` unrecorded (null)
- Planned destination: crate `fraktor-testkit`, test file `crates/actor-testkit/bundle/tests/metrics_kit_spec.rs` (1 node = 1 file, keeping the upstream path at the top)

Upstream fixture behavior is also in scope. The spec mixes in the `MetricsKit` trait, returns `ConfigFactory.load()` as `metricsConfig`, calls `clearMetrics()` after each case (`after`), and calls `shutdownMetrics()` after all cases (`afterAll`). The root key is `MetricKey.fromString("metrics-kit")`.

### Mapping table

| # | Upstream case | Rust test name | Disposition |
|:---|:---|:---|:---|
| 1 | `allow measuring file descriptor usage` | `metrics_kit_allows_measuring_file_descriptor_usage` | Port |
| 2 | `allow to measure time, on known number of operations` | `metrics_kit_allows_measuring_time_on_known_number_of_operations` | Port |
| 3 | `allow to measure average value using Gauge, given multiple values` | `metrics_kit_allows_measuring_average_value_using_gauge_given_multiple_values` | Port |
| 4 | `measure values in histogram` | `metrics_kit_measures_values_in_histogram` | Port |
| 5 | `fail with human readable error when the histogram overflowed` | `metrics_kit_fails_with_human_readable_error_when_histogram_overflowed` | Port |

Test names convert the upstream description to snake_case, and the upstream name is preserved in a comment next to each test (following existing porting conventions).

### Key points per case

**Case 1 (file descriptors).** Calling `measureFileDescriptors(KitKey / "file-desc")` registers 3 gauges. Registration keys follow the upstream generation rules. The prefix appends `"file-descriptors"` to the argument key (`metrics-kit.file-desc.file-descriptors`), then appends the names returned by `FileDescriptorMetricSet` (`file-descriptors.open`, `file-descriptors.max`, `file-descriptors.ratio`) through key-part sanitization (replacing `.` with `-`). The actual registered keys are `metrics-kit.file-desc.file-descriptors.file-descriptors-open`, `metrics-kit.file-desc.file-descriptors.file-descriptors-max`, and `metrics-kit.file-desc.file-descriptors.file-descriptors-ratio`. The assertion checks only that `registeredMetrics` contains more than 0 keys (`> 0`) including `"file-descriptor"`; it does not inspect the gauge values themselves. Upstream reads values from JVM `UnixOperatingSystemMXBean`. Because file descriptors are an OS concept that Rust can provide with the same behavior, we port this without asking (§2 file descriptors). Since the assertion targets registered keys, platform differences in reading values do not affect pass/fail status, but we prioritize semantics and read the actual values.

**Case 2 (timing a known number of operations).** This runs `timedWithKnownOps(KitKey, ops = 10) { 2 + 2 }`. There is no explicit assertion. The implicit assertions are: (a) the block return value is returned unchanged, (b) it completes without throwing, (c) `KnownOpsInTimespanTimer` is registered under key `metrics-kit` and `getCount` returns `expectedOps` (10), and (d) `stop()` runs in `finally` even if the block throws. The Rust test makes (a) through (c) explicit assertions and does not add timing-dependent checks such as a minimum elapsed duration (upstream does not either, and adding one causes flakiness). `stop()` is a one-shot timer where only the first call takes effect and subsequent calls return `false`.

**Case 3 (averaging gauge).** On `averageGauge(KitKey / "avg-size")`, this calls `add(List(1, 2, 3))` and `add(4)` and asserts `getValue` equals `2.5`. This is an exact arithmetic mean and needs no floating-point tolerance (`(1+2+3+4) / 4 = 2.5` is exact in `f64`).

**Case 4 (histogram recording and reporting).** On `hdrHistogram(KitKey / "hist", highestTrackableValue = 100.millis.toNanos, 4, "ns")`, this runs an outer loop `1 to 11` and an inner loop `0L to 1579331` calling `update(i)`, calls `update(1579331)` one more time, and then calls `reportMetrics()`. Recounted, this is `11 × 1_579_332 + 1 = 17_372_653` recordings. There is no explicit assertion. The implicit assertions are: (a) every value is within trackable bounds (max `1_579_331 < 100_000_000`) and produces no overflow error, (b) the recorded count is `17_372_653`, and (c) `reportMetrics()` completes without error. We do not reduce the iteration count because that would weaken the port. In stage 2, we measure and report the runtime of this case.

**Case 5 (histogram overflow).** On a histogram configured like case 4, this calls `update(10.second.toNanos)` (`10_000_000_000`, exceeding the highest trackable value `100_000_000`) and asserts that `IllegalArgumentException` is thrown with a message containing `"can not be stored in this histogram"`. This value also exceeds the recordable bucket upper bound (§4), so it fails as out-of-range in both upstream and Rust. Note that `highestTrackableValue + 1` (`100_000_001`) lies inside the bucket upper bound and does not error upstream either (§4). The upstream message is `Given value $value can not be stored in this histogram (min: ${hist.getLowestDiscernibleValue}, max: ${hist.getHighestTrackableValue}})`, where the trailing `}` is an upstream typo. We reproduce the checked substring and do not reproduce the closing-brace typo (§2 errors).

## 2. Does the corresponding implementation already exist?

### Investigation of existing code

This section records the investigation at stage 1 (`b591452`). The stage 2 implementation is now merged: `crates/actor-testkit/bundle/src/metrics_kit.rs` and 13 files under `metrics_kit/` exist, and `crates/actor-testkit/bundle/Cargo.toml` lines 9 to 15 (ed9fba5) depend on `fraktor-actor`, `spin`, `hdrhistogram = "=7.6.0"` (`default-features = false`), and unix-only `libc`.

- At stage 1, `crates/actor-testkit/bundle` had no metrics modules. Existing modules were `coroner`, `default_timeout`, `event_filter`, `fraktorspec`, `implicit_sender`, `manual_scheduler`, `test_actors`, `test_kit`, and `test_kit_extension`, with no registry, gauge, histogram, or timer.
- Searching `crates/actor/bundle` for `metric`, `histogram`, and `gauge` returned no metrics implementation (only a string in `kernel/version`).
- Workspace dependencies included nothing equivalent to Codahale Metrics or HdrHistogram. `crates/actor-testkit/bundle/Cargo.toml` depended only on `fraktor-actor`.

Therefore, at stage 1, all 5 cases required adding new implementation code. The corresponding upstream files live not in testkit main (`src/main`) but in test sources (`src/test`) as a suite of `private[pekko]` internal utilities in package `org.apache.pekko.testkit.metrics` (`MetricsKit.scala`, `MetricsKitOps.scala`, `MetricKeyDSL.scala`, `AveragingGauge.scala`, `HdrHistogram.scala`, `KnownOpsInTimespanTimer.scala`, `FileDescriptorMetricSet.scala`, `MemoryUsageSnapshotting.scala`, `reporter/PekkoConsoleReporter.scala`). External dependencies were Codahale/Dropwizard Metrics (registry, counter, gauge, and reporter framework) and HdrHistogram (Java edition, value distribution recording).

### Additions (file layout)

The layout follows existing `crates/actor-testkit/bundle` conventions (1 module = 1 folder, 1 type = 1 file). To comply with the CI `syn-check` `type-per-file` rule (at most one `pub` struct, enum, or trait per file), the 3 configuration types are split into 3 files. `metrics_kit.rs` contains only `mod` declarations and direct-parent `pub use` re-exports (the `module-wiring` rule). All new `.rs` files, including newly written ones, carry the same Apache-2.0 header (SPDX line and Pekko origin notice) as existing files.

| File | Contents |
|:---|:---|
| `crates/actor-testkit/bundle/src/metrics_kit.rs` | Module declarations and re-exports |
| `.../metrics_kit/metrics_kit_value.rs` | `MetricsKit` (core struct holding registry and reporter) |
| `.../metrics_kit/metric_key.rs` | `MetricKey` (sanitizing key without validation errors) |
| `.../metrics_kit/metric.rs` | `Metric` (enum of registered metrics) |
| `.../metrics_kit/metrics_error.rs` | `MetricsError` (kind conflict, histogram out-of-range, invalid settings) |
| `.../metrics_kit/averaging_gauge.rs` | `AveragingGauge` (arithmetic mean gauge) |
| `.../metrics_kit/hdr_histogram.rs` | `HdrHistogram` (value distribution recorder) |
| `.../metrics_kit/known_ops_in_timespan_timer.rs` | `KnownOpsInTimespanTimer` (one-shot timer for known operation count) |
| `.../metrics_kit/file_descriptor/file_descriptor_metric_set.rs` | `FileDescriptorMetricSet` (returns 3 gauges: open, max, ratio) |
| `.../metrics_kit/file_descriptor_gauge.rs` | `FileDescriptorGauge` (gauge reading values from OS) |
| `.../metrics_kit/file_descriptor_value.rs` | `FileDescriptorValue` (successfully read value) |
| `.../metrics_kit/metrics_kit_settings.rs` | `MetricsKitSettings` (typed settings; sole public type) |
| `.../metrics_kit/metrics_reporter_kind.rs` | `MetricsReporterKind` (sole public type) |
| `.../metrics_kit/console_reporter_settings.rs` | `ConsoleReporterSettings` (sole public type) |
| `.../metrics_kit/console_reporter.rs` | `ConsoleReporter` (report formatting and output) |
| `crates/actor-testkit/bundle/specs/interface/console_reporter_contract.qnt` | Quint specification for the periodic reporter thread lifecycle (§6) |
| `crates/actor-testkit/bundle/tests/metrics_kit_spec.rs` | Port of the 5 upstream cases (retains upstream path at the top) |
| `crates/actor-testkit/bundle/tests/metrics_kit_property_test.rs` | PBT (§5; non-upstream, excluded from ledger counts) |

### Public API shape

Upstream `MetricsKit` is a trait mixed into test classes. In Rust, following the correspondence table, `MetricsKit` is an owned struct held as a field by tests. Because both the registry and callers access registered metrics, each metric is a handle type backed by `Arc` (upstream likewise exposes the same object in both the registry and return values).

```rust
// metric_key.rs (upstream MetricKeyDSL.MetricKey)
pub struct MetricKey { path: String }
impl MetricKey {
  pub fn from_string(root: &str) -> Self;        // upstream MetricKey.fromString
  pub fn child(&self, part: &str) -> Self;       // upstream operator /
  pub fn as_str(&self) -> &str;
}
impl core::fmt::Display for MetricKey;           // upstream toString = path

// averaging_gauge.rs (upstream AveragingGauge: LongAdder sum and count)
#[derive(Clone)]
pub struct AveragingGauge { /* Arc<AtomicI64 sum, AtomicI64 count> */ }
impl AveragingGauge {
  pub fn new() -> Self;
  pub fn add(&self, value: i64);                 // upstream add(Long)
  pub fn add_slice(&self, values: &[i64]);       // upstream add(Seq[Long])
  pub fn value(&self) -> f64;                    // upstream getValue (NaN when count is 0, §3)
}
impl Default for AveragingGauge;                 // same as new

// hdr_histogram.rs (upstream HdrHistogram; unit is display-only string)
#[derive(Clone)]
pub struct HdrHistogram { /* Arc<Mutex<hdrhistogram::Histogram<u64>>>, unit, and range */ }
impl HdrHistogram {
  pub fn new(highest_trackable_value: i64, number_of_significant_value_digits: u8, unit: &str)
    -> Result<Self, MetricsError>;
  pub fn update(&self, value: i64) -> Result<(), MetricsError>;            // upstream update
  pub fn update_with_count(&self, value: i64, count: i64) -> Result<(), MetricsError>;
  pub fn count(&self) -> u64;
  pub fn unit(&self) -> &str;
  pub fn min(&self) -> u64;                       // upstream getData.getMinValue (0 when empty)
  pub fn max(&self) -> u64;                       // upstream getData.getMaxValue (0 when empty)
}

// known_ops_in_timespan_timer.rs (upstream KnownOpsInTimespanTimer)
#[derive(Clone)]
pub struct KnownOpsInTimespanTimer { /* Arc<start Instant, stop Mutex<Option<Instant>>> */ }
impl KnownOpsInTimespanTimer {
  pub fn new(expected_ops: i64) -> Self;         // starts timing on construction
  pub fn stop(&self) -> bool;                    // true only on the first call
  pub fn count(&self) -> i64;                    // always expected_ops
  pub fn elapsed(&self) -> i64;                  // signed ns (§3 I5)
  pub fn avg_duration_nanos(&self) -> i64;       // ns/op
  pub fn ops_per_second(&self) -> f64;           // op/s
}

// metric.rs (registered metric; values are handles sharing state with the registry)
#[derive(Clone)]
pub enum Metric {
  AveragingGauge(AveragingGauge),
  HdrHistogram(HdrHistogram),
  KnownOpsInTimespanTimer(KnownOpsInTimespanTimer),
  FileDescriptorGauge(FileDescriptorGauge),
}

// file_descriptor_value.rs / file_descriptor_gauge.rs
pub enum FileDescriptorValue {
  Open(u64),
  Max(u64),
  Ratio(f64),
}
impl FileDescriptorGauge {
  pub fn value(&self) -> std::io::Result<FileDescriptorValue>;
}

// metrics_kit_value.rs (subset of upstream MetricsKit and MetricsKitOps used by the 5 cases)
// Because the registry is shared with the periodic reporter thread via Arc<Mutex<...>>,
// public methods take &self.
// MetricsKit is the sole public type in this file; helper types like stop guards stay private.
pub struct MetricsKit { /* shared: Arc<MetricsKitShared> (registry: Mutex<BTreeMap<String, Metric>>,
                           stop flag and Condvar, reporter) */ }
impl MetricsKit {
  pub fn new(settings: MetricsKitSettings) -> Self;   // typed replacement for upstream metricsConfig; writes to stdout
  pub fn with_output(settings: MetricsKitSettings, output: Box<dyn Write + Send>) -> Self;
                                                      // constructor for replacing report output in tests
  pub fn registered_metrics(&self) -> BTreeMap<String, Metric>;  // upstream registeredMetrics;
                                                      // locks and returns a cloned snapshot rather than a borrow
  pub fn average_gauge(&self, key: &MetricKey) -> Result<AveragingGauge, MetricsError>;
  pub fn timed_with_known_ops<T>(&self, key: &MetricKey, ops: i64, run: impl FnOnce() -> T)
    -> Result<T, MetricsError>;
  pub fn hdr_histogram(&self, key: &MetricKey, highest_trackable_value: i64,
    number_of_significant_value_digits: u8, unit: &str) -> Result<HdrHistogram, MetricsError>;
  pub fn measure_file_descriptors(&self, key: &MetricKey) -> Result<(), MetricsError>;
  pub fn report_metrics(&self) -> std::io::Result<()>; // upstream reportMetrics
  pub fn report_and_clear_metrics(&self);        // upstream reportAndClearMetrics
  pub fn clear_metrics(&self);                   // covers upstream clearMetrics(MetricFilter.ALL)
  pub fn shutdown_metrics(&self);                // upstream shutdownMetrics; idempotent; requests stop on the
                                                      // periodic reporter thread and waits until it finishes;
                                                      // a report started before stop may finish before return (§2 "Shutdown boundary")
}
impl Drop for MetricsKit;                        // stops and joins the periodic reporter thread even if shutdown_metrics was not called
```

The `Metric` variants for averaging gauge, histogram, and timer, `HdrHistogram::min` and `HdrHistogram::max`, and `impl Default for AveragingGauge` were added by the test assignee (end of §12). Tests extract values from `registered_metrics()` using `let Metric::KnownOpsInTimespanTimer(timer) = ... else { ... }` rather than exhaustive `match` expressions, so adding `Metric::FileDescriptorGauge` did not require changing those extractions. For public API changes to file descriptor gauges, see [the #454 design](issue-454-file-descriptor-gauge.md).

Here are 6 design decisions.

1. **Represent exceptions with `Result`.** Upstream uses `IllegalArgumentException` for kind conflicts and histogram overflow. Following the correspondence table (`Throwable` handling) and existing porting conventions, public APIs return `Result<_, MetricsError>`. Case 5 checks that the returned error's `Display` output contains `"can not be stored in this histogram"`. The message text is `Given value {value} can not be stored in this histogram (min: {lowest_discernible_value}, max: {highest_trackable_value})`, omitting the upstream trailing `}` typo. The asserted substring is unchanged.
2. **Represent `timed_with_known_ops`'s `finally` with a drop guard.** In Rust, if a closure panics, stack unwinding skips subsequent code, so explicit call ordering cannot guarantee `finally`. We use a private RAII guard inside `metrics_kit_value.rs` that holds a reference to the timer and calls `stop()` in `Drop`, placed in scope from before `run()` until function exit. Whether returning normally or unwinding from a panic, leaving the scope always calls `stop()`. Because the guard relies on `Drop`, it imposes no `UnwindSafe` bound on the closure. Stopping on panic is listed in §10 for unit testing.
3. **Map key `/` to a named `child` method.** We do not mimic Scala's operator DSL by implementing Rust's `Div` trait. Key sanitization rules match upstream exactly (§4).
4. **Match upstream registration key generation rules per method.** `hdr_histogram` registers under the argument key joined with `"hdr-histogram"` (for example, `metrics-kit.hist.hdr-histogram`, matching upstream `MetricsKitOps.scala` `(key / "hdr-histogram")`). Calling both `average_gauge` and `hdr_histogram` with the same key therefore does not collide. `measure_file_descriptors` registers 3 sanitized keys by joining `file-descriptors.open`, `file-descriptors.max`, and `file-descriptors.ratio` under the argument key joined with `"file-descriptors"` (see the concrete example under case 1). Calling it again with the same key returns an error even for the same kind rather than reusing existing gauges, because upstream `registerAll` (`MetricRegistry.java` lines 595 to 603) calls `register` one entry at a time and `register` throws `IllegalArgumentException("A metric named " + name + " already exists")` for any existing name (lines 164 to 169). This differs from the other 3 methods (`average_gauge`, `timed_with_known_ops`, `hdr_histogram`) which use `getOrRegister` (I2). Because upstream registers one by one, a collision partway leaves earlier keys registered (not all-or-nothing). The initial Rust implementation (`metrics_kit_value.rs` lines 282 to 298 (ed9fba5)) pre-checked all keys for all-or-nothing behavior, but #351 aligned it with upstream: register `open`, `max`, and `ratio` one by one and abort on collision with `"A metric named <key> already exists"`, leaving previously registered gauges in place (I8).
5. **Look up the derived key first when retrieving `hdr_histogram`.** If the existing metric has the same kind, return the existing handle without validating arguments. If absent, construct and register the requested histogram. If a different kind exists, construct the requested histogram for diagnostics, so invalid arguments fail with a construction error first (`MetricsKit.scala` lines 165 to 175, `HdrHistogram.scala` line 34). Rust changes follow [the #452 design](issue-452-metric-kind-conflict.md).
6. **Return a typed conflict error when construction succeeds on a kind mismatch.** `MetricsError::KindConflict { key, existing, requested }` stores the registered kind in `existing`. In all three registration methods, the candidate concrete type matches the requested type, so both `Was` and `expected` display `requested`.

### Configuration (replacing HOCON)

The upstream spec loads settings via `ConfigFactory.load()`, and `MetricsKitSettings` reads `pekko.test.metrics.reporters`, `pekko.test.metrics.reporter.console.scheduled-report-interval`, and `pekko.test.metrics.reporter.console.verbose`. Defaults live only in test resources (`src/test/resources/reference.conf`), not in testkit main `reference.conf` (reporters is `[console]`, scheduled-report-interval is `0 ms`, verbose is `false`). We do not build a HOCON parser; following #154 decision D1 and G0b decision E, we use typed inputs.

```rust
pub struct MetricsKitSettings {
  pub reporters: Vec<MetricsReporterKind>,       // default: [Console]
  pub console: ConsoleReporterSettings,
}
pub enum MetricsReporterKind { Console }
pub struct ConsoleReporterSettings {
  pub scheduled_report_interval: core::time::Duration,  // default: 0 (no periodic reporting)
  pub verbose: bool,                                    // default: false
}
impl Default for MetricsKitSettings;  // mirrors test-side reference.conf defaults above
```

This snippet shows all 3 types together for illustration; actual placement splits them across 3 files as listed in the file table (`type-per-file`).

`reporters` follows upstream `settings.Reporters.contains("console")`. Duplicate `Console` entries still create at most 1 reporter, and an empty list creates 0 reporters so `report_metrics()` does nothing. When `verbose` is `true`, reports include the percentile distribution (corresponding to upstream `PekkoConsoleReporter`'s `outputPercentileDistribution`); when `false`, they omit it. Timer report duration formatting reuses `PrettyDurationInput` (`fraktor_actor::kernel::pretty_duration::PrettyDurationInput`) already implemented in `crates/actor/bundle`.

What this replacement cannot represent is malformed HOCON text (wrong value types or string values for nonexistent keys); those are documented in §4 as unrepresentable inputs. Upstream configuration also contains graphite reporter keys, but `MetricsKit.initMetricReporters` only instantiates the console reporter, making graphite dead configuration. We do not implement it. This is not a case exclusion, only a decision not to add dead API that does not run upstream either.

### Histogram implementation (new dependency)

Recording value distributions (logarithmic bucket and sub-bucket aggregation) is provided by the Java HdrHistogram library. We compared two approaches for Rust and **recommend Option A**.

- **Option A (recommended): add the `hdrhistogram` crate as a dependency of `fraktor-testkit`.** This crate is a Rust port of Gil Tene's HdrHistogram, whose semantics for recording, counts, min, max, and percentiles correspond to the Java version used upstream. We disable default features such as serialization (`default-features = false`), skip the sync wrapper, and wrap it in our own `Mutex`. Because error types differ, out-of-range recording errors are translated to `MetricsError` (decision 1 in §2) with the Pekko message text. The dependency is added only to std-based testkit and does not affect `fraktor-actor` kernel `no_std`.
- **Option B: implement bucket aggregation in-house.** This adds no dependencies, but porting all Java HdrHistogram index math (bucket widths, sub-bucket half-shifts, percentile rounding) exceeds the scope and risk budget of this size-1 issue. Kept only as a fallback if Option A is rejected in review.

The 5 upstream cases do not assert percentiles (case 4 checks only counts and lack of overflow). Stage 2 locked count, min, and max for the upstream input sequence in unit tests. In #299, percentiles, mean, and distributions are matched exactly to upstream as report output (§2 "Computing histogram values", §15 R15 to R19 and R21). Because the crate's `iter_quantiles` does not match upstream, distributions, percentiles, and mean are computed from `iter_recorded()` using upstream rules.

### File descriptors

Upstream reads open count, max limit, and ratio via method handles on `UnixOperatingSystemMXBean` (`FileDescriptorMetricSet.scala` lines 35 to 40 and 48 to 63). The JVM produces these values. In #340 we verified behavior on macOS using JVM Java 26 (2026-11-28). On unix platforms, Rust matches upstream values as follows.

- **Open count.** On Linux, prefer counting entries in `/proc/self/fd`, falling back to `/dev/fd` if unreadable (for stability in minimal containers). Upstream JVM excludes the descriptor it opens to perform the read. Rust `read_dir` includes the open directory descriptor as 1 entry. We therefore subtract 1 (`saturating_sub(1)`, which never underflows because the directory's own entry is always present) to match upstream in the same process. This deduction was implemented in #299 (PR #354).
- **Max limit.** Reading `getrlimit(RLIMIT_NOFILE)` requires a unix-only `libc` dependency in `fraktor-testkit`. This dependency is also confined to testkit and does not affect kernel `no_std`. Upstream JVM returns the soft limit (`rlim_cur`) from `getrlimit(RLIMIT_NOFILE)` with no special handling for unlimited. Pekko's behavior is to return the soft limit, and fraktor mirrors that (`file_descriptor_gauge.rs` lines 77 to 95 (ed9fba5), `rlim_cur`).
  - **Upstream JVM raises soft limit at startup via `-XX:+MaxFDLimit`, so values differ in the same environment.** Because the JVM enables `-XX:+MaxFDLimit` by default at startup, upstream reported 1048576 both when soft was 1024 and when soft was unlimited (measured on macOS; only with `-XX:-MaxFDLimit` did it return the actual soft limit 1024 or `9223372036854775807`). Raising the limit is JVM process initialization, not Pekko behavior.
  - **The fraktor library does not modify process rlimits.** It never calls `setrlimit`. The test process's soft limit is returned directly.
  - **Unlimited values.** `RLIM_INFINITY` is `2^63 - 1` (`9223372036854775807`) on macOS and `u64::MAX` on Linux. On Linux, the kernel disallows `RLIMIT_NOFILE` values above `nr_open` (default 1048576), so Linux does not reach unlimited. The public gauge returns `FileDescriptorValue::Max(u64)` and formats it as a decimal integer in reports. For macOS unlimited, this prints `9223372036854775807`, matching upstream `Long` `%s` under `-XX:-MaxFDLimit`. We do not naively cast to `i64`. In #528, the public gauge also returns `2^63 - 1` accurately (#353).
- **Ratio.** This is `open / max` as `f64` (`FileDescriptorRatioGauge.java` lines 43 to 45 `Ratio.of(open, max)` and `RatioGauge.java` lines 41 to 47 `numerator / d`; `NaN` if the denominator is 0, `NaN`, or infinite). Reports format it using `Double.toString` rules (§2 "Formatting rules"). Ratios below 0.001 use scientific notation. Examples verified on upstream JVM: `4.0 / 1048576.0` formats as `3.814697265625E-6`, `42.0 / 1048576.0` as `4.00543212890625E-5`, and `4.0 / 9223372036854775807.0` as `4.336808689942018E-19`. Rust `{}` decimal formatting (`0.000003814697265625`) is not used.
- **Testing.** Tests call `libc::getrlimit(RLIMIT_NOFILE)` in the same process to read the soft limit and verify that the reported max line matches that decimal value. We do not hardcode numbers like 1048576 (§15 R6w).
- **Ledger.** Record this as a JVM environment difference and count the node as ported (§7).

On non-unix platforms (including Windows CI), the 3 gauges are still registered and case 1 is not skipped. Upstream case 1 also passes on Windows without skipping (it checks registration only and never reads gauge values; only the separate `FileDescriptorMetricSetSpec` skips reading values). On non-unix, open and max return `Err(Unsupported)` and ratio returns `Ok(FileDescriptorValue::Ratio(f64::NAN))`. On unix, if reading a requested value fails, that `io::Error` is returned. Ratio reads open then max, returning the first failure; if both succeed and max is 0, ratio is `NaN`. Because CI runs Linux and Windows (no macOS) and `fraktor-actor` dev-dependencies build and lint `fraktor-testkit` on Windows as well, the non-unix branch compiles with zero warnings.

### Reporter and report format

#### Line number notation

In this section, upstream lines are written as "filename line N" and refer to Pekko v2.0.0 (`9fbd2283b1cf701c90a1223bf621942c191db61f`), always including the filename. Repository lines are written as "`path` line N (ed9fba5)" and refer to `origin/main` commit `ed9fba5d5bb071c6ac32373e2d50b871d087bb3d`. Because that branch only added design docs, `docs/design/issue-299/`, and `crates/actor-testkit/bundle/specs/interface/console_reporter_contract.qnt` on top of ed9fba5 (verifiable with `git diff --name-only ed9fba5`), Rust line numbers matched ed9fba5. On the PR #354 branch, production code changed too, so additions in the §17 revision cite "`path` line N (ff00fe4)" without rewriting earlier `(ed9fba5)` citations. Upstream files are:

| Full name | Location |
|:---|:---|
| `PekkoConsoleReporter.scala` | `testkit/src/test/scala/org/apache/pekko/testkit/metrics/reporter/` (Pekko v2.0.0) |
| `KnownOpsInTimespanTimer.scala`, `FileDescriptorMetricSet.scala`, `FileDescriptorMetricSetSpec.scala`, `MetricsKit.scala`, `MetricsKitOps.scala`, `HdrHistogram.scala` | `testkit/src/test/scala/org/apache/pekko/testkit/metrics/` (Pekko v2.0.0) |
| `PrettyDuration.scala` | `actor/src/main/scala/org/apache/pekko/util/` (Pekko v2.0.0) |
| `Dependencies.scala` | `project/` (Pekko v2.0.0): metrics-core 4.2.40, HdrHistogram 2.2.2, Scala 2.13.18 and 3.3.9 (lines 45 to 48; default is first entry 2.13.18, line 58) |
| `AbstractHistogram.java`, `PercentileIterator.java`, `AbstractHistogramIterator.java` | `org/HdrHistogram/` in HdrHistogram 2.2.2 sources jar |
| `MetricRegistry.java`, `RatioGauge.java`, `ScheduledReporter.java` | `com/codahale/metrics/` in metrics-core 4.2.40 sources jar |
| `FileDescriptorRatioGauge.java` | `com/codahale/metrics/jvm/` in metrics-jvm 4.2.40 sources jar |

#### Deriving example outputs

All output examples in this section were produced by running upstream code. The script lives at `docs/design/issue-299/derive-console-reporter-examples.sh`. It extracts Pekko v2.0.0 `PekkoConsoleReporter.scala`, `AveragingGauge.scala`, `HdrHistogram.scala`, `KnownOpsInTimespanTimer.scala`, `FileDescriptorMetricSet.scala`, `PrettyDuration.scala`, and `PekkoMetricRegistry` from `MetricsKit.scala` lines 203 to 217 via `git show v2.0.0:<path>`, downloads jars from Maven Central (Scala 2.13.18 compiler, metrics-core and metrics-jvm 4.2.40, HdrHistogram 2.2.2, slf4j-api 1.7.36, verified by `.sha1`), and compiles and runs them with the driver `docs/design/issue-299/ConsoleReporterExamples.scala`. It compares stdout against `docs/design/issue-299/console-reporter-examples.expected`, printing `the output matches console-reporter-examples.expected` and exiting 0 on match. Passing `--print` prints output without comparing. Both `java` runs pin locale to en-US (`-Duser.language=en -Duser.country=US` plus `-Duser.language.format=en -Duser.country.format=US` for the FORMAT category). Because upstream `"...".format` uses the JVM default FORMAT locale, omitting the pin on a German-locale machine prints commas such as `mean = 10,09 ns` and mismatches `.expected` (§2 "Formatting rules", `Locale` row). Even with a German locale set in `JAVA_TOOL_OPTIONS`, the pinned script matched while the unpinned version diverged with `mean = 789666,04 ns` and `stddev = 455913,92` (verified 2026-11-28). The rest of `MetricsKit.scala` requires scalatest and config libraries and does not affect report formatting, so it is excluded. The driver supplies a stub `OperatingSystemMXBean` to the constructor (`FileDescriptorMetricSet.scala` line 31) to fix file descriptor values, and overrides `elapsedTime` on `KnownOpsInTimespanTimer` (`KnownOpsInTimespanTimer.scala` line 42, `def`) to fix elapsed time. `avgDuration` and `opsPerSecond` compute from `elapsedTime` using upstream definitions (lines 44 and 46).

`data.outputPercentileDistribution(output, 1)` at `PekkoConsoleReporter.scala` line 152 resolves to the `(PrintStream, Double outputValueUnitScalingRatio)` overload at `AbstractHistogram.java` lines 1737 to 1740 (`1` is `Double` scaling ratio 1.0; the `int` overload at lines 1752 to 1756 takes 3 arguments). This overload defaults ticks per half-distance to 5 and delegates to line 1769.

In this revision, running on Java 26 JVM matched `.expected` (2026-11-28). The §17 revision inserted 4 sections verifying percentile ranks and distribution footer digits (`=== HdrHistogram: 999 1s and one 2, the 99.9% rank at 1000` through `=== HdrHistogram: 0 significant digits, verbose`) before `=== class names`. Line numbers of earlier sections did not change, and Java 26 still matched after the addition (2026-11-28).

#### Upstream structure and Rust mapping

Upstream `report` (`PekkoConsoleReporter.scala` lines 38 to 60) prints 8 categories in fixed order: 5 standard categories (gauges, counters, histograms, meters, timers, lines 46 to 51) and 3 custom categories (`KnownOpsInTimespanTimer`, `HdrHistogram`, `AveragingGauge`, lines 53 to 56). For each category, `printMetrics` (`PekkoConsoleReporter.scala` lines 62 to 71) does nothing if empty (line 63); otherwise it prints a 1-line banner (line 64), prints `"  " + key` (line 66) and value lines for each entry, and prints 1 blank line after the category (line 69). Empty categories produce neither banner nor blank line (line 63 `if (metrics.nonEmpty)`). At the end of the report, it prints one more blank line and flushes (lines 58 to 59). Thus an empty registry emits a single newline, and a non-empty report ends with 2 blank lines.

Banners are produced by `printWithBanner` (`PekkoConsoleReporter.scala` lines 159 to 168). It writes `s = "-- " + simpleName(...)`, a space, `ConsoleWidth - s.length - 1` hyphens (`ConsoleWidth = 80`, line 36), and a newline. For a name of length `n`, there are `76 - n` hyphens, making the line 80 characters excluding the newline (if `n > 76`, 0 hyphens are written and the line exceeds 80). `simpleName` (lines 171 to 175) takes the substring after the last `.` of the runtime class's full name. The name comes from the runtime class of the first entry in that category, not the category itself (line 64 `metrics.head._2.getClass`).

Rust's `Metric` (`crates/actor-testkit/bundle/src/metrics_kit/metric.rs` lines 23 to 32 (ed9fba5)) has only 4 variants. Of the 8 upstream categories, Rust prints the following 4 in this order:

| Order | Upstream category | Included Rust variants | Upstream lines |
|:---|:---|:---|:---|
| 1 | Gauges (standard) | `AveragingGauge` and `FileDescriptorGauge` | `PekkoConsoleReporter.scala` line 47, `printGauge` lines 85 to 87 |
| 2 | `KnownOpsInTimespanTimer` | `KnownOpsInTimespanTimer` | `PekkoConsoleReporter.scala` line 54, lines 128 to 136 |
| 3 | `HdrHistogram` | `HdrHistogram` | `PekkoConsoleReporter.scala` line 55, lines 138 to 153 |
| 4 | `AveragingGauge` | `AveragingGauge` | `PekkoConsoleReporter.scala` line 56, lines 155 to 157 |

- **`AveragingGauge` appears twice.** Upstream `AveragingGauge` also extends `Gauge[Double]` (`AveragingGauge.scala`), so it appears in both the gauge category (`value = ...`) and the `AveragingGauge` category (`avg = ...`).
- **The 3 file descriptor metrics appear only in the gauge category.** Upstream defines all 3 as `Gauge` (`FileDescriptorMetricSet.scala` lines 35 to 40), not in a custom category.
- **Counters, Codahale histograms, meters, and timers are omitted.** Because the Rust registry does not contain those categories, omitting them matches upstream's empty-category rule (line 63).

#### Banner names (decision on question 1)

Banner names follow the upstream rule (`PekkoConsoleReporter.scala` line 64, lines 171 to 175): the runtime class name of the first entry in the category. Upstream runtime class names were verified from `FileDescriptorMetricSet.scala` compiled with Pekko's default Scala 2.13.18 (`=== class names` in `.expected`).

| Rust entry | Upstream runtime class | Banner name |
|:---|:---|:---|
| `Metric::AveragingGauge` | `org.apache.pekko.testkit.metrics.AveragingGauge` | `AveragingGauge` |
| Open `FileDescriptorGauge` | Anonymous class at `FileDescriptorMetricSet.scala` line 35: `...FileDescriptorMetricSet$$anon$1` | `FileDescriptorMetricSet$$anon$1` |
| Max `FileDescriptorGauge` | Anonymous class at line 38: `...FileDescriptorMetricSet$$anon$2` | `FileDescriptorMetricSet$$anon$2` |
| Ratio `FileDescriptorGauge` | `com.codahale.metrics.jvm.FileDescriptorRatioGauge` at line 40 | `FileDescriptorRatioGauge` |
| `Metric::KnownOpsInTimespanTimer` | `...KnownOpsInTimespanTimer` | `KnownOpsInTimespanTimer` |
| `Metric::HdrHistogram` | `...HdrHistogram` | `HdrHistogram` |

Because the gauge category is sorted by key, when only the 3 file descriptor gauges are present, the first entry is `...file-descriptors-max`, so the banner is `-- FileDescriptorMetricSet$$anon$2 ` followed by 45 hyphens. Option A from the earlier draft (`-- FileDescriptorGauge`) does not exist upstream and is rejected. Because Rust can emit the exact upstream names, question 1 is closed.

#### Lines per category

Value lines copy upstream format strings verbatim, including exact leading space counts.

**Gauge** (`PekkoConsoleReporter.scala` lines 85 to 87): `             value = {value}` (13 spaces before `value`). `{value}` is `getValue` formatted with `%s`.

| Entry | Upstream value | `%s` result | Upstream lines |
|:---|:---|:---|:---|
| `AveragingGauge` | `Double` (sum / count) | `Double.toString` (`2.5`, `2.0`, `1.0E-4`, `NaN`) | `AveragingGauge.scala` `getValue` |
| Open, max (unix) | `Long` | Decimal integer (`42`, `1024`) | `FileDescriptorMetricSet.scala` lines 35 to 39, 55 to 63 |
| Open, max (non-unix) | No value; `getValue` throws `ClassCastException` | No value line (see "Non-unix file descriptors" below) | `FileDescriptorMetricSet.scala` lines 48 to 53, 61 to 63 |
| Ratio (unix) | `Double` (open / max; `NaN` if max is 0) | `Double.toString` (`0.041015625`; below 0.001 uses scientific notation like `3.814697265625E-6`) | `FileDescriptorRatioGauge.java` lines 43 to 45, `RatioGauge.java` lines 41 to 47 |
| Ratio (non-unix) | `Double.NaN` | `NaN` | `FileDescriptorRatioGauge.java` lines 46 to 47, `RatioGauge.java` lines 43 to 44 |

**`KnownOpsInTimespanTimer`** (`PekkoConsoleReporter.scala` lines 128 to 136): 4 lines.

```
               ops = {getCount as %d}
              time = {PrettyDuration of elapsedTime ns}
             ops/s = {opsPerSecond as %2.2f}
               avg = {PrettyDuration of avgDuration ns}
```

Values are defined in `KnownOpsInTimespanTimer.scala` lines 29 to 46. `elapsedTime = stopTime.get - startTime` (line 42), so before stop (`stopTime` is 0) it evaluates to `0 - startTime` (`startTime = System.nanoTime`, line 29). `avgDuration = (elapsedTime.toDouble / expectedOps).toLong` (line 44), and `opsPerSecond = expectedOps.toDouble / (elapsedTime.toDouble / 1_000_000_000)` (line 46). `PrettyDuration` (`PrettyDuration.scala` lines 42 to 61) calls `chooseUnit` (lines 63 to 73), picking the first unit among days, hours, minutes, seconds, milliseconds, and microseconds whose converted value is greater than 0, or nanoseconds if all are 0 or less. The number uses `%.4g` with `Locale.ROOT` (lines 51 to 55), and units are `ns`, `μs`, `ms`, `s`, `min`, `h`, `d` (lines 75 to 83). Negative nanoseconds therefore always use `ns` and may use `%.4g` scientific notation.

Values verified against upstream (`=== timers` in `.expected`):

| Ops | Elapsed (ns) | `time` | `ops/s` | `avg` |
|---:|---:|:---|:---|:---|
| 10 | 1,234,567 | `1.235 ms` | `8100.01` | `123.5 μs` |
| 10 | 0 | `0.000 ns` | `Infinity` | `0.000 ns` |
| 10 | −123,456,789,012,345 (unstopped) | `-1.235e+14 ns` | `-0.00` | `-1.235e+13 ns` |
| 0 | 1,000 | `1.000 μs` | `0.00` | `1.068e+05 d` (`avgDuration` is `Long.MaxValue`) |
| 0 | 0 | `0.000 ns` | `NaN` | `0.000 ns` |
| 0 | −123,456,789,012,345 | `-1.235e+14 ns` | `-0.00` | No line; `avgDuration` is `Long.MinValue` and `.nanos` throws `IllegalArgumentException` (`scala.concurrent.duration.FiniteDuration` range is ±(2^63−1) ns) |

**`HdrHistogram`** (`PekkoConsoleReporter.scala` lines 138 to 153): 9 lines. `count` and `median` are not printed (those belong to `printHistogram` for Codahale histograms, lines 89 to 102).

```
               min = {getMinValue as %d} {unit}
               max = {getMaxValue as %d} {unit}
              mean = {getMean as %2.2f} {unit}
            stddev = {getStdDeviation as %2.2f}
              75% <= {getValueAtPercentile(75.0) as %d} {unit}
              95% <= {getValueAtPercentile(95.0) as %d} {unit}
              98% <= {getValueAtPercentile(98.0) as %d} {unit}
              99% <= {getValueAtPercentile(99.0) as %d} {unit}
            99.9% <= {getValueAtPercentile(99.9) as %d} {unit}
```

Only `stddev` omits the unit (line 144). When `verbose` is `true`, the percentile distribution follows these 9 lines (lines 151 to 152).

**`AveragingGauge`** (`PekkoConsoleReporter.scala` lines 155 to 157): `                avg = {getValue as %2.2f}` (16 spaces before `avg`).

#### Line endings

Upstream line endings use `%n` (`PekkoConsoleReporter.scala` lines 74 to 157) and `println` (lines 58, 66, 69, 167), both emitting JVM `line.separator` (CRLF on Windows, LF elsewhere). Only the percentile distribution hardcodes `\n` (`AbstractHistogram.java` lines 1777, 1789, 1790, 1825 to 1831), emitting LF on all platforms. The script ran the same report with `-Dline.separator=$'\r\n'` to confirm this mix (`=== crlf:` section in `.expected`, where CR is rendered as `<CR>`).

Rust matches this. Report line separators use `"\r\n"` under `cfg(windows)` and `"\n"` elsewhere, while distribution table lines (header, blank line, data rows, and the 3 `#[` lines) always use `"\n"`. Tests on CI `windows-latest` build expected strings with these separators.

#### Output examples

Two examples excerpted from `.expected` (both end with 2 blank lines, omitted here).

Gauge and `AveragingGauge` categories (`metrics-kit.avg-size` with 1, 2, 3, 4 added, plus the 3 file descriptor gauges with open 42 and max 1024; `=== gauges: averaging gauge and file descriptors 42/1024`). The gauge banner is `-- AveragingGauge` because the averaging gauge is first in key order.

```
-- AveragingGauge --------------------------------------------------------------
  metrics-kit.avg-size
             value = 2.5
  metrics-kit.file-desc.file-descriptors.file-descriptors-max
             value = 1024
  metrics-kit.file-desc.file-descriptors.file-descriptors-open
             value = 42
  metrics-kit.file-desc.file-descriptors.file-descriptors-ratio
             value = 0.041015625

-- AveragingGauge --------------------------------------------------------------
  metrics-kit.avg-size
                avg = 2.50
```

`HdrHistogram` (0 to 4 recorded once each, max 100,000,000, 4 significant digits, unit `ns`, `verbose = true`; `=== HdrHistogram: 0..4, verbose`).

```
-- HdrHistogram ----------------------------------------------------------------
  metrics-kit.hist.hdr-histogram
               min = 0 ns
               max = 4 ns
              mean = 2.00 ns
            stddev = 1.41
              75% <= 3 ns
              95% <= 4 ns
              98% <= 4 ns
              99% <= 4 ns
            99.9% <= 4 ns
       Value     Percentile TotalCount 1/(1-Percentile)

      0.0000 0.000000000000          1           1.00
      0.0000 0.100000000000          1           1.11
      0.0000 0.200000000000          1           1.25
      1.0000 0.300000000000          2           1.43
      1.0000 0.400000000000          2           1.67
      2.0000 0.500000000000          3           2.00
      2.0000 0.550000000000          3           2.22
      2.0000 0.600000000000          3           2.50
      3.0000 0.650000000000          4           2.86
      3.0000 0.700000000000          4           3.33
      3.0000 0.750000000000          4           4.00
      3.0000 0.775000000000          4           4.44
      3.0000 0.800000000000          4           5.00
      4.0000 0.825000000000          5           5.71
      4.0000 1.000000000000          5
#[Mean    =       2.0000, StdDeviation   =       1.4142]
#[Max     =       4.0000, Total count    =            5]
#[Buckets =           13, SubBuckets     =        32768]
```

#### Key ordering

- **Standard gauges are sorted by key.** `getGauges(filter)` passed by `ScheduledReporter.report()` copies entries into a `TreeMap` (`MetricRegistry.java` lines 533 to 542). Order is `String.compareTo`, which is UTF-16 code unit lexicographical order.
- **The 3 custom categories are not sorted by key.** `PekkoMetricRegistry.filterFor` (`MetricsKit.scala` lines 212 to 216) iterates `MetricRegistry.getMetrics` (`MetricRegistry.java` lines 606 to 608, a wrapper around `ConcurrentHashMap`), yielding hash-table order. In `.expected`, the `avg` section of `=== averaging gauges` came out as `b-tiny`, `a-empty`, `c-quarter`, `e-eighth`, `d-whole`, confirming it is not key-sorted. Neither upstream tests nor docs promise a specific order here.

Rust outputs all 4 categories in key order. Following the owner's instruction (entries ordered by key), narrowing an unspecified order to key order falls under `pekko-semantics-first.md`'s rule that narrowing allowed behavior is not a divergence. Comparison uses UTF-16 code units. Because Rust `BTreeMap` uses UTF-8 byte order, mixing characters above U+10000 with U+E000 to U+FFFF reverses order (in Java U+1F600 precedes U+E000; in UTF-8 it is reversed, confirmed by `=== key order` in `.expected`). Entries are therefore re-sorted by UTF-16 code units after grouping by category.

#### Formatting rules

| Format | Upstream result | Rust implementation |
|:---|:---|:---|
| `%d` | Decimal, no grouping separators | `Display` for `i64` and `u64` |
| `%s` for `Double` | `Double.toString`: decimal for `1e-3 <= abs(v) < 1e7`, scientific notation such as `1.0E-4` outside that range, `.0` on whole numbers, `NaN`, `Infinity`, `-Infinity` | Dedicated function in testkit with the same rules; shortest digits use Rust's algorithm (row 1 of the differences table below) |
| `%2.2f`, `%12.4f`, `%2.12f`, `%14.2f` | Rounds `Double.toString` shortest digits with HALF_UP (`0.125` becomes `0.13`, `1.125` becomes `1.13`); negative gets `-`, `-0.0` and small negatives become `-0.00`; `NaN`, `Infinity`, `-Infinity` keep those spellings; right-aligned width | Single function rounding shortest digits with HALF_UP and right-aligning to width; do not use Rust `{:.2}`, which rounds exact binary values to even (`0.125` becomes `0.12`) |
| `%.4g` (`PrettyDuration`) | Rounds shortest digits with HALF_UP to 4 significant digits; decimal if rounded exponent is in [-4, 4), otherwise `1.235e+14`; negative gets `-` | Positive nanoseconds use `fraktor_actor::kernel::pretty_duration::PrettyDurationInput::Finite(..).pretty()` (same rules); 0 and negative use a testkit function matching `fraktor-actor`'s `pretty_duration_format::format_g` (which is `pub(crate)` and non-negative only), formatting negatives as `-` plus absolute value with unit `ns` |
| `Locale` | `"...".format` in `PekkoConsoleReporter.scala` uses JVM default locale; distribution uses `Locale.US` (`AbstractHistogram.java` lines 1796, 1802, 1824 to 1831); `PrettyDuration` uses `Locale.ROOT` | Always `.` (row 2 of the differences table below) |

#### Computing histogram values

- **The 9 percentile lines.** `getValueAtPercentile` (`AbstractHistogram.java` lines 1432 to 1454) steps the requested percentile down by 1 ulp (lines 1435 to 1436), computes `ceil(p × totalCount / 100)` (lines 1439 to 1440, clamped to at least 1 at line 1442), and returns the value at the first index whose cumulative count is **greater than or equal to** that rank (`>=` at line 1446). When `p` is 0 it returns `lowestEquivalentValue`, otherwise `highestEquivalentValue` (lines 1448 to 1450). For the 5 values 0 to 4, 75% gives `ceil(3.75) = 4`th value, which is 3.
  - **Rank formula (matching upstream evaluation order).** Upstream computes the rank in 3 steps, and Rust follows the same order:
    1. Line 1436: `requestedPercentile = Math.min(Math.max(Math.nextAfter(percentile, Double.NEGATIVE_INFINITY), 0.0D), 100.0D)`. Step down 1 ulp, then clamp to 0..100.
    2. Lines 1439 to 1440: `(long) Math.ceil((requestedPercentile * getTotalCount()) / 100.0D)`. **Multiply** percentile by total count first, then **divide** by 100, then take `ceil`.
    3. Line 1442: clamp values below 1 to 1.
  - In Rust this is `f64::next_down` (1 ulp down, matching `Math.nextAfter(x, NEGATIVE_INFINITY)`), `clamp(0.0, 100.0)`, `((p * total as f64) / 100.0).ceil().max(1.0)`. Do not divide before multiplying (`(p / 100.0) * total`).
  - Production code at ff00fe4 (`console_reporter.rs` line 318 (ff00fe4)) used `((percentile / 100.0) * self.total as f64).ceil().max(1.0)`, missing the 1 ulp step and reversing the order, which disagrees with upstream.
    - Example: with 999 counts of value 1 and 1 count of value 2, upstream prints `99.9% <= 1 ns`, while ff00fe4 printed `99.9% <= 2 ns`.
  - **Which formulas diverge from upstream.** Sweeping total count `n` in Python (1 to 10^6 for the ff00fe4 form, 1 to 10^8 for the other two) across all 5 reported percentiles (75, 95, 98, 99, 99.9) on 2026-11-28 showed:
    - Current ff00fe4 form `ceil((p / 100) × n)`: 991 mismatches at 99.9% (`n = 1000, 2000, 3000, ...`).
    - Fixed order without 1 ulp step `ceil((p × n) / 100)`: 4198 mismatches at 99.9% (first at `n = 41000`: upstream rank 40959 vs 40960).
    - 1 ulp step with reversed order `ceil((nextAfter(p) / 100) × n)`: 0 mismatches, so tests cannot distinguish it from upstream; evaluation order is fixed by the formula above rather than tests.
    - All forms had 0 mismatches at 75, 95, 98, and 99.
    - Inputs that catch these bugs are R24 (`n = 1000`) and R25 (`n = 41000`) in §15.
- **Upstream-matching behavior (not fixed): when a single value's count nears 2^53, the verbose distribution table does not terminate.** Because upstream hangs at the same point, this is not a divergence (answer to PR #354 review thread PRRT_kwDOVqFd6869BW72; decision not to fix made by operations, 2026-11-28).
  - In HdrHistogram 2.2.2 `PercentileIterator`, the next percentile advances via `percentileLevelToIterateTo += 100.0 / percentileReportingTicks` (`PercentileIterator.java` lines 78 to 82). Just below 100, the increment falls below 1 ulp of `double`, so the percentile stops advancing.
  - Meanwhile, cumulative percentage `(100.0 * totalCountToCurrentIndex) / arrayTotalCount` (line 89) rounds to 100.0, keeping `>=` at line 90 true on the same index and emitting the same row forever.
  - A reviewer verified this with sigfig 4, `updateWithCount(1, 2^53)`, and `update(2)`: upstream JVM via `PekkoConsoleReporter` did not finish within 20 seconds, stuck at percentile 99.99999999999996, and fraktor (ff00fe4) repeated the same row. Non-verbose reporting finishes in both.
  - Forcing finite termination would introduce non-upstream behavior; if ever added, it must be opened as a separate issue and recorded in `docs/pekko-differences.md` before design.
- **`mean` and `stddev`.** `getMean` (lines 1385 to 1397) sums each bucket's midpoint (`medianEquivalentValue`) times its count, divided by total count. `getStdDeviation` (lines 1404 to 1418) is the square root of the sum of squared deviations from the mean times count, divided by total count. Both return 0 when total count is 0.
- **Distribution table.** Header format is `%12s %14s %10s %14s\n\n` (line 1777); data rows are `%12.{sigfig}f %2.12f %10d %14.2f\n`; the 100% row is `%12.{sigfig}f %2.12f %10d\n` (lines 1789 to 1790); footer lines are lines 1824 to 1832. `{sigfig}` is the number of significant value digits.
  - Footer line formats use `{sigfig}` decimal places for `Mean`, `StdDeviation`, and `Max`, just like data rows (never hardcoded to 4):
    - Lines 1824 to 1827: `#[Mean    = %12.{sigfig}f, StdDeviation   = %12.{sigfig}f]\n`
    - Lines 1828 to 1830: `#[Max     = %12.{sigfig}f, Total count    = %12d]\n`
    - Lines 1831 to 1832: `#[Buckets = %12d, SubBuckets     = %12d]\n`
  - When `{sigfig}` is 0, Java `%12.0f` prints no decimal point (HALF_UP integer rounding). For example, 384.1667 becomes `         384`.
  - With 5 significant digits and large values, output overflows width 12 (for example, `#[Max     = 1000003.00000`). Upstream overflows identically, so we keep it as-is.
  - Examples verified against upstream live in `.expected` under `=== HdrHistogram: 5 significant digits, verbose` and `=== HdrHistogram: 0 significant digits, verbose`.
  - Production code at ff00fe4 (`console_reporter.rs` lines 376 to 379 (ff00fe4)) hardcoded `format_fixed(.., 4, 12)` for `Mean`, `StdDeviation`, and `Max`, diverging from upstream whenever sigfig is not 4 (data rows already used `snapshot.sigfig()`). Each row outputs `valueIteratedTo / 1.0` (line 1797), `percentileLevelIteratedTo / 100` (line 1798), cumulative count (line 1799), and `1/(1 - percentile/100)` (line 1800).
- **Distribution step progression.** `PercentileIterator.java` advances `percentileLevelToIterateTo` by `100 / (5 × 2^(floor(log2(100 / (100 - currentPercentile))) + 1))` (lines 78 to 82). At each non-zero index, while `100 × cumulativeCount / totalCount >= nextPercentile` (`PercentileIterator.java` lines 86 to 91; zero-count indices are skipped), it emits a row with that index's upper equivalent value (`AbstractHistogramIterator.java` lines 133 to 135) and tests the next percentile on the same index (`AbstractHistogramIterator.java` lines 75 to 98). After counting all entries, it emits one final 100% row with the same value and stops (`PercentileIterator.java` lines 50 to 58).

Rust `hdrhistogram` 7.6.0's `iter_quantiles(5)` does not match upstream steps or values. Measured on 0 to 4 (5 values), the crate emits 14 rows vs upstream's 15: percentile 0.6 differs (upstream value 2, count 3; crate value 3, count 4), percentile 0.8 differs (upstream value 3, count 4; crate value 4, count 5), and upstream's 0.825 row is missing. Therefore, we do not use `iter_quantiles` or `value_at_percentile`; we construct the distribution, percentiles, mean, and stddev from `iter_recorded()` using the upstream rules above.

Each step of `iter_recorded()` visits one non-zero index. We use only two methods from `IterationValue` (`hdrhistogram` 7.6.0 `src/iterators/mod.rs`):

- **Value:** `value_iterated_to()` (line 114), which returns the bucket upper equivalent value (`highest_equivalent(value_for(index))`, lines 226 to 228), matching upstream `AbstractHistogramIterator`'s `valueIteratedTo`. Use this directly for the 9 percentile lines and distribution rows. For `mean` and `stddev`, take `median_equivalent(...)` from this value (matching upstream `getMean` lines 1385 to 1397 `medianEquivalentValue`).
- **Count:** `count_at_value()` (line 137), the count at that index. Distribution `TotalCount` and percentile checks accumulate this from the start. Do not use `count_since_last_iteration()` (line 142).

Upstream clones the histogram in `getData` before reading (`HdrHistogram.scala` line 58). Rust does the same: clone `hdrhistogram::Histogram` inside the `Mutex` and perform all reading and formatting on the clone. We add a private `with_snapshot` helper on `HdrHistogram` (passing the clone to a closure) and replace the existing `report_values` and `PERCENTILES` (`crates/actor-testkit/bundle/src/metrics_kit/hdr_histogram.rs` line 27, lines 165 to 173 (ed9fba5)). Public methods `min`, `max`, `unit`, and `count` stay unchanged.

#### Unstopped timers (decision on question 2)

Public APIs and console reporting share the same signed elapsed value and formulas as of #337. Until a timer stops, its elapsed value stays fixed at the value determined at construction.

- **Reading start time.** Upstream `startTime` is `System.nanoTime`, whose origin is fixed but arbitrary by Java's contract. Because Rust `Instant` does not expose a numeric timestamp, `KnownOpsInTimespanTimer` stores a private `i64` count of nanoseconds since `UNIX_EPOCH` from `SystemTime::now()` at construction, and unstopped `elapsedTime` is `0 - that_value`. Because `duration_since(UNIX_EPOCH)` returns `u128` for `as_nanos()`, convert to `i64` with `i64::try_from(..).unwrap_or(i64::MAX)` (do not use `as i64`, which truncates high bits into negative or small values). Clocks before `UNIX_EPOCH` (`duration_since` returning `Err`) use 0. `i64::MAX` nanoseconds corresponds to 2262-04-11, so saturation only occurs after that date. In 2026, the value is around 1.8×10^18, giving `time = -1.8xxe+18 ns`, `ops/s = -0.00`, and for 10 ops `avg = -1.8xxe+17 ns`. Exponent 18 holds between 10^18 (2001-09-09) and saturation (2262-04-11). Because digits depend on the machine clock upstream too, tests bound expected values from clock readings taken before and after construction (§15 R13).
- **Elapsed time after stop.** Convert the monotonic `Instant` difference to nanoseconds, saturate to `i64::MAX` first, and then compute average and throughput. Upstream `Long` subtraction wraps on overflow, so signs can differ above the limit.
- **When `avg` is `i64::MIN`** (for example, negative elapsed with 0 ops, or elapsed `-MAX` with 1 op, or `MAX` with -1 op due to `f64` rounding). Upstream aborts reporting with `IllegalArgumentException` (last row of the timer table above). Rust writes through the `ops/s` line and then returns `Err` (`io::ErrorKind::InvalidInput`) from `ConsoleReporter::report`. `as i64` saturates like Java `toLong`, and `NaN` becomes 0.
- **Sampling unit.** Each getter reads the elapsed value once per call, so multiple getter calls across a concurrent stop can observe different states. Within a single report, all lines for the same timer are computed from one `(count, elapsed)` pair, whereas Pekko calls each getter per line.

#### Non-unix file descriptors

Upstream open and max gauges invoke `UnixOperatingSystemMXBean` method handles adapted to `(Object)Object` (`FileDescriptorMetricSet.scala` lines 48 to 53 and 61 to 63). Because `com.sun.management.UnixOperatingSystemMXBean` exists as a class on Windows JVMs too, `findVirtual` succeeds, but the Windows OS bean does not implement it, so `invokeExact` throws `ClassCastException` on argument conversion. We verified this in the script by passing a bean that does not implement `UnixOperatingSystemMXBean` (`=== gauges: file descriptors on a non-unix bean` in `.expected`): the report prints the banner and the first entry's key line, and then the exception from `getValue` propagates out of `report`. The ratio gauge returns `NaN` (`FileDescriptorRatioGauge.java` lines 43 to 47), so reporting only ratio prints `value = NaN` (`=== gauges: the ratio alone on a non-unix bean`). Upstream `FileDescriptorMetricSetSpec.scala` lines 31 to 32 also calls `cancel` when the bean is not `UnixOperatingSystemMXBean`.

Rust matches this reporting behavior. When open or max reading is unavailable (non-unix), no value line is written and `ConsoleReporter::report` returns `Err` (`io::ErrorKind::Unsupported`), leaving the already-written banner and key line in the output. Ratio still reads as `NaN` on non-unix and writes `value = NaN` if reporting reaches the ratio entry (when reporting ratio alone). When all 3 gauges are registered, reporting stops at the first key (`...-max`), so the ratio line is not written (`.expected` lines 39 to 42, §15 R6).

The #338 gap was resolved in PR #528: public gauges return `Err(Unsupported)` for non-unix open/max failures, and manual `report_metrics()` returns that same error if reporting stops on it (§2 "Handling report failures").

#### Report architecture and test seams

Reporting is split into two stages: "read" and "write".

1. **Read.** `ConsoleReporter::report` converts each map entry into a private reading (shown below) containing only values needed for printing. All locks, OS calls, and clock reads happen here. Histograms hold a `with_snapshot` clone. If reading a file descriptor fails, the reading retains the banner name and original error.
2. **Write.** A private function taking only the slice of readings, `verbose`, and line separator groups entries by category, sorts by UTF-16 order, and writes banners and lines. Upon reaching a failed reading, after writing its key line it takes the original error once and returns it without writing the value line, subsequent lines, or flushing. If an earlier write fails, reporting stops with that write error.

```rust
// Private (pub(crate) or narrower). Names and locations follow syn-check rules.
enum MetricReading {
  AveragingGauge { value: f64 },                           // banner AveragingGauge
  FileDescriptor(FileDescriptorReading),
  KnownOpsInTimespanTimer { ops: i64, elapsed_nanos: i64 }, // unstopped: 0 - start reading
  HdrHistogram { snapshot: hdrhistogram::Histogram<u64>, unit: String },
}
enum FileDescriptorReading {
  Open(Option<u64>),   // banner FileDescriptorMetricSet$$anon$1; tests pass None for non-unix
  Max(Option<u64>),    // banner FileDescriptorMetricSet$$anon$2
  Ratio(f64),          // banner FileDescriptorRatioGauge
  Failed { banner_name: &'static str, error: std::sync::Mutex<Option<io::Error>> },
}
fn render(readings: &[(String, MetricReading)], verbose: bool, line_separator: &str,
  output: &mut dyn Write) -> io::Result<()>;
```

Accordingly, `FileDescriptorGauge` gains a private method returning its kind and reading (for example, `pub(crate) fn reading(&self) -> FileDescriptorReading`). Timer reporting uses signed nanoseconds sampled via public `elapsed()`. The public shapes of `FileDescriptorKind` (`file_descriptor_gauge.rs` lines 21 to 25 (ed9fba5)) and `Metric::FileDescriptorGauge` do not change.

There are two test seams:

- **Unit tests** (`#[cfg(test)] #[path = "console_reporter_test.rs"] mod tests;` in `console_reporter.rs`, following crate convention) construct readings directly and call `render`. This injects file descriptor values (42, 1024, 0.041015625, non-unix `None`), timer elapsed values (0, 1,234,567, negatives), and both `"\n"` and `"\r\n"` separators for exact string comparison.
- **Integration tests** (a new file under `crates/actor-testkit/bundle/tests/`) run public `ConsoleReporter::new(verbose)` and `report(&self, metrics: &BTreeMap<String, Metric>, output: &mut dyn Write) -> io::Result<()>` (`console_reporter.rs` lines 38 and 49 (ed9fba5)) into a `Vec<u8>`. Deterministic `AveragingGauge` and `HdrHistogram` outputs are compared for exact equality. OS- and clock-dependent entries compute expectations from the test's own readings: file descriptor max matches `getrlimit` soft exactly while open and ratio match format patterns (R6w); stopped timer `time` and `avg` match `PrettyDurationInput` strings built from public `elapsed()` and `avg_duration_nanos()` while `ops/s` checks format and tolerance (R14); unstopped timers check ranges from clocks read before and after construction (R13).

`with_output` already exists on `MetricsKit` (`metrics_kit_value.rs` line 168 (ed9fba5)) and is not added to `ConsoleReporter`.

#### Differences from upstream

Items that cannot be made identical in Rust or require public API decisions:

| Difference | Reason | Upstream lines |
|:---|:---|:---|
| `Double.toString` shortest digits | Rust implements the same rules, using Rust's shortest-digit algorithm. JDK 19+ uses the same shortest representation, while JDK 18 and earlier can emit extra digits. This varies by JDK version, so Rust fixes one representation. | `AveragingGauge.scala` `getValue`, `PekkoConsoleReporter.scala` line 86 |
| `Locale` | Upstream `"...".format` uses the JVM default locale, so comma-decimal locales print `,`. Rust always prints `.`. No difference occurs in CI locales. | `PekkoConsoleReporter.scala` lines 74 to 157 |
| Timer start clock, stop diff, sampling unit | Unstopped default clock is Unix epoch; post-stop diffs saturate before derived calculations. Pekko uses an arbitrary origin and wrapping `Long`. Concurrent-stop report reads also differ (§2 "Unstopped timers", #337). | `KnownOpsInTimespanTimer.scala:29-46`, `PekkoConsoleReporter.scala:132-135` |
| File descriptor max limit (JVM environment difference) | Pekko's behavior is returning soft, which Rust mirrors. Upstream JVM raises soft at startup via `-XX:+MaxFDLimit`, so values differ in the same environment (1048576 even when soft is 1024 or unlimited). That is JVM process behavior, and our library does not modify process rlimits (#340, 2026-11-28). Not changed. | `FileDescriptorMetricSet.scala` lines 51 to 53, 58 to 59 |
| `measure_file_descriptors` collision | Upstream `registerAll` registers one by one, leaving earlier keys on mid-way collision with `"A metric named <key> already exists"`. Earlier Rust pre-checked all keys for all-or-nothing (old I8, #351). #351 changed Rust to register `open`, `max`, `ratio` one by one and return `"A metric named <key> already exists"` while keeping earlier registrations (upstream iteration via `MetricsPrefix` uses non-deterministic `mutable.HashMap` order, so fraktor uses `FileDescriptorMetricSet` definition order). | `MetricsKitOps.scala:105-106`, `FileDescriptorMetricSet.scala:34-40`, `MetricRegistry.java` lines 164 to 169, 595 to 603 |
| `hdr_histogram` kind conflict with invalid arguments | Upstream evaluates and constructs the requested metric even on kind conflict, so invalid arguments fail with a construction error first. Earlier Rust returned `KindConflict` before validation (#352). [#452](issue-452-metric-kind-conflict.md) changed Rust to construct the requested metric first. | `MetricsKit.scala` lines 165 to 175, `MetricsKitOps.scala` lines 59 to 66, `HdrHistogram.scala` line 34 |
| `report_and_clear_metrics` registry after write/flush failure | Pekko's `PrintStream` swallows normal output errors and clears metrics once reporting returns. Rust aborts output on write failure and restores metrics after write or flush failure so they appear in the next report. PR #528 tests the current restoration behavior. Tracked in #530. | `MetricsKit.scala` lines 96 to 99, 108 to 111, `PekkoConsoleReporter.scala` lines 28, 58 to 59 |
| Retrieving same-name, same-kind gauge during report | Pekko returns the existing gauge. Rust drains the registry before reporting, so a new gauge is created. Adding 11 to the old gauge and 33 to a gauge retrieved during reporting yields 22 for both in Pekko vs 11 (old) and 33 (new) in Rust. Tracked in #531. | `MetricsKit.scala` lines 165 to 175, `MetricsKitOps.scala` line 38 |
| Final report on shutdown | Upstream `ScheduledReporter.stop()` calls `report()` one final time if already started (`scheduledFuture != null`), producing one extra report on stop when periodic reporting is enabled. Rust `shutdown_metrics()` and `Drop` do not. Out of scope for #299; tracked in #364 (will also add a report step to §6 shutdown transitions). | metrics-core 4.2.40 `ScheduledReporter.java` lines 218 to 252 (final report lines 223 to 230), `MetricsKit.scala` lines 161 to 163 |

PR #354 aligned reported integer formatting and banners with upstream and deducted the 1 directory-listing descriptor from open count. PR #528 also updated public gauges to return integer open/max values (#353) and propagated acquisition failures from public gauges and manual reports (#338).

#### Periodic reporter thread

Periodic reporting (when the Console reporter is enabled and `scheduled_report_interval` is greater than 0) runs on a standard-library thread. This is the reporter's own thread, not an actor dispatcher, and is unrelated to [Issue #234](https://github.com/fraktor-io/fraktor-rs/issues/234) (§8). With the default interval of 0, no thread starts. The thread and `MetricsKit` share state via `Arc`, holding the registry (`Mutex<BTreeMap<String, Metric>>`), stop flag, and output sink. Waiting uses `Condvar::wait_timeout_while` paired with the stop flag (predicate: flag not set) instead of `thread::sleep`, so `shutdown_metrics()` wakes the thread immediately even mid-interval. The thread locks the stop mutex only to check the flag and releases it before reporting, so callers can set the flag during an active report. `shutdown_metrics()` is idempotent (subsequent calls do nothing), and `Drop` runs the same stop sequence (lock stop mutex, set flag, unlock and notify Condvar, inspect handle state, join or wait for join) so no thread leaks even if `shutdown_metrics()` was never called. Because this lifecycle is a concurrent state machine, we check it in Quint (§6). To let tests swap output, `with_output` accepts `Box<dyn Write + Send>`, while `new` writes to stdout.

#### Shutdown boundary

The shutdown guarantee takes effect when `shutdown_metrics()` (or `Drop`) returns, not when the stop flag is set. Because the thread reads the stop flag before reporting, a report that began just before the stop request may finish before shutdown returns. No new report starts after shutdown returns. When multiple threads call `shutdown_metrics()` concurrently, every caller waits until the reporter thread has exited before returning (non-joiners wait for the join to finish).

#### Output lock contract

Reporting acquires two locks in this order:

1. **The output `Mutex`.** `MetricsKit`'s `output: Mutex<Box<dyn Write + Send>>` (`metrics_kit_value.rs` line 43 (ed9fba5)) is locked by `report_snapshot` (lines 64 to 70, acquired at line 68) for the duration of a report. Reporter thread reports, `report_metrics()`, and `report_and_clear_metrics()` all go through this lock. Callers have no external access to it.
2. **The writer's lock.** Any lock acquired inside `Write` methods while holding the output `Mutex`, covering every `write` and the final `flush` (`console_reporter.rs` line 156 (ff00fe4)). Some writers lock only in `flush` rather than `write` (a reviewer verified with a writer locking a shared `Mutex` only in `flush`: calling `report_metrics()` while holding that `Mutex` hung even without a reporter thread).
   - `MetricsKit::new` writes to stdout. `Stdout::write` and `flush` acquire the reentrant `StdoutLock`, which any thread can also hold via `std::io::stdout().lock()`.
   - Writers passed to `with_output` may lock a mutex callers also hold. Existing test helper `CapturedOutput` uses `Arc<Mutex<Vec<u8>>>`, which is non-reentrant.
   - Some writers take no lock (such as an always-failing writer).

If a thread calls any of the following while holding the writer's lock, it **can** deadlock depending on the reporter thread's position and whether the writer's lock is reentrant:

- **Calling `shutdown_metrics()` or dropping the kit.**
  - Deadlocks if the reporter thread is mid-report (after reading the flag and holding or about to acquire the output `Mutex` to wait on the writer's lock): the reporter waits for the writer's lock while shutdown waits for the reporter thread.
  - Returns if the reporter thread is waiting (it sees the flag and exits without reporting) or if no reporter thread exists (no Console reporter or interval is 0).
- **Calling `report_metrics()` or `report_and_clear_metrics()`.** This occurs independently of shutdown.
  - Deadlocks if the reporter thread currently holds the output `Mutex` and waits on the writer's lock (inverted lock order).
  - Always deadlocks for a non-reentrant writer lock when Console is enabled, with or without a reporter thread (self-deadlock).
  - Returns for reentrant `StdoutLock` if the reporter thread is not waiting on the writer's lock.

A reviewer confirmed this empirically (2026-11-28): while holding `StdoutLock`, `report_metrics()`, `shutdown_metrics()`, and drop all returned on a Console kit with interval 0, and `shutdown_metrics()` also returned when a 3600-second reporter thread was waiting.

If a different thread holds the writer's lock, it only delays reporting until that thread releases the lock, provided that thread can release the lock without waiting for shutdown or report completion. If that thread waits on the thread running shutdown or reporting (via `join`, channel, `Condvar`, etc.), a wait cycle forms; because that wait is external to the kit, the kit cannot prevent it and callers must avoid it.

Re-entering the same kit from inside a writer callback can also deadlock because `write` and `flush` run while holding the output `Mutex`:

- **Calling shutdown or drop.** Shutdown waits for the reporter thread; if the reporter thread is waiting on the output `Mutex`, a wait cycle forms.
  - Confirmed by a reviewer: on a 1 ms interval kit, calling `report_metrics()` from a thread named `manual`, sleeping 30 ms in its first `write`, and then calling `shutdown_metrics()` on the same kit did not return after 3 seconds.
  - Calling shutdown from the reporter thread's own write causes the thread to join itself.
- **Calling `report_metrics()` or `report_and_clear_metrics()`.** Because the output `Mutex` is non-reentrant, the thread waits on itself (verified by code inspection, not run).
- **Registering metrics is allowed.** Registration (§15 R12) locks only the registry `Mutex`, not the output `Mutex`.

Therefore the contract consists of two rules:

1. **A thread holding the writer's lock must release it before calling `shutdown_metrics()`, dropping the kit, `report_metrics()`, or `report_and_clear_metrics()`.** The writer's lock is `StdoutLock` for `new` and any lock acquired in `write` or `flush` for `with_output`. Another thread holding it is not forbidden (external waits are excluded as above).
2. **Do not call `shutdown_metrics()`, drop the kit, `report_metrics()`, or `report_and_clear_metrics()` on the same kit from inside the writer's `write` or `flush`.** Registering metrics on the same kit is allowed.

Production rustdoc at ed9fba5 (`metrics_kit_value.rs` lines 149 to 154 (ed9fba5)) stated "no `StdoutLock` may be held while `shutdown_metrics` runs or the kit is dropped", which diverged in 3 ways: forbidding all threads was too broad, `report_metrics()` and `report_and_clear_metrics()` were missing, and `with_output` writer locks were missing.

Production rustdoc at ff00fe4 (`metrics_kit_value.rs` lines 149 to 160 and 173 to 175 (ff00fe4)) fixed those 3 points, but 4 discrepancies remained:

- It described the writer's lock only as locked in `write`, omitting `flush`.
- It wrote "so a thread that holds the writer's lock across one of those calls deadlocks" as an unconditional guarantee.
- "Another thread holding the writer's lock does not deadlock; that only delays ..." lacked the caveat about waiting on shutdown or reporting.
- The second contract rule (no shutdown, drop, or report from inside writer callbacks) was missing.

Updating production rustdoc is handed off to the production assignee (end of §15).

The first rule and the absence of wait cycles under it are checked in `console_reporter.qnt` (§6):

- The output `Mutex` is `outputMutex`, the writer's lock is `writerLock`, and the writer kind is `writer` (`NoSharedLock`, `ReentrantLock`, `PlainLock`).
- The contract is expressed by guards on `beginShutdown`, `beginDrop`, and `beginReport`, and by invariant `noStopOrReportHoldsTheWriter`.
- Deadlock is defined independently of the guards as wait-cycle predicate `deadlocked` and invariant `noDeadlock`.
- `write` and `flush` are collapsed into one write step passing through `writerLock` (§6 (d)).

The second rule (re-entry from writer callbacks) and waits external to the kit are outside the model (§6 (d)).

#### Handling report failures

`ConsoleReporter::report` returns the `io::Error` that stopped reporting among file descriptor acquisition, write, flush, or formatting (when timer `avg` is `i64::MIN`). Manual `report_metrics()` returns the original `Err` when reporting stopped on file descriptor acquisition failure; it returns `Ok(())` if reporting stopped on write, flush, or formatting, or if no reporter is enabled. Manual reporting keeps all registered metrics. Periodic reporting continues to the next interval after a failed report.

`report_and_clear_metrics()` drains the registry and writes the report. If flushing succeeds, it releases the output lock, locks the registry `Mutex`, and clears all metrics currently in the registry (including any registered before that lock was acquired). When no reporter is enabled, it skips output and clears in the same way.

If reporting fails on acquisition, write, flush, or formatting, any drained metrics whose keys were not re-registered are restored to the registry, preserving new registrations made during reporting. On a mid-output failure, already-written lines may repeat on the next report. Clearing and restoration are verified by tests (§6, §15).

### `no_std` decision

`fraktor-testkit` is not a `no_std` crate (it has no `#![no_std]` and uses threads, time, and stdio strictly for test support). Upstream metrics are likewise internal utilities depending on std and OS features (file descriptors, wall/monotonic time via `System.nanoTime`, stdout reporting) and do not belong to actor kernel. The new module therefore uses `std` inside `fraktor-testkit`, leaving `fraktor-actor` kernel (`core` and `alloc` only) `no_std` unaffected. Time uses `std::time::Instant` directly rather than a port, matching existing testkit utilities such as `TestLatch` rather than kernel Clock/Scheduler ports.

## 3. Invariants to preserve

- **I1 (key sanitization consistency).** `MetricKey` paths are built strictly from parts passed through upstream `sanitizeMetricKeyPart` in both `from_string` and `child`. Sanitization order matches upstream: replace `"..."` with `"…"` (U+2026), then `"."` with `"-"`, `]`, `[`, `(`, `)`, `<`, `>` with `"|"`, space with `"-"`, and `"/"` with `"-"`. Space means only ASCII space (U+0020) as in upstream `.replaceAll(" ", "-")`; tabs, newlines, and full-width spaces (U+3000) are not replaced (do not use `char::is_whitespace()`).
- **I2 (registry uniqueness).** At most one metric is registered per key. For `average_gauge`, `timed_with_known_ops`, and `hdr_histogram` (using upstream `getOrRegister`, `MetricsKit.scala` lines 165 to 175), requesting the same key and kind returns the existing handle with shared state. Requesting a different kind for an existing key constructs the requested metric once: if construction fails, return that error; if it succeeds, return `MetricsError::KindConflict`. In both cases the registered handle and state stay intact ([the #452 design](issue-452-metric-kind-conflict.md)). `measure_file_descriptors` (using upstream `registerAll`) never reuses keys and returns `MetricsError::InvalidArgument` if any of its 3 keys already exists regardless of kind (§2 decision 4, I8).
- **I3 (average definition).** `AveragingGauge::value` equals the sum of all added values divided by count. Bulk addition (`add_slice`) matches element-by-element addition. Count 0 returns `NaN` as upstream (`0.0 / 0.0`, matching upstream `LongAdder` sum and count).
- **I4 (histogram count and recordable range).** `count` always equals the number of successful `update` calls; failed out-of-range `update` calls do not change `count`. Minimum recordable value is `0`. Maximum recordable value is the logarithmic bucket upper bound (highest equivalent value of the bucket containing `highest_trackable_value`), not `highest_trackable_value` itself. Both Java HdrHistogram and Rust `hdrhistogram` behave this way: for max `100_000_000` and 4 significant digits, the recordable upper bound is `134_217_727` (`2^27 - 1`), so `100_000_001` succeeds and `134_217_728` errors. We do not artificially reject values above `highest_trackable_value` (upstream compliance).
- **I5 (one-shot timer).** Clones share stopped state; the first `stop()` fixes the stop time and returns `true`, and all subsequent calls return `false`. `count` always equals `expected_ops`. All 3 getters return numeric values both before and after stop. Both an unstopped timer constructed at/before Unix epoch and a stopped timer with zero diff yield elapsed 0, so stopped state cannot be inferred from sign or zero alone.
- **I6 (complete clearing).** After `clear_metrics`, the registry is empty and new metrics can be created under the same keys (required by upstream `after { clearMetrics() }` to isolate test cases).
- **I8 (sequential file descriptor registration).** `measure_file_descriptors` registers `open`, `max`, and `ratio` one by one (#351 changed this from old all-or-nothing to match upstream). On collision with an existing key, it returns `MetricsError::InvalidArgument` (`"A metric named <key> already exists"`) and stops, leaving gauges registered prior to the collision in the registry. Existing keys are never reused even if the kind matches (§2 decision 4).
- **I7 (non-destructive reporting).** `report_metrics` does not modify the registry; only `report_and_clear_metrics` clears it. Upstream `reportMetricsEnabled` is an always-`true` hook, so Rust omits it from settings and represents it by whether the caller invokes the method.

## 4. Potentially breaking inputs

- **Empty key strings.** `MetricKey::from_string("")` produces an empty path (upstream does not throw). Joining an empty part via `child("")` appends `"."`. We mirror upstream without error and include this in PBT.
- **Dots and wildcard-like sequences.** `".."` becomes `"--"`, and `"...."` becomes `"…-"` (because `"..."` is replaced first). Keys themselves carry no wildcard semantics. Upstream uses regexes only for filtered reporting (such as `.*\.mem\..*`), which is outside this design's scope (full clear and full report), so no input interprets repeated wildcards. Recorded as an investigated finding.
- **Very long keys.** No length cap is enforced (upstream has none). Memory allocation scales linearly with key length and is not used for indexing.
- **Histogram boundary values.** The recordable limit is the bucket upper bound (I4). For max `100_000_000` and 4 significant digits, `134_217_727` succeeds, `134_217_728` fails as out-of-range, and `100_000_001` succeeds. Negative values fail as out-of-range (matching upstream wrapping of Java HdrHistogram's `ArrayIndexOutOfBoundsException` into the same message). Significant digits outside 0..=5 or max less than twice the lowest discernible value return a typed construction error (matching Java constructor checks).
- **Extreme histogram max values.** Because buckets are logarithmic, constructing with `i64::MAX`-scale max values allocates only a few MB on 64-bit platforms and succeeds. Only typed crate construction failures (such as invalid significant digits) map to construction errors; OOM aborts are not modeled as errors.
- **`update_with_count` counts.** Negative counts return a typed error without changing count. Zero count succeeds as a no-op. Positive counts check both value range and count-addition overflow before recording, returning an error with zero entries recorded on failure.
- **Timer boundary values.** Both before and after stop, average divides elapsed nanoseconds by count in floating point, truncating toward zero and saturating to `i64`. With 0 ops, negative elapsed yields `MIN`, positive yields `MAX`, and 0 yields `0`. Throughput divides count by elapsed seconds, yielding positive/negative infinity or `NaN` when elapsed is 0 depending on count.
- **Averaging gauge overflow.** Sum uses `AtomicI64::fetch_add` with wrapping semantics matching upstream `LongAdder`, never panicking even in debug builds. Internal summation in `add_slice` uses `fold(0i64, i64::wrapping_add)` rather than `sum()` so slices containing `i64::MAX` do not panic.
- **Inputs unrepresentable in typed settings.** Invalid HOCON text (such as a string in a numeric field) cannot be constructed with typed settings, following #154 decision D1.

## 5. Whether to add PBT

**Yes.** Target file is `crates/actor-testkit/bundle/tests/metrics_kit_property_test.rs`, excluded from ledger counts as non-upstream tests. Because the workspace has no `proptest` dependency, we write deterministic hand-rolled property tests driven by a fixed-seed SplitMix64 generator that prints its seed on failure, following [issue-177-frequency-sketch.md](issue-177-frequency-sketch.md).

- **P1 (key sanitization).** For any string, a single-part key from `from_string` contains no `"."`, ASCII space (U+0020), `"/"`, `[`, `]`, `(`, `)`, `<`, or `>`. Because `child` inserts `"."` as a separator, this property applies to single parts, and joined paths assert that each part is sanitized. Sanitization is idempotent.
- **P2 (average).** For any slice of values, bulk addition matches element-wise addition and matches a reference implementation (wrapping `i64` sum divided by length). Empty slices yield `NaN`.
- **P3 (histogram).** Recording values at or below the bucket upper bound yields `count` equal to the number of recordings, with `min` and `max` in the equivalence classes of the recorded minimum and maximum. Mixing in values above the bucket upper bound reduces `count` by the number of failed calls. Values between `highest_trackable_value` and the bucket upper bound succeed.
- **P4 (registry).** For `average_gauge`, `timed_with_known_ops`, and `hdr_histogram`, re-requesting the same key and kind shares state (updates on one handle are visible on the other). `measure_file_descriptors` is excluded (I2). After clearing, re-requesting produces fresh state. Requesting a different kind always errors without corrupting existing registrations.
- **P5 (timer).** Calling `stop` any number of times returns `true` at most once, and `count` always equals the input op count.
- **P6 (file descriptor keys).** Calling `measure_file_descriptors` on an empty registry (or unused key prefix) registers exactly the 3 derived keys. Applies on all platforms (non-unix still registers them).

## 6. Whether to write Quint

**Yes, for the periodic reporter thread lifecycle.** Target file is `crates/actor-testkit/bundle/specs/interface/console_reporter_contract.qnt`. Rather than a single state enum, the model tracks 3 state variables, a report phase (`Print`), a stop flag, a stop lock, the output `Mutex`, and the writer's lock (the output lock was added on 2026-11-28 and split into two locks in the 3rd revision on the same day; see "Revising `console_reporter.qnt`" below).

- Thread state `Thread`: `NotStarted`, `Waiting`, `Reporting`, `Finished`. The thread starts only when both `console` (Console reporter enabled) and `positiveInterval` hold; these two flags are tracked separately.
- Handle state `Handle`: `Running`, `Joining`, `Joined`. Maps to implementation `ReporterThreadState` (`Running`, `Joining`, `Finished`), naming `Finished` as `Joined` in the model.
- Shutdown caller state `Call`: `Idle`, `Flagging`, `Flagged`, `Joiner`, `WaitingForTheJoin`, `Returned`. Both `shutdown_metrics()` and `Drop` follow this transition.
- Report phase `Print`: `NoPrint`, `WantsTheOutput` (waiting for output `Mutex`), `HasTheOutput` (holding `Mutex` and writing). Tracked for both the reporter thread and callers invoking `report_metrics()` or `report_and_clear_metrics()`.

The stop lock is held only while reading or writing `stopFlag`. Because the reporter thread releases the stop lock before reporting, shutdown callers can set the flag and proceed to join mid-report. Shutdown always locks, sets the flag, unlocks and notifies, and inspects the handle state. The first caller observing `Running` becomes `Joiner`; callers observing `Joining` enter `WaitingForTheJoin`; callers observing `Joined` go directly to `Returned`. The shutdown guarantee boundary is when a call returns (not when the flag is set), expressed by invariant `noReportOnceACallReturned` (once a call has returned, no report is running or starts). Other invariants are `threadOnlyWithConsoleAndInterval`, `flagOnlyAfterAStopBegins`, `leavesOnlyOnTheFlag`, `stopLockOnlyAroundTheFlag`, `oneJoinerAtATime`, `joinedAtMostOnce`, `nothingRunsAfterTheDrop`, `noStopOrReportHoldsTheWriter`, `theOutputIsHeldOnlyToPrint`, and `noDeadlock`. The model also covers `shutdown_metrics()` idempotency, stop on drop, and immediate wake from long waits. There is no "stop requested" thread state as mentioned in earlier drafts; stop requests are represented by `stopFlag` and `Call` transitions. Because this lifecycle involves concurrent waits, locks, and shutdown synchronization isomorphic to existing `watch_handle.qnt` in `fraktor-testkit`, it warrants Quint verification.

Exclusions from Quint: the timer's two-state "running -> stopped" transition is directly verified by I5 and P5, and registry insert/get/clear has map semantics where modeling interleavings adds no verification value.

Report formatting (§2) is also excluded from Quint. As described in §2 "Report architecture and test seams", reporting splits into "read" and "write". Output for successful readings is deterministic from the reading list, `verbose`, and line separator. The "write" stage (private `render`) extracts a failed reading's error once. The "read" stage clones histograms under a `Mutex` and reads OS file descriptors and clocks, which can vary per call. Failure output position, error propagation, ordering, and formatting are verified by §15 tests (unit tests calling `render` directly and integration tests calling public `ConsoleReporter::report` and `MetricsKit`).

`report_and_clear_metrics()` is verified by tests: it drains targets, writes output, clears all metrics under the registry lock on success, and restores drained metrics via `or_insert` on failure while preserving concurrent re-registrations (§2 "Handling report failures"). R12 registers on the same `MetricsKit` during the first `write` and checks the registry right after return. Another test registers a different key during the first `flush` and checks both the registry right after return and the next report's output.

#### Revising `console_reporter.qnt` (rebuilt in the 3rd revision, 2026-11-28)

Reviewed under the quint-modeling checklist with Quint 0.32.0 (version pinned in `package-lock.json`). Reproduction lives in `docs/design/issue-299/check-console-reporter-qnt.sh`, requiring bash, npm (after `npm ci`), python3 (to generate mutated specs), and jq (to count actions in (b)). The script checks for python3 and jq up front and exits naming the missing tool (verified by removing jq from `PATH`, stopping with `jq is required but not found on PATH`). Run from repo root, it executes check (0), 13 mutations in (a), 2 mutations in (a'), and action counting in (b), printing `all checks passed` and exiting 0 (about 2 minutes 20 seconds on this host). Mutated specs are written to a temporary directory, never under `crates/*/specs` (which `scripts/quint-check-specs.sh` scans).

**What was wrong in the prior version (2nd revision, 16d1afc).**

1. **Collapsed 2 production locks into 1.** `outputLock` merged the output `Mutex` (`metrics_kit_value.rs` line 43 (ed9fba5)) and caller `StdoutLock`, falsely blocking lock-free `with_output` writers when callers held `StdoutLock` and omitting the lock order inside `report_metrics()` (output `Mutex`, then writer lock).
2. **Guards disagreed with production doc contract.** `beginShutdown` checked only `HeldBy(c)` and `beginDrop` only `HeldBy(Drop)`, while production docs (lines 149 to 154) forbade `StdoutLock` on any thread. The right contract was settled in §2 "Output lock contract".
3. **Did not test for deadlock.** `noStopHoldsTheOutput` merely restated the guard, with no deadlock definition, and `releaseTheOutput` checked only `outputLock == HeldBy(c)`, letting blocked joining threads release the lock.

The reviewer's counterexample (`initWith(true, true)` -> `construct` -> `wakeToReport` -> `holdTheOutput("A")` -> `beginDrop` -> `setTheFlag("D")` -> `lookAtTheThread("D")`) did not violate the old invariant. Re-analyzed in the rebuilt model: if lock holder A is a different thread from dropper D, A is not blocked and can release, so drop is only delayed (run `aHolderOtherThanTheDropperOnlyDelaysTheDropTest`). If the dropper itself holds the lock, it deadlocks (run `theDropperHoldingTheWriterDeadlocksTest` with contract disabled). The old model could not distinguish these two cases.

**Fixes made.**

- Split locks into `outputMutex` and `writerLock`, parameterized by `writer` (`NoSharedLock`, `ReentrantLock` for `StdoutLock` in `new`, `PlainLock` for non-reentrant shared-buffer `Mutex`).
- Added `printing` (`NoPrint`, `WantsTheOutput`, `HasTheOutput`) for both reporter thread and callers, plus `beginReport` (`report_metrics()` and `report_and_clear_metrics()`). Reporting proceeds through `takeTheOutput` (acquire output `Mutex`) and `finishPrinting` (write through writer lock, release `Mutex`), replacing `startPrinting` and `finishReport`.
- Guarded `beginShutdown`, `beginDrop`, and `beginReport` with `contract implies writerLock != HeldBy(c)`. `contract` defaults to `true` in `init` and is `false` only in runs demonstrating deadlock without the contract.
- Restricted `holdTheWriter` and `releaseTheWriter` to unblocked threads (`isFree`: neither in shutdown nor reporting).
- Defined deadlock independently of guards as a cycle `deadlocked` in wait relation `waitsFor`: a report waiting on `outputMutex` waits for its owner; a report holding `outputMutex` that cannot write waits for `writerLock`'s owner (including itself for non-reentrant locks); a joiner waits for an unfinished reporter thread; a waiter for join waits for the joiner. With 4 threads, traversing 4 hops finds every cycle.
- Expanded to 11 invariants: replaced `noStopHoldsTheOutput` with `noStopOrReportHoldsTheWriter` and `theThreadHoldsTheOutputOnlyToPrint` with `theOutputIsHeldOnlyToPrint`, and added `noDeadlock` (`not(deadlocked)`).
- 36 runs (all ending in `Test`; §17 replaced 1 and added 3 to the earlier 33; see (a') below), including runs verifying non-empty `waitsFor` states and 4 runs demonstrating cycles when `contract` is disabled (dropper holds lock, shutdown caller holds lock, caller holding `StdoutLock` reports while reporter holds `outputMutex`, caller holding non-reentrant lock reports), proving via `quint test` that `deadlocked` is non-vacuous.
- Passed `quint typecheck`, `quint test` (36 passing; 33 before §17), `quint run --invariant=invariant --max-steps=20 --max-samples=10000` (0 violations), and `scripts/quint-check-specs.sh`.

**(a) Intentional mutations.** We created 13 single-edit mutations and checked each target invariant via `quint run --invariant=<name> --max-steps=20 --max-samples=10000 --seed=0x2a`. The script verifies each edit hits exactly 1 site, typechecks, passes unmutated with the same seed, and prints `[violation]` when mutated. All 13 violated.

| Invariant | Mutation | Result |
|:---|:---|:---|
| `threadOnlyWithConsoleAndInterval` | Change `if (console and positiveInterval)` to `if (console)` in `construct` | Violated |
| `flagOnlyAfterAStopBegins` | Change `Joined => Returned` to `Joined => Idle` in `lookAtTheThread` | Violated |
| `leavesOnlyOnTheFlag` | Remove guard `stopFlag` from `wakeToStop` | Violated |
| `stopLockOnlyAroundTheFlag` | Do not release stop lock in `setTheFlag` (`stopLock' = stopLock`) | Violated |
| `noReportOnceACallReturned` | Remove guard `thread == Finished` from `joinReturn` | Violated |
| `oneJoinerAtATime` | Leave handle `Running` in `lookAtTheThread` | Violated |
| `joinedAtMostOnce` | Reset handle to `Running` instead of `Joined` in `joinReturn` | Violated |
| `nothingRunsAfterTheDrop` | Remove "no active stop/report call" guard from `beginDrop` | Violated |
| `noDeadlock` | Remove contract guard from `beginShutdown` | Violated |
| `noDeadlock` | Remove contract guard from `beginDrop` | Violated |
| `noDeadlock` | Remove contract guard from `beginReport` | Violated |
| `noStopOrReportHoldsTheWriter` | Remove guard `isFree(c)` from `holdTheWriter` | Violated |
| `theOutputIsHeldOnlyToPrint` | Do not release output `Mutex` in `finishPrinting` | Violated |

The 3 contract-guard removals all violate `noDeadlock`, confirming that the contract is enforced by an independent invariant rather than a restatement of the guard.

**(a') Intentional mutations for guards invisible to state invariants.** Reporter wake actions (`wakeToStop` and `wakeToReport`) guard on `stopLock == Free`. Removing either guard violates no state invariant (`quint run --invariant=invariant` passes) because every state reachable in the mutated spec is also reachable in the unmutated spec by swapping two steps:

- `wakeToStop`: "B locks stopLock -> thread exits" reaches the same state as "thread exits -> B locks stopLock".
- `wakeToReport`: "A locks stopLock -> thread starts reporting" reaches the same state as "thread starts reporting -> A locks stopLock".

Because state invariants cannot catch these, named runs catch them. Part (a') of the script verifies 1-site edit, typecheck, pass unmutated (`quint test --match`), and failure when mutated. Both mutations failed.

| Guard | Mutation | Catching run | Result |
|:---|:---|:---|:---|
| `stopLock == Free` in `wakeToStop` | Remove | `theThreadCannotWakeToStopWhileTheStopLockIsHeldTest` | Failed |
| `stopLock == Free` in `wakeToReport` | Remove | `theThreadCannotWakeToReportWhileTheStopLockIsHeldTest` | Failed |

The earlier `theThreadCannotWakeWhileTheStopLockIsHeldTest` attempted `wakeToStop` before `stopFlag` was set, so it failed on `stopFlag` first and still passed when the stop-lock guard was removed (PR #354 thread PRRT_kwDOVqFd6869BW7x).

The new run has A set the flag and release the stop lock, then B acquire the stop lock before testing `wakeToStop`, isolating the stop-lock guard. Its positive counterpart `theThreadWakesToStopOnceTheStopLockIsFreeTest` checks that the same step succeeds once B releases the lock. `wakeToReport` has matching negative and positive runs (`theThreadWakesToReportOnceTheStopLockIsFreeTest`).

**(b) Action coverage.** Across 1,000 traces of `quint run --mbt --max-steps=20 --max-samples=1000 --n-traces=1000 --seed=0x1`, counting `mbt::actionTaken` showed all 14 actions fired at least once (trace counts in parentheses): `construct` (1000), `wakeToReport` (125), `takeTheOutput` (328), `finishPrinting` (326), `wakeToStop` (239), `beginShutdown` (541), `beginReport` (280), `beginDrop` (850), `setTheFlag` (999), `lookAtTheThread` (995), `joinReturn` (226), `waitReturn` (18), `holdTheWriter` (682), `releaseTheWriter` (682). Recounting after §17 produced identical counts (only runs changed, not actions).

**(c) Correspondence between model and production code.** Lines refer to `crates/actor-testkit/bundle/src/metrics_kit/metrics_kit_value.rs` (ed9fba5).

| Model | Production |
|:---|:---|
| `console`, `positiveInterval` | `has_console` and `scheduled_report_interval > Duration::ZERO` in `with_output` (lines 169, 180) |
| `writer` | `std::io::stdout()` in `new` (lines 163 to 165) is `ReentrantLock`; `with_output` (line 168) depends on the passed writer: shared-buffer `Mutex` (`CapturedOutput`, `metrics_kit_edge_case_test.rs` lines 41 to 64 (ed9fba5)) is `PlainLock`, lock-free (`FailingOutput`, `metrics_kit_review_followup_test.rs` lines 53 to 63 (ed9fba5)) is `NoSharedLock` |
| `contract` | Contract in §2 "Output lock contract"; not checked by production code; production rustdoc (lines 149 to 154) differs and is queued for update |
| `thread` | Reporter thread closure (lines 182 to 193): `Waiting` in `wait_timeout_while`, `Reporting` in `report_once` (line 192), `Finished` after `break` (line 189) |
| `handle` | `ReporterThreadState` (lines 31 to 38); model `Joined` is production `Finished` |
| `stopFlag`, `stopLock` | `stop_requested: Mutex<bool>` (line 46) and its lock |
| `outputMutex` | Lock on `output: Mutex<Box<dyn Write + Send>>` (line 43), acquired at `report_snapshot` line 68 and released when `report` at line 69 returns |
| `writerLock` | Lock taken by writer in `write` and `flush` (`StdoutLock` for `Stdout`, `bytes` `Mutex` for `CapturedOutput`), which callers can also hold |
| `printing` | Position in `report_snapshot` (lines 64 to 70): `WantsTheOutput` waiting on `lock()` at line 68, `HasTheOutput` inside `report` at line 69 |
| `calls` | Position in `stop_reporter_thread` (lines 93 to 118): `Flagging` lines 95 to 96, `Flagged` after line 98, `Joiner` lines 107 to 110, `WaitingForTheJoin` line 104, `Returned` lines 102, 114 |
| `construct` | `with_output` (lines 168 to 197) |
| `wakeToReport`, `wakeToStop` | Lines 183 to 191 (read flag and either report or break) |
| `beginReport` | Entry into `report_snapshot` from `report_metrics` (lines 305 to 307) and `report_and_clear_metrics` (lines 315 to 320); with no Console reporter, lines 65 to 67 return without locking, so the model enables it only when `console` is true |
| `takeTheOutput`, `finishPrinting` | Acquiring output `Mutex` at line 68, and returning from `report` at line 69 (every `write` and final `flush` passes through writer lock) to release `Mutex` |
| `holdTheWriter`, `releaseTheWriter` | Caller acquiring and releasing `std::io::stdout().lock()` or shared-buffer `Mutex` (outside production code) |
| `beginShutdown`, `beginDrop` | Entry into `stop_reporter_thread` from `shutdown_metrics` (lines 334 to 336) and `Drop::drop` (lines 339 to 343) |
| `setTheFlag`, `lookAtTheThread`, `joinReturn`, `waitReturn` | Lines 95 to 98, 99 to 108, 110 to 114, and returning from wait at line 104 |
| Contract guards on `beginShutdown`, `beginDrop`, `beginReport` | Contract of this design; not enforced in production code |
| `waitsFor`, `deadlocked` | Not in production code; defines lock/thread wait edges from the mapping above |

**(d) Verification scope and blind spots.** The model has 4 threads: two callers invoking `shutdown_metrics` and `report_metrics` (A, B), one dropper (D), and the reporter thread (T). Bounds are up to 3 thread reports, 4 total `shutdown_metrics` calls, 2 total caller reports, 2 writer-lock acquisitions, 20 steps per trace, and 10,000 random traces (matching `scripts/quint-check-specs.sh`). Because this is random simulation rather than exhaustive search, zero violations means no counterexample was found within sampled traces.

`noDeadlock` inspects wait cycles among these 4 threads. The stop lock and `reporter_thread` state lock (lines 99 to 108) are omitted from wait edges because their holders never block before releasing them (only `Flagging` holds the stop lock and `setTheFlag` is always enabled; `reporter_thread` is released at line 109 before joining).

What the model cannot see:

- Report contents and registry state (covered by §2 `render` and §15 tests), and `report_and_clear_metrics` drain/restore (covered by tests).
- Panics inside the reporter thread and lock poisoning (production calls `expect`).
- `Condvar` spurious wakeups (absorbed by `wait_timeout_while` predicate, collapsed into one wake action), interval duration (no time in model), and `thread::spawn` failure.
- All writes in one report are collapsed into a single `writerLock` pass. Production acquires and releases on each `write` and final `flush`, allowing other threads between calls, which adds only delay rather than new wait cycles. Writers locking only in `flush` also map to one `writerLock` pass.
- Writer callbacks (`write`, `flush`) calling back into the same kit (rule 2 of §2 "Output lock contract", outside the model):
  - Registration (R12) does not touch output `Mutex` and is safe.
  - Calling shutdown from a caller report's `write` holds output `Mutex` while waiting for the reporter thread; if the reporter waits on output `Mutex`, a cycle forms (measured by reviewer).
  - Calling shutdown from the reporter thread's `write` causes self-join.
  - Calling report from `write` blocks the same thread on non-reentrant output `Mutex`.
  - Modeling this would require shutdown/report actions from `HasTheOutput` and corresponding wait edges; deferred in favor of the contract and production docs.
- External waits outside the kit, such as another thread holding the writer lock while waiting on a thread performing shutdown (excluded from contract in §2 "Output lock contract" as caller responsibility).
- Final report on shutdown (§2 "Differences from upstream", #364). Current shutdown transitions have no report step; when #364 adds it, shutdown must include a report step through `outputMutex` and `writerLock`, and `noReportOnceACallReturned` and wait cycles must be revisited.
- Liveness. "Eventually returns" cannot be expressed as a safety invariant. An unblocked thread that never releases the writer lock causes unbounded delay, distinct from a wait-cycle deadlock and outside the model.

**Re-checking design and tests against the model.** After revising `.qnt`, we re-read §2 ("Shutdown boundary", "Output lock contract") and §15. Rule 1 of §2 matches the 3 guards and `noStopOrReportHoldsTheWriter` (including `flush` leaves `writerLock` unchanged). Rule 2 (writer re-entry) is outside the model and listed in blind spots above. `noDeadlock` proves no wait cycles form under the contract. §15 tests do not test deadlock because triggering one hangs the test; §15 writers (`Vec<u8>`, always-failing writer, R12 registering writer) never call shutdown or report while holding a lock. No discrepancies remain.

## 7. Ledger expectations and disposition proposals

Stage 1 does not touch the ledger (`ledger/nodes.yaml`), following stage 1 precedents. Stage 2 expectations were as follows (implementation is now merged; current ledger state is recorded under "Ledger impact of this issue (#299)" below).

- Target node `testkit/src/test/scala/org/apache/pekko/testkit/metrics/MetricsKitSpec.scala` was expected to become green with `cases.total: 5`, `ported: 5`, `passing: 5`, `rust.crate: fraktor-testkit`, and `rust.test_file: crates/actor-testkit/bundle/tests/metrics_kit_spec.rs`.
- The node's `goal` was null at stage 1 (`b591452`). Because neighboring testkit nodes belong to `G0b`, stage 2 planned to confirm goal assignment per ledger rules. After stage 2, in `ed9fba5` `ledger/nodes.yaml` (lines 33460 to 33486), line 33485 is `goal: G0issue183`.
- **No per-case exclusions (`cases.excluded`) or not-built proposals (`cases.not_built`).** All 5 cases are ported. Dispositions are human decisions only, and this design does not even need a proposal.
- Upstream APIs unused by the 5 cases are out of scope for this issue: `counter`, standard `histogram` (Codahale accumulating histogram), `measureMemory`, `measureGc`, `gc` (delegating to `System.gc()`), and filtered reporting for memory, GC, and file descriptors. While some of these involve JVM management beans and garbage collection, omitting unused APIs is not a case exclusion and needs no approval; future specs requiring them will address them in their own issues.

### Ledger impact of this issue (#299)

Line numbers refer to `ledger/nodes.yaml` at `origin/main` `ed9fba5d5bb071c6ac32373e2d50b871d087bb3d`.

- **`cases` does not change.** Target node (lines 33460 to 33486) remains `total: 5`, `ported: 5`, `passing: 5`, because report-format tests are non-upstream unit/integration tests rather than the 5 upstream spec cases.
- **`verified_against: v2.0.0` remains attached.** Already present at line 33486 and neither re-added nor modified.
- **File descriptor max limit is recorded as a JVM environment difference and counted as ported (owner decision, #340, 2026-11-28).** Upstream JVM raises process soft limit via HotSpot `MaxFDLimit`, so values can differ in the same environment (§2 "File descriptors"). Because Pekko's behavior (returning soft) is ported, the node stays ported (5 cases, green). Because `ledger/nodes.yaml` has no field for this kind of difference (`ledger/README.md`), it is documented in §2 "File descriptors" and "Differences from upstream" without altering node values.
- Therefore stage 2 does not need to modify `ledger/nodes.yaml`.

## 8. Relationship to multi-threaded executor and dispatcher

Checking all 5 cases individually confirmed **none depend on [Issue #234](https://github.com/fraktor-io/fraktor-rs/issues/234) (multi-threaded executor running a single ActorSystem; staged issues #250 to #260).** Upstream `MetricsKit` is intentionally designed without starting an `ActorSystem` (upstream comments note it is not an extension because measured code may not need an `ActorSystem`), and all 5 cases complete synchronously on a single thread. Only periodic console reporting spawns a thread, which is the reporter's own std thread rather than an actor dispatcher. Its lifecycle is checked in §6 Quint without depending on executor stages. Thus no case waits on any stage of #234, and all 5 can proceed immediately.

## 9. Impact

- Changes only add code to `crates/actor-testkit/bundle` without altering existing public APIs. `fraktor-actor` is untouched and kernel `no_std` is preserved.
- Two new dependencies are proposed (`hdrhistogram` and unix-only `libc`), both confined to `fraktor-testkit`. Stage 2 runs all CI checks after adding them: `cargo fmt --check`, `cargo clippy --workspace --all-targets -- -D warnings`, `cargo test --workspace`, ledger Python tests, license header checks on new `.rs` files (`license_headers.py --check --manifest docs/design/issue-206-file-origin.tsv`), kernel `no_std` check (`cargo check -p fraktor-actor --no-default-features --target thumbv7em-none-eabihf`), `syn-check` (including `type-per-file`), `npm run check:aislop`, and §6 Quint checks.
- Case 4 performs roughly 17.37 million recordings, increasing test suite runtime. Stage 2 measures runtime and reports it if it approaches CI limits, without reducing counts or splitting the test.

## 10. Stage 2 workflow (after design review passes)

1. The Claude Opus assignee writes the 5 cases in `metrics_kit_spec.rs` and the PBT matching the mapping table, verifies they are red, and commits them to the branch (process change, 2026-11-26).
2. Implementation writes only what is needed to pass the red tests and never edits the tests. Any suspected test error is escalated to operations rather than worked around in implementation.
3. Add non-upstream unit tests locking down: timer stop on panic (after `catch_unwind`, timer is stopped and a second `stop()` returns `false`); kind conflict errors; histogram boundary values (max `100_000_000` with 4 significant digits: bucket upper bound `134_217_727` and `highest_trackable_value + 1` = `100_000_001` succeed, while `134_217_728` and negative values fail as out-of-range; I4, §4); negative and zero counts in `update_with_count`; unstopped timer `elapsed()` fixed at construction reading with average and throughput derived from it; and unchanged registry on file descriptor registration collision.
4. Update the target ledger node to green and pass `ledger/tools` checks. Write `console_reporter.qnt` per §6 and pass Quint checks.
5. Run all CI checks and mark the PR ready for review. Do not merge.

### Rust-specific regression tests for #452

Four tests in `metrics_kit_edge_case_test.rs` verify kind conflicts. Two register a gauge at `latency.hdr-histogram` and request a histogram at base key `latency`: with 6 significant digits, construction fails with `InvalidArgument`; with 2 significant digits, `KindConflict` reports the derived key and existing/requested kinds, with both `Was` and `expected` displaying `HdrHistogram`. Both verify the registered key and preserved state of the original gauge.

The other two match the full conflict message for timer and gauge requests, and verify the user closure does not run on a timer conflict. Existing tests cover re-retrieving a same-kind histogram with invalid arguments and verifying shared unit and counts. The ledger entry for `MetricsKitSpec` counts the 5 upstream examples and keeps total / ported / passing at 5 / 5 / 5.

## 11. Commands run and results in stage 1

- Cloned `git@github.com:fraktor-io/fraktor-rs.git` into a dedicated local workspace and branched from main (`b591452`).
- Read `MetricsKitSpec.scala` and all files in the metrics package from a local Pekko v2.0.0 checkout.
- Rust build and tests were not executed during stage 1 (design only).

## 12. Design review response table

Responses to independent review (verdict: changes requested; 5 high, 4 medium, 3 low). Every finding was verified against primary sources (upstream source, reviewer measurements on `hdrhistogram`, repository rules, and CI setup) and marked Fix, Separate issue, or Decline. Zero findings were declined.

| Finding | Action | Reason and updated section |
|:---|:---|:---|
| High-1 Histogram upper bound and overflow spec contradicts crate and upstream | Fix | Accepted reviewer measurement (`record(100_000_001)` succeeds; out-of-range starts at bucket upper bound `134_217_728`) and confirmed Java HdrHistogram works identically. Documented bucket upper bound in I4, §1 case 5, §4, P3, and §10, and updated boundary tests to bucket upper bound, upper bound + 1, and upstream `10_000_000_000`. Rejected tightening to `highest_trackable_value` to preserve upstream compliance. Defined negative count (error), zero count (no-op), and count-addition overflow pre-check in §4, and corrected §4 for `i64::MAX`-scale max construction succeeding. |
| High-2 Wrong registration keys for `measure_file_descriptors` and `hdr_histogram` | Fix | Confirmed in upstream `MetricsKitOps.scala` that `measure_file_descriptors` prefixes with `"file-descriptors"` and `hdrHistogram` registers under `(key / "hdr-histogram")`. Wrote out all 3 full keys in case 1 and documented key rules in §2 decision 4 and §5 P6. |
| High-3 Panic-time stop for `timed_with_known_ops` contradicts Rust unwinding | Fix | Reviewer was right that explicit post-call code does not run during Rust panic unwinding. Rewrote §2 decision 2 to use a private RAII drop guard calling `stop()` in `Drop` without imposing `UnwindSafe`, and added panic-stop unit testing to §10. |
| High-4 Contradiction between periodic reporter thread, public API, and skipping Quint | Fix | Changed registry to shared `Arc<Mutex<BTreeMap<String, Metric>>>` and `registered_metrics` to return a cloned snapshot instead of a borrow. Documented `with_output`, `Condvar::wait_timeout` immediate wake, `shutdown_metrics` idempotency, and `Drop` shutdown in §2. Changed §6 to write `console_reporter.qnt` because the lifecycle is a concurrent state machine isomorphic to `watch_handle.qnt`. |
| High-5 File layout violates `syn-check` (`type-per-file`) | Fix | Verified repository rule (max 1 `pub` type per file) and CI `syn-check`. Split the 3 settings types into `metrics_kit_settings.rs`, `metrics_reporter_kind.rs`, and `console_reporter_settings.rs` re-exported from `metrics_kit.rs`, and noted `FileDescriptorMetricSet` is the sole public type in `file_descriptor_metric_set.rs`. |
| Med-1 File descriptor duplicate registration, atomicity, `RLIM_INFINITY`, Windows CI vs P6 | Fix | Confirmed upstream `registerAll` errors even on same-kind re-registration; documented pre-check atomicity in decision 4 and I8. Kept max as `u64` so `RLIM_INFINITY` is not negative, and prioritized `/proc/self/fd` on Linux in §2. Noted CI runs Linux and Windows (no macOS), case 1 is not skipped on Windows, non-unix uses `Option<u64>` `None` and `NaN` ratio in §2, and updated P6 to drop unix-only restriction and assume an empty registry. |
| Med-2 Missing unstopped `elapsed()` specification | Fix | Confirmed upstream `elapsedTime` is negative when unstopped and cannot fit in `Duration`. Updated public API and I5 so `elapsed()`, `avg_duration_nanos()`, and `ops_per_second()` return `None` when unstopped. |
| Med-3 Scope of "whitespace" in `MetricKey` sanitization and P1 | Fix | Confirmed upstream replaces only ASCII space (U+0020) and stated this in I1. Scoped P1 to single parts from `from_string` and asserted per-part sanitization for joined paths. |
| Med-4 `add_slice` sum overflow and P2 reference implementation | Fix | Specified wrapping `i64` addition (`fold(0i64, i64::wrapping_add)`) for both `add_slice` internals and the P2 reference in §4 and P2. |
| Low-1 Duplicate/empty `reporters`, `verbose` percentile distribution, `PrettyDuration` reuse | Fix | Documented upstream `contains("console")` semantics (at most 1 reporter even with duplicates, 0 when empty), `verbose` percentile distribution, and reuse of `PrettyDurationInput` in §2 configuration. |
| Low-2 Incomplete stage 2 CI verification checklist | Fix | Added license headers, kernel `no_std`, `syn-check`, `npm run check:aislop`, and Quint checks to §9. |
| Low-3 Existing-key lookup vs argument validation order in `hdr_histogram` | Fix | Verified lazy evaluation in upstream `getOrRegister` and documented in §2 decision 5 that lookup happens first and returns an existing same-kind handle without validating arguments. |

Summary: 12 Fixed, 0 Separate issue, 0 Declined. Following review confirmation that the 2 new dependencies (`hdrhistogram` with `default-features = false`, unix-only `libc`) are appropriate, §2 dependency design stayed unchanged.

Additions by the test assignee: `Metric` variants `AveragingGauge`, `HdrHistogram`, and `KnownOpsInTimespanTimer` (`#[derive(Clone)]`; file descriptor variant left to implementation), `HdrHistogram::min` and `HdrHistogram::max` (upstream `getMinValue`/`getMaxValue`, 0 when empty), and `impl Default for AveragingGauge` (same as `new`). Reasons: asserting case 2's implicit timer count/stop and P3's min/max, plus satisfying clippy's `new_without_default` under `-D warnings` (operations decision, 2026-11-27).

Addendum (following the test assignee's rebuild of `console_reporter.qnt`): the response table above is a historical record and is not rewritten. In the rebuilt model, state splits into `Thread`, `Handle`, and `Call`, with no "stop requested" state, and the shutdown boundary is expressed by invariant `noReportOnceACallReturned`. §6 was updated to match. High-4's mention of `Condvar::wait_timeout` reflects the design wording at that time; implementation uses predicate-based `wait_timeout_while`, so §2 was aligned to match reality.

## 13. Revision (2026-11-28)

Following the owner's major finding in issue #299 inspection (2026-11-27) that console output format differed from upstream, we rewrote §2 "Reporter and report format" to match upstream `PekkoConsoleReporter`. Console output is user-visible behavior, so `pekko-semantics-first.md` prioritizes upstream semantics. Line numbers refer to `origin/main` `ed9fba5d5bb071c6ac32373e2d50b871d087bb3d` and Pekko v2.0.0 (`9fbd2283b1cf701c90a1223bf621942c191db61f`).

Summary of changes:

- Mapped per-category banners (80-column width), category order, per-entry formats, key order, and blank lines to upstream lines (`PekkoConsoleReporter.scala` lines 38 to 175).
- Generated and included output examples from upstream code with Dropwizard 4.2.40 and HdrHistogram 2.2.2. Verified the 9 `HdrHistogram` lines and percentile distribution on Java 26 JVM against `hdrhistogram` 7.6.0 in Rust. (Corrected in the 3rd revision; the original sentence claimed "values and counts matched and only two 12-digit percentile lines differed", but as noted below and in §2, the crate's `iter_quantiles(5)` differs in row count, values, and counts.) Exact upstream match comes from combining our §2 reconstruction from `iter_recorded()` with HALF_UP formatting (§2 "Computing histogram values", "Formatting rules").
  - Addendum (§14 revision): "matched" referred to our §2 reconstruction from `iter_recorded()`, not `iter_quantiles(5)`. On 0 to 4 (5 values), the crate emits 14 rows vs upstream's 15, differs on 0.6 and 0.8, and lacks 0.825 (§2 "Computing histogram values"). Upstream steps are in `PercentileIterator.java` lines 78 to 91 and table format in `AbstractHistogram.java` lines 1789 to 1790.
- Matched every JVM formatting rule achievable in Rust (`%d`, HALF_UP fixed decimals, `NaN`/`Infinity`, UTF-16 order) and listed only irreducible differences row by row.
- Specified seams and checks for the red-test assignee.
- Added a paragraph in §6 explaining why output formatting is not modeled in Quint.
- Noted in §7 that ledger `cases` and `verified_against` do not change because format tests are non-upstream.

The two "also" items from issue #299 were already merged in PR #306 (`68a48a7`, commit `0992b1e`) and are not redesigned:

- Medium: replace clone-then-retain in `metrics_kit_value.rs` with `mem::take` (done in `0992b1e`).
- Medium: record transitive dependencies of `hdrhistogram` (`byteorder` Unlicense OR MIT, `num-traits`, `autocfg`) in `docs/design/issue-206-license-policy.md` §4.3 (done in `0992b1e`).

§12 is a prior review record and is not rewritten.

## 14. Revision (2026-11-28, round 2): addressing §2 review

Verified every item from a separate review of §13 against upstream sources and measurements, then updated §2 "Reporter and report format" (rewritten), §3 I5, §6 (output format paragraph and `console_reporter.qnt` review), §7, §13 addendum, `crates/actor-testkit/bundle/specs/interface/console_reporter_contract.qnt`, and new `docs/design/issue-299/` (derivation script, driver, expected output). Policy followed `pekko-semantics-first.md` and owner decision (2026-11-28): match upstream wherever Rust can, and report public-API-gated differences in §2 "Differences from upstream".

| Finding | Action | Verification and updated section |
|:---|:---|:---|
| 1-1 Contradiction between `>=` and `>` in §2 | Accept | `AbstractHistogram.java` line 1446 uses `>=`; 75% of 0..4 is 3 (also 3 in `.expected`). Aligned §2 "Computing histogram values" to `>=`. |
| 1-2 Timer 4 lines conflict with I5 and question 2 | Accept | `KnownOpsInTimespanTimer.scala` lines 42 to 46 and `PekkoConsoleReporter.scala` lines 128 to 136 print all 4 lines even when unstopped. Resolved question 2 to match upstream (negative values) and scoped I5 to the public API (§2 "Unstopped timers", §3). |
| 1-3 Contradiction between §13 "matched" and §2 "off by 1 step" | Accept | Measured crate `iter_quantiles(5)`: 14 vs 15 rows, differing at 0.6 and 0.8, missing 0.825. Updated §2 and added §13 addendum. |
| 1-4 Non-unix values are not NaN | Accept (exception type corrected) | Upstream throws rather than returning a value on non-unix, but throws `ClassCastException`, not `NoSuchMethodException`, because `UnixOperatingSystemMXBean` exists on Windows JVMs so `findVirtual` succeeds and `invokeExact` fails on cast. Verified by script. Lines: `FileDescriptorMetricSet.scala` lines 35 to 40, 48 to 53, 61 to 63; `FileDescriptorMetricSetSpec.scala` lines 31 to 32 (§2 "Non-unix file descriptors"). |
| 1-5 §7 claims `goal` is null | Accept | In ed9fba5 `ledger/nodes.yaml` line 33485 is `goal: G0issue183`. Dated the §7 statement. |
| 1-6 Line-number notation fails to distinguish upstream vs repo | Accept | Defined notation at the start of §2: upstream includes filename, repo includes `(ed9fba5)`. |
| 2-1 No reproducible derivation for output examples | Accept | Added `docs/design/issue-299/derive-console-reporter-examples.sh` (§2 "Deriving example outputs") and documented line 152's 2-arg `Double` overload (lines 1737 to 1740, ticks = 5). |
| 2-2 Reporter cannot distinguish the 3 file descriptor gauges | Accept | Designed private `FileDescriptorReading` and private accessor on `FileDescriptorGauge` without changing public types (§2 "Report architecture and test seams"). |
| 2-3 Line endings | Accept | Verified with `-Dline.separator=$'\r\n'` that `%n`/`println` use `line.separator` while the distribution table uses `\n`. Rust uses CRLF on `cfg(windows)` and always LF for the table (§2 "Line endings"). |
| 2-4 Expected strings for unstopped timers | Accept | Added to §2 "Unstopped timers" and §15 R10, R11, R13. |
| 3-1 No seam to inject file descriptor values | Accept | Added unit-test seam calling `render` directly with constructed readings (§2, §15 R3 to R7). |
| 3-2 Missing inputs for item 4 and empty-category omission check | Accept | Added §15 R20 (with inputs) and R22. |
| 3-3 Question 1 left undecided while fixing examples | Accept | Decided per upstream rule (`PekkoConsoleReporter.scala` lines 64, 171 to 175) and verified runtime class names compiled under Scala 2.13.18 (§2 "Banner names"). |
| 3-4 Item 13 `ops/s`, `time`, and `avg` formatting | Accept | Measured `Infinity` at 0 elapsed and `%.4g` scientific notation. Made R10 exact match and R14 a single predicate in §15. |
| 3-5 Missing tests for unstopped timers | Accept | Added §15 R10, R11, R13. |
| 4-1 §6 "same input yields same string" conflicts with §2 | Accept | Split reporting into "read" and "write"; clarified in §6 that only "write" is deterministic. |
| 4-2 Whether `report_and_clear_metrics` is checked in Quint or tests | Accept | Checked in tests (§6, §15 R12). Initially recorded concurrent-registration retention in §2 "Differences from upstream"; #339 aligned clearing on success with upstream (`MetricsKit.scala` lines 96 to 99). |
| 4-3 Output lock and shutdown order missing from Quint | Accept | Added `outputLock` and `noStopHoldsTheOutput` (§6). |

Zero findings were declined. On 1-4, we accepted the conclusion (non-unix returns no value) while correcting the exception type and line numbers from primary sources.

## 15. Handoff to the test assignee

Tests live in two places: unit tests in `crates/actor-testkit/bundle/src/metrics_kit/console_reporter_test.rs` (wired via `#[cfg(test)] #[path = "console_reporter_test.rs"] mod tests;` in `console_reporter.rs`) calling `render` with constructed readings, and integration tests in `crates/actor-testkit/bundle/tests/console_reporter_output_test.rs` calling public `ConsoleReporter::new(verbose).report(&metrics, &mut Vec<u8>)`. Both are non-upstream tests and excluded from the 5 ledger cases (§7).

Common conventions:

- `NL` is `if cfg!(windows) { "\r\n" } else { "\n" }` in integration tests, and the separator passed to `render` in unit tests. Unit tests (R2 to R7, R10, R11, R20) pass `"\n"`; only R21 passes `"\r\n"`. Unit tests use `verbose = false` except R21 (`true`, using R15 readings). Percentile distribution lines (header, blank line, rows, 3 `#[` lines) always use `"\n"`.
- Expected strings come from sections in `docs/design/issue-299/console-reporter-examples.expected` (indexed by `=== ` headers), with exactly 3 substitutions: (1) sort the 3 custom categories (timer, histogram, averaging gauge) by key order (upstream uses hash order, Rust uses key order; §2 "Key ordering"); (2) replace the timer banner with `-- KnownOpsInTimespanTimer ` plus 53 hyphens (`.expected` shows the driver's anonymous subclass name); (3) use `NL` for line endings.
- Banner hyphen count is `76 - name.len()`: 62 for `AveragingGauge`, 45 for `FileDescriptorMetricSet$$anon$1` and `$$anon$2`, 52 for `FileDescriptorRatioGauge`, 53 for `KnownOpsInTimespanTimer`, and 64 for `HdrHistogram` (all 80 characters excluding newline).
- In the "Now" column, "red" fails on the current implementation (`console_reporter.rs` lines 49 to 77 (ed9fba5), `key: gauge value=...`), and "stays green" locks existing behavior.

| # | Seam | Input | Expected | Now |
|:---|:---|:---|:---|:---|
| R1 | Integration | Empty `BTreeMap` | Output is exactly `NL` | red |
| R2 | Unit | Separator `"\n"`, `verbose = false`. Place 1 reading at key `k` and call `render` 6 times: (1) `AveragingGauge { value: 2.5 }`, (2) `FileDescriptor(Open(Some(42)))`, (3) `FileDescriptor(Max(Some(1024)))`, (4) `FileDescriptor(Ratio(0.5))`, (5) `KnownOpsInTimespanTimer { ops: 10, elapsed_nanos: 1234567 }`, (6) `HdrHistogram { snapshot, unit: "ns" }` with one 5 recorded | First line is respectively: `-- AveragingGauge ` + 62 `-`, `-- FileDescriptorMetricSet$$anon$1 ` + 45 `-`, `-- FileDescriptorMetricSet$$anon$2 ` + 45 `-`, `-- FileDescriptorRatioGauge ` + 52 `-`, `-- KnownOpsInTimespanTimer ` + 53 `-`, `-- HdrHistogram ` + 64 `-` (each 80 chars) | red |
| R3 | Unit | `metrics-kit.avg-size` = `AveragingGauge { value: 2.5 }`, `metrics-kit.file-desc.file-descriptors.file-descriptors-{max,open,ratio}` = `Max(Some(1024))`, `Open(Some(42))`, `Ratio(0.041015625)` | `.expected` section `=== gauges: averaging gauge and file descriptors 42/1024` (15 lines, 2 trailing blank lines) | red |
| R4 | Unit | Only the 3 file descriptor entries from R3 | `=== gauges: file descriptors only`; banner is `-- FileDescriptorMetricSet$$anon$2 ` + 45 `-` | red |
| R5 | Unit | `Max(Some(0))`, `Open(Some(42))`, `Ratio(f64::NAN)` | `=== gauges: file descriptors with limit 0` (`value = 0`, `value = NaN`) | red |
| R6 | Unit | `Max(None)`, `Open(None)`, `Ratio(f64::NAN)` (non-unix) | Output contains only banner line and `  metrics-kit.file-desc.file-descriptors.file-descriptors-max` + `NL`; `render` returns `Err(io::ErrorKind::Unsupported)` | red |
| R6w | Integration | `registered_metrics()` after `MetricsKit::measure_file_descriptors(&MetricKey::from_string("metrics-kit").child("file-desc"))`, reported with `ConsoleReporter::new(false)`. On `cfg(unix)`, read soft (`rlim_cur`) via `libc::getrlimit(libc::RLIMIT_NOFILE, ..)` (precondition: `getrlimit` returns 0 and `/proc/self/fd` or `/dev/fd` `read_dir` succeeds; `panic!` if violated) | `cfg(windows)`: same output and `Err(Unsupported)` as R6. `cfg(unix)`: `Ok`; line 1 is `-- FileDescriptorMetricSet$$anon$2 ` + 45 `-`; lines 2 to 7 are key/value lines in order `...-max`, `...-open`, `...-ratio`; max value after `             value = ` matches soft decimal exactly (never hardcode 1048576); open value matches `^[0-9]+$`; ratio value matches `Double.toString` `^[0-9]+\.[0-9]+(E-?[0-9]+)?$` and is not `NaN` (large limits produce scientific notation like `4.00543212890625E-5`; §2 "File descriptors") | red |
| R7 | Unit | Only `...-ratio` = `Ratio(f64::NAN)` | `=== gauges: the ratio alone on a non-unix bean`; banner is `-- FileDescriptorRatioGauge ` + 52 `-` | red |
| R8 | Integration | `AveragingGauge` entries: `metrics-kit.a-empty` (none), `b-tiny` (9999 zeros + 1), `c-quarter` (3 zeros + 25), `d-whole` (0 + 4), `e-eighth` (7 zeros + 1) | Gauge section matches `.expected` `=== averaging gauges` (`NaN`, `1.0E-4`, `6.25`, `2.0`, `0.125`); `AveragingGauge` section in key order prints `avg = NaN`, `avg = 0.00`, `avg = 6.25`, `avg = 2.00`, `avg = 0.13` | red |
| R9 | Integration | Keys `MetricKey::from_string("metrics-kit").child("\u{E000}")` (value 1) and `MetricKey::from_string("metrics-kit").child("\u{1F600}")` (value 2) (do not use `from_string("metrics-kit.\u{E000}")` because `.` sanitizes to `-`; I1), created via `average_gauge` and reported with `ConsoleReporter::new(false)` | Both sections place U+1F600 before U+E000 (gauge section matches lines 76 to 80 of `.expected` `=== key order` lines 75 to 88; `AveragingGauge` section also places U+1F600 first) | red |
| R10 | Unit | Timer readings `(ops, elapsed_nanos)`: `metrics-kit.t1-ms` (10, 1234567), `t2-zero` (10, 0), `t3-unstopped` (10, -123456789012345), `t4-no-ops` (0, 1000), `t5-no-ops-zero` (0, 0) | In key order, matching each 4-line block in `=== timers` (e.g. `              time = 1.235 ms`, `             ops/s = 8100.01`, `               avg = 123.5 μs`, `             ops/s = Infinity`, `              time = -1.235e+14 ns`, `             ops/s = -0.00`, `               avg = -1.235e+13 ns`, `               avg = 1.068e+05 d`, `             ops/s = NaN`); banner is `-- KnownOpsInTimespanTimer ` + 53 `-` | red |
| R11 | Unit | `metrics-kit.t6-unstopped-no-ops` with (0, -123456789012345) | Writes banner, key, `               ops = 0`, `              time = -1.235e+14 ns`, `             ops/s = -0.00`, then `render` returns `Err(io::ErrorKind::InvalidInput)` (`=== a timer whose avg is Long.MinValue`) | red |
| R12 | Integration | `MetricsKitSettings::default()` (interval 0, no periodic thread). Construct kit via `Arc::new_cyclic(\|weak\| MetricsKit::with_output(settings, Box::new(RegisteringOutput { kit: weak.clone(), registered: false, bytes })))`. On first `write`, `RegisteringOutput` upgrades `weak`, calls `average_gauge(&MetricKey::from_string("metrics-kit").child("late"))`, and appends `buf` to `bytes`. Register `metrics-kit.avg-size` first, then call `report_and_clear_metrics()` | `registered_metrics()` is empty afterward, including `metrics-kit.late`. Uses `Weak` to avoid reference cycles | stays green |
| R13 | Integration | `b` = `SystemTime::now().duration_since(UNIX_EPOCH)` ns before `KnownOpsInTimespanTimer::new(10)`, `a` = same after (precondition: `10^18 <= b <= a <= i64::MAX`, i.e., 2001-09-09 to 2262-04-11; `panic!` if outside). Report unstopped timer with `ConsoleReporter::new(false)` | 4 lines: `               ops = 10`, `time`, `             ops/s = -0.00`, `avg`. `time` matches `^              time = -([1-9]\.[0-9]{3})e\+18 ns$` with `-m × 10^18` in `[-a - 5×10^14, -b + 5×10^14]` (4-digit rounding band); `avg` matches `^               avg = -([1-9]\.[0-9]{3})e\+17 ns$` with `-m × 10^17` in `[-a/10 - 5×10^13, -b/10 + 5×10^13]` | red |
| R14 | Integration | `KnownOpsInTimespanTimer::new(10)`, call `stop()`, report with `ConsoleReporter::new(false)` | 4 lines in order: `               ops = 10`, `time`, `ops/s`, `avg`. `time` after `              time = ` equals `PrettyDurationInput::Finite(Duration::from_nanos(timer.elapsed() as u64)).pretty()`; `avg` after `               avg = ` equals `PrettyDurationInput::Finite(Duration::from_nanos(timer.avg_duration_nanos() as u64)).pretty()` (non-negative since ops=10 and elapsed>=0; allows all units `ns`/`μs`/`ms`/`s`/`min`/`h`/`d` plus forms like `1000 μs` and `1.068e+05 d`). `ops/s` after `             ops/s = ` matches `^([0-9]+\.[0-9]{2}\|Infinity)$`, and if numeric is within 0.005 of `timer.ops_per_second()` | red |
| R15 | Integration | `HdrHistogram::new(100_000_000, 4, "ns")` with 0..=4 recorded once each, `verbose = true` | `=== HdrHistogram: 0..4, verbose`: 9 lines plus header, blank line, 15 rows, and 3 `#[` lines; distribution uses `"\n"`, rest uses `NL` | red |
| R16 | Integration | Same as R15 with `verbose = false` | Only the 9 lines; no `       Value     Percentile TotalCount 1/(1-Percentile)`, no `count` or `median`, no unit on `stddev` | red |
| R17 | Integration | Empty `HdrHistogram`, `verbose = true` | `=== HdrHistogram: empty, verbose` (`min = 0 ns` ... `99.9% <= 0 ns`; distribution has only header, blank line, and 3 `#[` lines) | red |
| R18 | Integration | Seven 1s and one 2 | `=== HdrHistogram: seven 1s and one 2` (`mean = 1.13 ns`, `stddev = 0.33`, `75% <= 1 ns`, `95% <= 2 ns`) | red |
| R19 | Integration | Case 4 input (0..=1,579,331 eleven times plus 1,579,331), `verbose = false` | `=== HdrHistogram: case 4 input, not verbose` (`max = 1579391 ns`, `mean = 789666.04 ns`, `stddev = 455913.92`, `75% <= 1184511 ns`, ...). Keep to 1 test in this file because of ~17.37M recordings | red |
| R20 | Unit | `metrics-kit.avg-size` = `AveragingGauge { value: 2.5 }`, `metrics-kit.hist.hdr-histogram` = histogram with one 5, `metrics-kit.timer` = (10, 1234567) | Category order is gauge, timer, histogram, averaging gauge; matches `=== kinds in order` (with timer banner substituted) | red |
| R21 | Unit | R15 readings rendered with separator `"\r\n"` | `=== crlf: HdrHistogram 0..4, verbose` with `<CR>` replaced by `"\r"` | red |
| R22 | Integration | Register only `HdrHistogram` | Exactly one line starts with `-- ` (`-- HdrHistogram`), none start with `-- AveragingGauge`, `-- KnownOpsInTimespanTimer`, or `-- FileDescriptor`; output ends with `NL` + `NL` | red |
| R23 | Integration | Always-failing `Write` | `report` returns `Err` | stays green |
| R24 | Integration | `HdrHistogram::new(100_000_000, 4, "ns")` with `update_with_count(1, 999)` and `update_with_count(2, 1)` (total 1000), `verbose = false` | Exact match to `=== HdrHistogram: 999 1s and one 2, the 99.9% rank at 1000`; key line is `            99.9% <= 1 ns` (rank 999; §2 "Computing histogram values") | red (ff00fe4 prints `99.9% <= 2 ns`) |
| R25 | Integration | Same constructor with `update_with_count(1, 40959)` and `update_with_count(2, 41)` (total 41000), `verbose = false` | Exact match to `=== HdrHistogram: 40959 1s and 41 2s, the 99.9% rank at 41000`; key line is `            99.9% <= 1 ns` (rank 40959); catches `ceil((p × n) / 100)` without the 1 ulp step (rank 40960) even when R24 passes | red (ff00fe4 prints `99.9% <= 2 ns`) |
| R26 | Integration | `HdrHistogram::new(100_000_000, 5, "ns")` with `update_with_count(0, 2)` and `update_with_count(1, 1)`, `verbose = true` | Exact match to `=== HdrHistogram: 5 significant digits, verbose`; key lines are `#[Mean    =      0.33333, StdDeviation   =      0.47140]` and `#[Max     =      1.00000, Total count    =            3]` (5 decimals) | red (ff00fe4 prints 4 decimals `0.3333`, `0.4714`, `1.0000`; data rows match) |
| R27 | Integration | `HdrHistogram::new(100_000_000, 0, "ns")` with `update_with_count(0, 2)`, `update_with_count(1, 1)`, `update_with_count(1000, 3)`, `verbose = true` | Exact match to `=== HdrHistogram: 0 significant digits, verbose`; key lines are `#[Mean    =          384, StdDeviation   =          384]` and `#[Max     =         1023, Total count    =            6]` (no decimal point) | red (ff00fe4 prints `384.1667`, `383.8335`, `1023.0000`) |

In R24 to R27, "Now" refers to ff00fe4 production code (all other rows refer to ed9fba5). Every expected section was produced by running upstream (§2 "Deriving example outputs").

Percentile rank is caught by R24 and R25: R24 fails on the ff00fe4 form (no 1 ulp step, divide before multiply), and R25 fails even if order is fixed without the 1 ulp step. Stepping down 1 ulp while dividing before multiplying matches upstream across all total counts 1 to 10^8, so no test distinguishes it; evaluation order is fixed by the §2 formula.

Formatting helpers (`Double.toString`, HALF_UP fixed decimals, negative-supporting `%.4g`) are constrained by the expected outputs above. Additional direct unit tests should include: `0.125` at 2 decimals -> `0.13`, `-0.0` at 2 decimals -> `-0.00`, `f64::INFINITY` at 2 decimals -> `Infinity`, `Double.toString` for `1.0e-4` -> `1.0E-4` and `2.0` -> `2.0`, 4-digit `%g` for `-1.23456789012345e14` -> `-1.235e+14`, file descriptor ratios `4.0 / 1048576.0` -> `3.814697265625E-6`, `42.0 / 1048576.0` -> `4.00543212890625E-5`, `4.0 / 9223372036854775807.0` -> `4.336808689942018E-19` (verified on upstream JVM, §2 "File descriptors"), and `Max(Some(9223372036854775807))` -> `             value = 9223372036854775807`.

Impact on existing tests: `metrics_kit_edge_case_test.rs` (`an_unstopped_timer_has_no_elapsed_time`, public API returning `None`) and `metrics_kit_review_followup_test.rs` (`report_and_clear_keeps_the_metrics_when_the_output_fails`) remain unchanged. Existing tests inspecting report text only match key names such as `output.text().matches("metrics-kit.avg-size")`, so they are expected to keep passing (verified in stage 2).

### Handoff to the production assignee

Items handed off to the production code and rustdoc assignee (muse) in the 3rd revision of #299 (no public type changes were included at that time):

1. **Output lock contract rustdoc.** In §17, §2 "Output lock contract" was revised. Align `metrics_kit_value.rs` docs (`MetricsKit` lines 149 to 160 and `with_output` lines 173 to 175 (ff00fe4)) on these 4 points (PR #354 threads PRRT_kwDOVqFd6869BRNB, BW75, BW77, BW78, BW8A):
   - Define the writer's lock as acquired in both `write` and `flush` (`console_reporter.rs` line 156 (ff00fe4)).
   - Change "deadlocks" to "can deadlock" and state the conditions: shutdown/drop deadlocks if the reporter thread is mid-report waiting on the writer's lock; report deadlocks if the reporter thread holds output `Mutex` while waiting on the writer's lock; non-reentrant writer locks always deadlock on report.
   - Qualify "Another thread holding the writer's lock does not deadlock; that only delays ..." with the condition that the other thread can release the lock without waiting on shutdown or report completion (otherwise an external wait cycle forms, which callers must avoid).
   - Add the second contract rule: do not call `shutdown_metrics`, drop, `report_metrics`, or `report_and_clear_metrics` on the same kit from inside `write` or `flush` (registration is allowed). Document this on `with_output` too.
   - Keep existing contract references on `report_metrics`, `report_and_clear_metrics`, and `shutdown_metrics` (lines 313, 326, 348 (ff00fe4)).
2. **File descriptor open count.** #299 handoff requested subtracting 1 directory-listing descriptor from `read_dir` count. Applied in PR #354; PR #528 also changed public gauge open count to `u64`.
3. **Unstopped timer start reading.** Saturate `as_nanos()` to `i64` via `i64::try_from(..).unwrap_or(i64::MAX)` (§2 "Unstopped timers").
4. **Percentile rank (added in §17).** Update `value_at_percentile` at `console_reporter.rs` line 318 (ff00fe4) to the §2 formula: `((percentile.next_down().clamp(0.0, 100.0) * total) / 100.0).ceil().max(1.0)`. Turns R24 and R25 green. The upstream `p == 0` lower-bound branch (`AbstractHistogram.java` lines 1448 to 1450) is not reached by the 5 reported percentiles (PR #354 threads PRRT_kwDOVqFd6869BRLz, BWlp, BW70).
5. **Distribution footer digits (added in §17).** Update `console_reporter.rs` lines 376 to 379 (ff00fe4) to format `Mean`, `StdDeviation`, and `Max` with `snapshot.sigfig() as usize` instead of 4 (matching data rows). At 0 digits, round HALF_UP to an integer with no decimal point, and verify `format_fixed(.., 0, 12)` behaves that way. Turns R26 and R27 green (thread PRRT_kwDOVqFd6869BRMV).

## 16. Revision (2026-11-28, round 3): adversarial review and #340

Verified every finding from an adversarial review (DS41F, 2026-11-28) of the 77c2acf design and `.qnt` against upstream, production code, and measurements, then applied fixes along with #340 results and owner decisions (#340 comment, 2026-11-28). Table line numbers refer to 77c2acf (shifted by this revision). §12 and §14 are historical records and are not rewritten.

| Finding | Action | Verification and updated section |
|:---|:---|:---|
| 1-1 §10 boundary wording reads as all recordable | Accept | Distinguished `134_217_727` and `100_000_001` (recordable) from `134_217_728` and negatives (out-of-range), matching I4 and §4 (§10 item 3). |
| 1-2 "Reference values" for percentiles vs exact match in R15 to R19 | Accept | Updated line 204 to state #299 matches upstream percentiles exactly (§2 "Histogram implementation"). |
| 1-3 I2/P4 vs `measure_file_descriptors` re-invocation | Accept | Upstream `MetricsKitOps.scala` lines 38, 47, 64 to 66 use `getOrRegister` while line 106 uses `registerAll`. Scoped I2 and P4 to those 3 methods and noted `measure_file_descriptors` returns `InvalidArgument` regardless of kind (`metrics_kit_value.rs` lines 288 to 291). |
| 1-4 "Atomic like `registerAll`" vs all-or-nothing I8 | Accept | `MetricRegistry.java` lines 595 to 603 register one by one (lines 164 to 169). Fixed decision 4 and I8 to match upstream and logged all-or-nothing in "Differences from upstream". Changing it alters existing test `measuring_file_descriptors_registers_all_or_nothing`, so escalated rather than changing in design. |
| 1-5 §13 "only 2 lines differed" | Accept | Replaced sentence and preserved prior wording in parentheses (§13). |
| 1-6 Decision 5 "validates, constructs, and registers even on kind mismatch" | Partial accept | Upstream `MetricsKit.scala` lines 170 to 172 evaluate by-name `metric` for the conflict message and `HdrHistogram.scala` line 34 constructs Java `Histogram`, so construction/validation happens, only "registration" was wrong. Fixed decision 5; noted production code (lines 263 to 273) skipped validation on conflict and diverged, later fixed in #452. |
| 1-7 §6 "unit tests via `render`" | Accept | Clarified verification uses both unit and integration seams (§6). |
| 1-8 §2 "no metrics module" and "only depends on `fraktor-actor`" | Accept | Labeled as stage 1 (`b591452`) record and listed the current 13 files and `Cargo.toml` lines 9 to 15 dependencies. |
| 1-9 Line 220 HEAD 74cff4c | Accept | Removed HEAD SHA and described it as docs + `.qnt` on top of ed9fba5 verifiable via `git diff --name-only ed9fba5`. |
| 1-10 Omitted filenames at lines 251 to 253 | Accept | Added `PekkoConsoleReporter.scala`. |
| 1-11 Line 433 "ratio prints NaN" | Accept | Clarified this holds only if reporting reaches ratio; with all 3 gauges it stops at max (`.expected` lines 39 to 42). |
| 1-12 Line 158 "stops immediately" | Accept | Aligned with shutdown boundary section: requests stop and waits until finished. |
| 2-1 Start time `i64` and "year 2286" | Accept | `i64::MAX` ns is 2262-04-11; saturated with `i64::try_from` and fixed exponent-18 window to 2001-09-09..2262-04-11 (§2 "Unstopped timers", R13). |
| 2-2 `iter_recorded()` value and count | Accept | Specified `value_iterated_to()` (upper bound), `count_at_value()`, and `median_equivalent` for midpoint (`hdrhistogram` 7.6.0 `src/iterators/mod.rs` lines 114, 137, 226 to 228). |
| 2-3 Who the output lock contract applies to | Accept | Verified with `.qnt` wait cycles: deadlock occurs only when the thread holding the writer lock calls stop/drop/report itself; another thread holding it only delays. Updated §2 "Output lock contract" and queued production doc fixes. |
| 2-4 R6w unix assumes OS reads succeed | Accept | Made `getrlimit` and `read_dir` success explicit preconditions that `panic!` if violated (R6w). |
| 2-5 `with_output` writer vs `StdoutLock` | Accept | Split writer lock into `StdoutLock` (`new`) and passed writer lock (`with_output`) in contract and `.qnt` `writer`. |
| 2-6 R14 omits `d` and scientific notation | Accept | `PrettyDuration.scala` lines 75 to 83 include `d`; verified JVM `%.4g` outputs `1000` for 999.96 and `1.000e+05` for `1.0e5`; aligned R14 to public `PrettyDurationInput`. |
| 3-1 R9 key construction | Accept | Specified `from_string("metrics-kit").child(..)`. |
| 3-2 Unit-test separator | Accept | Stated in common conventions: unit tests use `"\n"`, only R21 uses `"\r\n"`. |
| 3-3 R12 `Weak` injection and interval 0 | Accept | Specified `Arc::new_cyclic` and `MetricsKitSettings::default()`. |
| 3-4 R6w OS-dependent expectations | Accept | Matched max against `getrlimit` soft and checked open/ratio by regex format. |
| 3-5 R13 clock-dependent expectations | Accept | Computed bounds from clocks read before and after construction. |
| 3-6 R14 predicate | Accept | Same as 2-6. |
| 3-7 R2 reading inputs | Accept | Listed all 6 readings and expected first lines. |
| 4-(a) Mutated specs | Accept | Built 13 mutations on the rebuilt model; all violated; added script (§6). |
| 4-(b) Action coverage | Accept | Recounted all 14 actions (§6). |
| 4-(c) `outputLock` conflating 2 locks | Accept | Split into `outputMutex` and `writerLock` with `writer` kind and rebuilt mapping table (§6). |
| 4-(d) Missing deadlock check and counterexample | Accept (counterexample partially corrected) | Defined `deadlocked` wait cycles and `noDeadlock`; blocked threads cannot release locks. For the counterexample, if A and D are different threads A can release (delay only); deadlock occurs when D itself holds the lock. Both are tested as runs (§6). |
| 5-1 to 5-5 Mismatches between response table and body | Accept | Synced body with response table via 1-5, 1-9, 1-10, 2-1, 2-3, 2-4, 1-7. |

Items incorporated from #340 (owner decision conditions (1) to (4) and formatting):

- (1) Documented in §2 "File descriptors" and "Differences from upstream" that upstream JVM raises soft via HotSpot `MaxFDLimit` while Pekko's behavior is returning soft (which Rust mirrors). Corrected lines 210 to 212 `u64::MAX` assumption to macOS `2^63 - 1` and Linux disallowing unlimited. Corrected line 210 open count to subtract 1 directory-listing descriptor (handed off to production).
- (2) Stated that the library never modifies process rlimits.
- (3) Tests verify exact equality against process `getrlimit` soft without hardcoding numbers (R6w).
- (4) Ledger records this as a JVM environment difference and counts the node as ported (§7).
- Ratios below 0.001 use `Double.toString` scientific notation (§2 "File descriptors", examples in §15).

One additional finding surfaced while rebuilding `.qnt`: a thread holding the writer lock that calls `report_metrics()` can deadlock with the reporter thread via inverted lock order even without shutdown. Earlier §6 (d) mistakenly excluded this assuming `StdoutLock` reentrancy prevented it. Added `report_metrics()` and `report_and_clear_metrics()` to the contract (§2 "Output lock contract").

## 17. Revision (2026-11-28, round 4): addressing PR #354 review threads

An Opus reviewer checked all 15 unresolved threads on PR #354 (branch `j5ik2o/issue-299-console-reporter`, ff00fe4 with main ad9d351 merged in) against upstream and measurements (14 of 15 valid). This revision fixes the design, `.qnt`, and script portions and hands off test and production changes in §15. §12 to §16 are prior records and are not rewritten. Threads are cited by PRRT ID to avoid confusion with GitHub issue numbers.

| Thread | Validity | Action | Updated location |
|:---|:---|:---|:---|
| PRRT_kwDOVqFd6869BRLz (Devin, 99.9% rank) | Valid | Documented upstream rank formula (1 ulp down, multiply then divide, min 1) with upstream lines | §2 "Computing histogram values", §15 R24/R25, production handoff 4 |
| PRRT_kwDOVqFd6869BRMV (Devin, distribution footer digits) | Valid (broader than reported: all sigfig != 4 differ) | Documented 3 footer formats with upstream lines | §2 "Computing histogram values", §15 R26/R27, production handoff 5 |
| PRRT_kwDOVqFd6869BRNB (Devin, external wait by another thread) | Valid | Clarified condition for delay-only in design | §2 "Output lock contract", production handoff 1 |
| PRRT_kwDOVqFd6869BRNj (Devin, weak test for open count -1) | Valid | Test assignee scope; not changed in this revision | - |
| PRRT_kwDOVqFd6869BWlp (Cursor, 1 ulp) | Core valid; claim that 75 to 99% also differ is false | Same as PRRT_kwDOVqFd6869BRLz; exhaustive sweep 1..10^6 shows only 99.9% differs | §2 "Computing histogram values" |
| PRRT_kwDOVqFd6869BW7x (CodeRabbit, `.qnt` run guard order) | Valid | Replaced run to hold stop lock after flag is set; added positive counterpart and two matching runs for `wakeToReport`; added (a') mutation checks | `console_reporter.qnt`, §6 (a'), `check-console-reporter-qnt.sh` |
| PRRT_kwDOVqFd6869BW70 (CodeRabbit, 1 ulp) | Valid | Same as PRRT_kwDOVqFd6869BRLz | Same as above |
| PRRT_kwDOVqFd6869BW72 (CodeRabbit, infinite loop at 2^53) | Factually true; not a bug to fix since upstream behaves identically | Not fixed (operations decision); documented as upstream-matching behavior | §2 "Computing histogram values" |
| PRRT_kwDOVqFd6869BW75 (CodeRabbit, `flush` lock) | Valid | Included both `write` and `flush` in writer lock definition | §2 "Output lock contract", §6 (c)(d), `.qnt` comments, production handoff 1 |
| PRRT_kwDOVqFd6869BW77 (CodeRabbit, "always deadlocks") | Valid | Changed to "can deadlock" with exact conditions and returning cases | §2 "Output lock contract", production handoff 1 |
| PRRT_kwDOVqFd6869BW78 (CodeRabbit, "only delays") | Valid | Same as PRRT_kwDOVqFd6869BRNB | Same as above |
| PRRT_kwDOVqFd6869BW8A (CodeRabbit, writer callback re-entry) | Valid | Added second contract rule (no stop/drop/report on same kit from writer callbacks; registration allowed) and noted it is outside the model | §2 "Output lock contract", §6 (d), `.qnt` top comment, production handoff 1 |
| PRRT_kwDOVqFd6869BW8D (CodeRabbit, `ops/s` tolerance) | Valid | Test assignee scope; not changed in this revision | - |
| PRRT_kwDOVqFd6869BW8F (CodeRabbit, python3 and jq) | Valid | Added upfront python3 and jq checks and documented required commands | `check-console-reporter-qnt.sh`, §6 |
| PRRT_kwDOVqFd6869BW8H (CodeRabbit, JVM locale) | Valid | Pinned en-US locale (including FORMAT category) in both `java` invocations | `derive-console-reporter-examples.sh`, §2 "Deriving example outputs" |

One additional difference outside the threads was found: upstream `ScheduledReporter.stop()` performs one final `report()` if already started. Added a row to §2 "Differences from upstream"; out of scope for this PR and tracked in #364.

After updating `.qnt`, re-verified owner checklist (a) to (d) (`docs/design/issue-299/check-console-reporter-qnt.sh`, Quint 0.32.0, 2026-11-28):

- (0) `quint typecheck` passed, `quint test` 36 passing, `quint run --invariant=invariant` (20 steps, 10,000 samples, seed 0x2a) 0 violations.
- (a) All 13 mutations violated their target invariant (unchanged).
- (a') Both stop-lock guard mutations violated no state invariants (reachable by swapping two steps), and both failed their dedicated runs.
- (b) All 14 action counts matched the prior run (actions unchanged).
- (c) Added `flush` to `writerLock` and `takeTheOutput`/`finishPrinting` rows in the correspondence table; rest unchanged.
- (d) Added writer callback re-entry (rule 2) and #364 final report to blind spots.
- `scripts/quint-check-specs.sh` also passed.
