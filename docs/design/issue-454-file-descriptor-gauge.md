# #454 Public file descriptor gauge values and manual reporting errors

English | [日本語](./issue-454-file-descriptor-gauge.ja.md)

Update `FileDescriptorGauge::value()` so callers receive exact integer counts for open and max file descriptors and can distinguish read failures via `Result`. Update `MetricsKit::report_metrics()` so it returns an error to the caller if reading a file descriptor gauge fails during reporting. The first change satisfies #353 and the public gauge part of #338; the second satisfies the reporting part of #338. Test both independently. [#454](https://github.com/fraktor-io/fraktor-rs/issues/454) | [#353](https://github.com/fraktor-io/fraktor-rs/issues/353) | [Decision on #338](https://github.com/fraktor-io/fraktor-rs/issues/338#issuecomment-7234004713)

**The manual reporting error scope is fixed.** Per the owner's 2026-11-30 decision (answered and relayed via Orca), manual reporting returns errors only for gauge read failures. Writer `write` and `flush` failures continue to be suppressed from the caller. Direct `ConsoleReporter::report` still returns writer failures. This matches Pekko, where manual reporting propagates gauge exceptions while Java `PrintStream` records ordinary `IOException` internally. [MetricsKit.scala](https://github.com/apache/pekko/blob/v2.0.0/testkit/src/test/scala/org/apache/pekko/testkit/metrics/MetricsKit.scala#L96-L111) | [PrintStream](https://docs.oracle.com/en/java/javase/25/docs/api/java.base/java/io/PrintStream.html)

## Baseline reproduction and upstream behavior

The Rust baseline is `bf10297f898268bb2f68f97a158f8404e79cfd51`, Pekko is v2.0.0 (`9fbd2283`), and Dropwizard is Pekko's dependency version 4.2.40. The table below compares calling the public gauge, direct reporter, and manual reporting separately. Non-Unix behavior was tested on macOS by injecting missing reader functions in Rust and passing a bean without the Unix interface on the JVM.

| Input / entry point | Baseline Rust | Upstream |
|---|---|---|
| macOS child process soft limit `9223372036854775807`; direct `max` read | `f64` `9223372036854775808` (bit pattern `0x43e0000000000000`) | `Long` `9223372036854775807` from a bean returning the same value |
| Console report of the same limit | Decimal `9223372036854775807` | Same integer |
| Non-Unix equivalent; direct reads of `open`, `max`, `ratio` | `f64::NAN` for all three | `ClassCastException` for `open` and `max`; `Double` `NaN` for `ratio` |
| Non-Unix equivalent; report all three metrics | Direct report writes through the `max` key and returns `Err(Unsupported)`. Manual report stops at the same position and returns `()` | Running reporter throws at the same position. Manual `reportMetrics` propagates it to the caller |
| Normal reads; only the writer fails | Direct report returns `BrokenPipe` on `write` and `TimedOut` on `flush`. Manual report returns `()` for both | `PrintStream` does not throw ordinary `write` or `flush` `IOException` to the caller |

Pekko invokes the `open` and `max` getters through method handles against `UnixOperatingSystemMXBean`. Dropwizard's `ratio` detects a non-Unix bean and returns `NaN`. On a Unix bean, it calls the getters directly in order, so their exceptions reach the caller. A zero denominator is converted to `NaN` by `RatioGauge` itself. [Pekko gauge](https://github.com/apache/pekko/blob/v2.0.0/testkit/src/test/scala/org/apache/pekko/testkit/metrics/FileDescriptorMetricSet.scala#L34-L64) | [Dropwizard OS check](https://github.com/dropwizard/metrics/blob/v4.2.40/metrics-jvm/src/main/java/com/codahale/metrics/jvm/FileDescriptorRatioGauge.java#L41-L48) | [Denominator handling](https://github.com/dropwizard/metrics/blob/v4.2.40/metrics-core/src/main/java/com/codahale/metrics/RatioGauge.java#L41-L48)

## Public gauge contract

`FileDescriptorValue`, added in PR #528, separates integer and floating-point success values. Callers can inspect values from either the existing fixed array or a registered gauge without parsing the key name. Re-export it from `fraktor_testkit::metrics_kit` alongside the gauge.

```rust
pub enum FileDescriptorValue {
    Open(u64),
    Max(u64),
    Ratio(f64),
}

// FileDescriptorGauge
pub fn value(&self) -> std::io::Result<FileDescriptorValue>;

// MetricsKit
pub fn report_metrics(&self) -> std::io::Result<()>;
```

`FileDescriptorMetricSet::gauges() -> [(&'static str, FileDescriptorGauge); 3]` returns handles with the existing names and order (`file-descriptors.open`, `.max`, `.ratio`). `measure_file_descriptors` registers all three keys together and returns `Result<(), MetricsError>`. Registration succeeds on non-Unix platforms too, because reads happen later. Callers can invoke the same `value` method through `registered_metrics()` (`BTreeMap<String, Metric>`) and `Metric::FileDescriptorGauge(FileDescriptorGauge)`. Existing variants of public enums `Metric` and `MetricsError` are unchanged, so exhaustive `match` expressions on them stay valid, and no new public error type is needed. [Gauge array](../../crates/actor-testkit/bundle/src/metrics_kit/file_descriptor/file_descriptor_metric_set.rs) | [Registration and manual reporting](../../crates/actor-testkit/bundle/src/metrics_kit/metrics_kit_impl.rs)

| OS and read outcome | `open` or `max` | `ratio` |
|---|---|---|
| Unix, both reads succeed | Returns the exact `u64` (`0` is also a valid success value) | Floating-point quotient when max is positive; `Ok(Ratio(NaN))` when max is `0` |
| Unsupported platform | `Err(Unsupported)` | `Ok(Ratio(NaN))` |
| Unix, actual read fails | Returns that `io::Error` when reading the requested value fails | Reads `open` then `max` as needed and returns the first read error |

Platform detection happens at the OS boundary. If an actual Unix getter returns an `Unsupported`-kind error, treat it as a read failure. Check for a zero denominator only after both reads succeed. Convert integers to `f64` only when computing `ratio`. Read `max` from the `getrlimit` soft limit as `u64` without converting unlimited to a negative number. Keep the current directory search order for `open` and the subtraction of one descriptor for enumeration. If neither directory can be opened, return the last open error; if iterating entries in the chosen directory fails, return that error. On `getrlimit` failure, capture the immediate OS error. [Current reader](../../crates/actor-testkit/bundle/src/metrics_kit/file_descriptor_gauge.rs)

## Output boundaries and error propagation during reporting

At the baseline, `report_snapshot` collapsed the direct report result to `bool` via `is_ok()`, and manual `report_metrics` discarded that value. From PR #528 onward, `report_once` and `report_snapshot` return `ReportFailure` on failure, recording at the point of failure whether reporting stopped during gauge read, `write`, `flush`, or formatting. Each entry point behaves as shown below. Guessing the source from `ErrorKind::Unsupported` or an error string would misclassify a write failure as a gauge read failure. [Current kit](../../crates/actor-testkit/bundle/src/metrics_kit/metrics_kit_impl.rs) | [Console output](../../crates/actor-testkit/bundle/src/metrics_kit/console_reporter.rs)

`ReportFailure` carries `ReportErrorSource` (identifying where reporting failed) and the original `io::Error`. `render` borrows the snapshot. Output order is determined by index, and the error for a failed entry is taken once from `Mutex<Option<io::Error>>`. Direct reporting moves and returns the original error for read, `write`, and `flush` failures; manual reporting moves and returns only read errors. This preserves the raw OS error code and any concrete error type inspectable via `io::Error::get_ref()`, which rebuilding from kind and message would lose.

| Entry point | Gauge read failure | `write` / `flush` failure | Success |
|---|---|---|---|
| `ConsoleReporter::report` | `Err` in `io::Result` (`Unsupported` for non-Unix `open`/`max`) | Returns the original `io::Error` | `Ok(())` |
| `MetricsKit::report_metrics` | `Err`, preserving source info for real Unix errors | `Ok(())`; output for that run stops at the first failing position | `Ok(())`; with no reporter, performs neither reads nor output |
| `MetricsKit::report_and_clear_metrics` | Restores extracted metrics | Same restoration | From #534 onward, clears all entries present when acquiring the clear registry lock |
| Scheduled reporting | Ends the cycle and retries on the next interval | Same, advances to the next interval | Continues on the normal interval |

Public direct reporting still returns `io::Result<()>`, and Unix `open`/`max` failures that previously collapsed to `None` and then `Unsupported` now surface the real OS error. When reporting `ratio` alone on Unix, a real read failure returns `Err`, while an unsupported platform or zero denominator prints `NaN` and succeeds. Other existing formatting failures return their existing error in direct reporting and `Ok(())` in manual reporting. Manual reporting preserves registered entries on every path.

The pre-output snapshot holds the FD kind and the single read value or error. The kind is still required for the section header on failure. Returning an error while collecting values would omit the header and key that must already have been printed. Write sections in the existing order and keys in UTF-16 order, taking the read result immediately after writing the key line. On failure, skip the value line, subsequent lines, and the final `flush`. If the writer fails earlier, that write failure stops the report first. Bytes already written remain in the output, so a retry can emit the same line twice. Pekko calls the getter after writing the key, whereas Rust reads before output; upstream parity is checked against the emitted bytes and failure position for fixed inputs. [Pekko output order](https://github.com/apache/pekko/blob/v2.0.0/testkit/src/test/scala/org/apache/pekko/testkit/metrics/reporter/PekkoConsoleReporter.scala#L62-L87)

Clearing uses the raw success/failure outcome before converting the error to the manual-reporting `Ok`/`Err` contract. On failure, existing `restore_metrics` restores the original metrics while giving precedence to any new metric registered under the same key during reporting. Scheduled reporting also receives the internal result and does not terminate its thread on a single failure. PR #528 did not change lock ordering, stop/join steps, or concurrent registration handling. PR #534 later changed the clear scope on success; see [MetricsKit design](issue-183-metrics-kit.md#handling-report-failures). [Dropwizard scheduled execution](https://github.com/dropwizard/metrics/blob/v4.2.40/metrics-core/src/main/java/com/codahale/metrics/ScheduledReporter.java#L203-L210)

## Existing callers and migration notes

At the baseline, the only internal caller of FD `value()` is the `ratio` branch of the reporting reader. Share one reading contract between the public gauge and reporting to avoid recursion and double reads. Within the crate, manual `report_metrics` is called five times in `metrics_kit_edge_case_test.rs` and once in `metrics_kit_spec.rs`, all as statements; assert `Ok` on the returned `Result` in happy-path tests. External code that assigned or computed with `f64` must unwrap `value()?` and match on the enum variant. Trailing expressions, callbacks, and function pointers that previously expected `()` must also be updated, and discarding the `Result` as a statement triggers `unused_must_use`.

Migration steps for the public gauge and manual reporting were originally published in `docs/migration.md` (removed in #2141).

## PR #528 regression conditions

The clear scope on successful reporting was later changed in PR #534. For current conditions, see [MetricsKit design](issue-183-metrics-kit.md#handling-report-failures).

| Independent input | Externally observed result |
|---|---|
| `open = 2^53 + 1`, `max = 2^63 - 1` via both the array and registered `Metric` | Original keys match typed variants; values equal the exact integer literals, and direct reporting emits the same decimal strings |
| Non-Unix equivalent: `open` only, `max` only, `ratio` only, and all 3 in separate trials | Registration succeeds. Public `open`/`max` return `Err(Unsupported)`. Standalone `ratio` succeeds with `is_nan() == true`, and direct report outputs `NaN` and succeeds. Reporting all 3 returns `Err(Unsupported)` right after the `max` key for both direct and manual reporting, with no trailing lines |
| Unix normal `42/1024` and `42/0` | First returns `Ratio(0.041015625)`. Second returns `Ok(Max(0))` for standalone `max` and `Ok(Ratio(NaN))` with `is_nan() == true` for standalone `ratio` |
| Unix standalone `ratio`: `open` fails with `Unsupported`, `max` provider returns `0` | Public value returns the original `open` `Err`. Call log is `[open]` only; does not proceed to read `max` or check for zero denominator. Tested independently from non-Unix `ratio` (which returns `Ok(Ratio(NaN))`) |
| Unix standalone `ratio`: `open` is `42`, `max` fails with `Unsupported` | Public value returns the original `max` `Err`. Call log is `[open, max]`, one call each. Also test both the `open` failure above and this `max` failure via direct reporting of `ratio` alone: each outputs through the `ratio` header and key newline, omits value and trailing lines, and performs `0` flushes |
| Unix: `max` succeeds, `open` read fails; report all 3 | Outputs `max` value and `open` key line, then returns the read error. The healthy integer remains readable via the public gauge |
| Normal writer; only FD read fails | Both direct and manual reporting return the read error. Output stops after the key line, `flush` count is `0`, and manual reporting keeps all 3 registered entries |
| Normal FD; only writer `write` fails | Direct returns the original `write` error; manual returns `Ok(())`. Pre-failure bytes remain and `flush` count is `0` |
| Normal FD; writer writes the full body and only `flush` fails | Direct returns the original `flush` error; manual returns `Ok(())`. Full body remains and `flush` count is `1` |
| Mixed condition: failing gauge's key text is written, and the `write` for the following newline fails on its first byte | Direct returns the original `write` error; manual returns `Ok(())`. Output ends with the key text without a newline; the saved read error is never reached and `flush` count is `0` |
| Normal writer; only existing timer formatting fails with `InvalidInput` | Set `ops = 0` in `timed_with_known_ops` and report from inside the running timer callback so negative elapsed time converts the mean to `i64::MIN`. Direct stops after the `ops/s` line with `InvalidInput`, omits `avg`, and performs `0` flushes. Manual returns `Ok(())` |
| No reporter | Manual returns `Ok(())` with `0` outputs and `0` reads |
| `clear` success, and read / `write` / `flush` / formatting failures in separate trials | Success removes the extracted entries. Each failure restores non-conflicting old keys and values. Register a different value under the same key from another thread after taking the snapshot, and verify that both the new value and other restored old keys are readable afterward. For the formatting trial, call `report_and_clear_metrics` while the timer above is running |
| Scheduled reporting fails on its first cycle (read, `write`, `flush`, formatting separately) and succeeds on the next | Synchronize to confirm reaching the failure point, then observe the next cycle's body tail and successful `flush`. In the formatting case, stop the timer after the first failure so the next cycle passes. No further output appears after shutdown completes |

In the three read / `write` / `flush` trials and the mixed-condition trial, construct distinct concrete error types per source while giving all of them `ErrorKind::Unsupported` and the exact same display text. Invoke each entry point in a fresh trial, downcast the returned `Err`, and verify both the concrete source type and its identifier from the table. In raw OS error trials, check that `raw_os_error()` matches the injected error number. Verify source selection and preservation of original error details separately.

Existing R6 and R7 test readings passed to `render`, and R6w tests direct reporting. Public gauge precision/failure and manual reporting error propagation each need dedicated tests. Isolate fixed inputs per test so results never depend on the host soft limit or file descriptors opened by other running threads. [Existing render tests](../../crates/actor-testkit/bundle/src/metrics_kit/console_reporter_test.rs) | [Existing output tests](../../crates/actor-testkit/bundle/tests/console_reporter_output_test.rs)
