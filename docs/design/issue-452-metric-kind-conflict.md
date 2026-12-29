# #452 Construct the requested metric on MetricsKit kind conflict

English | [日本語](./issue-452-metric-kind-conflict.ja.md)

## 1. Current state

The target is `crates/actor-testkit/bundle/src/metrics_kit/` at main commit `e3baaaf`. Two divergences come from the same branch that builds a conflict error after checking only the registered kind.

- **#352**: `MetricsKit::hdr_histogram` (`metrics_kit_value.rs:298-306`) derives `child("hdr-histogram")` from the base key and returns at line 302 when the registered entry has a different kind. Execution never reaches `HdrHistogram::new` at line 304, so `InvalidArgument` from `hdr_histogram.rs:47-53` is hidden even when significant digits is 6.
- **#423**: `metrics_kit_value.rs:250,270,302` all pass the registered value to `kind_conflict`. Lines 121-134 put that value's `kind_name` into `existing`, and `metrics_error.rs:52-53` formats `existing` as `Was`. For example, requesting a timer on a key registered as a gauge reports `Was [AveragingGauge]`.

## 2. Upstream contract

The Pekko v2.0.0 reference is `testkit/src/test/scala/org/apache/pekko/testkit/metrics/`. The requested-side construction expressions are in `MetricsKitOps.scala:38,46-47,59-66`; only histogram appends `hdr-histogram`.

`getOrRegister` (`MetricsKit.scala:165-175`) takes `metric` by name. When the existing entry matches the requested type, line 168 returns the existing value. When the kinds differ, lines 170-172 build the conflict exception and evaluate `metric.getClass.getSimpleName` for `Was`. For a histogram request, this evaluates the inner `Histogram` constructor (`HdrHistogram.scala:28-34`), so a construction failure reaches the caller first. When construction succeeds, `Was` is the constructed value's class name and `expected` is the class name from the requested type's `ClassTag`. Only line 173 (empty key) inserts into the registry.

`MetricsKitSpec.scala:46-60,63-74` test normal timer, gauge, and histogram use, and lines 76-85 test exceeding the upper bound on a post-registration update. The spec has no case asserting the error order or exact message on a kind conflict. The two RED cases below derive their expectations from the registration implementation above.

## 3. Target design

In `MetricsKit::average_gauge`, `timed_with_known_ops`, and `hdr_histogram`, hold the existing `MetricsKitShared.registry` lock and follow this order:

| Registry key state | Requested-side construction | Return value and registry effect |
|---|---|---|
| Same kind | Skipped | Clone and use the registered handle. Do not validate new histogram arguments |
| Empty | Once | Register and use the constructed value as before. Return any construction error unchanged, leaving the key empty |
| Different kind | Once | Return any construction error unchanged. On success, return a conflict error carrying the registered key, existing kind, and requested kind. Preserve the registered value in both cases |

In the different-kind branch, convert the result of `AveragingGauge::new()`, `KnownOpsInTimespanTimer::new(ops)`, or `HdrHistogram::new(highest_trackable_value, number_of_significant_value_digits, unit)?` into the corresponding `Metric` variant. Pass the registered key, the registered value, the constructed candidate, and the requested type name to private `kind_conflict`. Because each of the three methods builds a fixed concrete type, `kind_name(candidate)` matches the requested type name; verify this with `debug_assert_eq!`. For histograms, `key` is the derived key used for lookup. For timers, return the conflict before creating `StopOnDrop` and before invoking the caller's `run` closure.

**Public API and formatting.** `MetricsError::KindConflict { key, existing, requested }` keeps its public field names, types, and meanings: `existing` is the registered kind and `requested` is the requested kind. `Display` uses `requested` for both `Was` and `expected`. For the three fixed types, this matches upstream's constructed result, and direct user construction of the variant formats the same way.

Following the ownership policy in #234, the candidate stays owned by a local variable of the call. Diagnostics need only a borrow and a static kind name; never insert the candidate into the registry or clone it for sharing. Add no `Arc` or lock for conflict handling.

## 4. Handoff

**For the test author.** In `metrics_kit_edge_case_test.rs`, use base key `MetricKey::from_string("latency")`, register `average_gauge` on its child `latency.hdr-histogram`, and add `3`. Write the two cases below independently. In both cases, assert that the child key remains the only registered key after the conflict, and that fetching the gauge again and adding `5` yields an average of `4` from the original handle.

| Issue | Request on base key | RED expectation |
|---|---|---|
| #352 | `hdr_histogram(&key, 1000, 6, "ms")` | `MetricsError::InvalidArgument` with reason `number_of_significant_value_digits must be between 0 and 5: 6` |
| #423 | `hdr_histogram(&key, 1000, 2, "ms")` | Match named fields `MetricsError::KindConflict { ref key, existing: "AveragingGauge", requested: "HdrHistogram" }` with key `latency.hdr-histogram`, and full text `Key: [latency.hdr-histogram] is already for different kind of metric! Was [HdrHistogram], expected [HdrHistogram]` |

These two cases verify invariant I2 from the prior design: a conflicting request returns a construction error if construction fails and a conflict error if it succeeds, keeping the existing registration in both cases. Also add exact-string assertions to the two existing cases in the same file:

- Lines 162-181 (timer request): `Key: [metrics-kit.conflict] is already for different kind of metric! Was [KnownOpsInTimespanTimer], expected [KnownOpsInTimespanTimer]`. Keep checking that the closure did not run and that the original gauge still shares state.
- Lines 185-196 (gauge request): `Key: [metrics-kit.hist.hdr-histogram] is already for different kind of metric! Was [AveragingGauge], expected [AveragingGauge]`.

Keep lines 200-213 (same-kind re-fetch) as a regression check verifying that invalid arguments still reuse the initial unit and count.

**For muse.** Apply the same evaluation order to all three different-kind branches. Construct the concrete value with the same arguments as the empty-key branch, propagate failure with `?`, and then call `kind_conflict`. Keep `existing: kind_name(existing)` and pass `requested` to both `Was` and `expected` in `Display`. Bulk registration of the file descriptor metric set uses a separate path.

## 5. Differences list

Line 53 (#352, error order) and line 93 (#423, `Was`) in `docs/pekko-differences.md` are both `open` at design time. After the production fix lands and each RED case passes, reference #452 on both entries and mark them `closed`. #452 is the parent tracking issue for these two entries; do not add a separate difference entry for it.

## 6. Deferred items

During verification of the production fix, record the Rust-specific conflict cases as supplemental regression checks. In the porting ledger, `MetricsKitSpec` corresponds to the five upstream cases, so keep `total / ported / passing` at `5 / 5 / 5`.
