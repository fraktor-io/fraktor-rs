# Bundle 2: Reactive Streams TCK (24 files) rule counts and draft ledger (#1945)

English | [日本語](bundle2-tck-rules.ja.md)

- Upstream reference: Apache Pekko `v2.0.0` (`9fbd2283b1`, with `reactiveStreamsVersion = "1.0.4"` in `project/Dependencies.scala`)
- TCK reference: 4 files under `tck/src/main/java/org/reactivestreams/tck/` in `reactive-streams/reactive-streams-jvm` tag `v1.0.4` (commit `944163a4b2477a2bebaaada86b0ba910b6302f2f`).
- Counting method: Mechanically extracted every `public void <name>(...)` method following an uncommented `@Test` annotation (including `@Override @Test`) in each Java verification class, then aggregated by prefix (`required_`, `stochastic_`, `optional_`, `untested_`, and other) and rule section (`spec1xx` for Rule 1.x, `spec2xx` for Rule 2.x, `spec3xx` for Rule 3.x). This document does not decide whether to exclude any case.

## 2.1 `@Test` counts by `reactive-streams-tck` 1.0.4 verification class

| Verification class (v1.0.4) | `@Test` total | `required` | `stochastic` | `optional` | `untested` (skipped) | Other | Rule 1.x | Rule 2.x | Rule 3.x | Other rules | Matching files in Pekko (24) | Weighted total |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| `PublisherVerification.java` | 38 | 22 | 1 | 8 | 7 | 0 | 20 | 0 | 14 | 4 | 15 | 570 |
| `SubscriberBlackboxVerification.java` | 26 | 11 | 0 | 0 | 15 | 0 | 0 | 19 | 7 | 0 | 4 | 104 |
| `SubscriberWhiteboxVerification.java` | 27 | 14 | 0 | 0 | 13 | 0 | 0 | 19 | 7 | 1 | 1 | 27 |
| `IdentityProcessorVerification.java` | 68 | 38 | 1 | 8 | 20 | 1 | 21 | 19 | 21 | 7 | 4 | 272 |
| **Total** | - | - | - | - | - | - | - | - | - | - | **24** | **973** |

(Breakdown of the 973 weighted total: 715 prefix-selected tests [563 mandatory: 540 `required`, 19 `stochastic`, and 4 unprefixed `mustImmediatelyPassOnOnErrorEventsReceivedFromItsUpstreamToItsDownstream`; plus 152 `optional`], and 258 `untested`.)

> Note: The 715 figure counts static `@Test` annotations by test-name prefix (`required_`, `stochastic_`, `optional_`, plus 1 unprefixed method), not the number of tests that actually execute at runtime. TCK 1.0.4's `activePublisherTest` skips tests via `SkipException` when the requested element count exceeds a Publisher's `maxElementsFromPublisher()`, and skips tests requiring `onComplete` when `maxElementsFromPublisher()` returns `Long.MAX_VALUE` (for example, when `maxElementsFromPublisher()` is 0, `required_spec101_...` requesting 5 elements is skipped). `optional_` checks may also be skipped at runtime depending on implementation support.

## 2.2 Check counts, basis, and alternatives by rule number

Each row's "Weighted total" equals `PublisherVerification * 15 + SubscriberBlackboxVerification * 4 + SubscriberWhiteboxVerification * 1 + IdentityProcessorVerification * 4` (973 total across all rows).

| Rule | Pub (x15) | SubBB (x4) | SubWB (x1) | IdProc (x4) | Weighted total | Basis (v1.0.4 `@Test` prefix breakdown) | Alternative (Quint invariant / Rust test) |
|---|---:|---:|---:|---:|---:|---|---|
| `spec101` | 1 | 0 | 0 | 1 | 19 | Pub, IdProc: 1 `required` each (`subscriptionRequestMustResultInTheCorrectNumberOfProducedElements`) | Quint `boundary_demand.qnt`: `emittedNeverExceedsDemand` + `rs_publisher_rules_test.rs` (emit exact requested count) |
| `spec102` | 1 | 0 | 0 | 1 | 19 | Pub, IdProc: 1 `required` each (`maySignalLessThanRequestedAndTerminateSubscription`) | Quint `boundary_demand.qnt`: `emittedNeverExceedsDemand` + `rs_publisher_rules_test.rs` (early completion with fewer than requested) |
| `spec103` | 1 | 0 | 0 | 1 | 19 | Pub, IdProc: 1 `stochastic` each (`mustSignalOnMethodsSequentially`) | Quint `boundary_demand.qnt`: `signalsAreSequential` + `rs_publisher_rules_test.rs` (no concurrent signal delivery) |
| `spec104` | 1 | 0 | 0 | 2 | 23 | Pub: 1 `optional`; IdProc: 1 `optional` + 1 `required` (`mustCallOnErrorOnAllItsSubscribersIfItEncountersANonRecoverableError`) | Quint `boundary_demand.qnt`: `failureSignalsOnError` + `rs_publisher_rules_test.rs` / `rs_processor_rules_test.rs` (`onError` to all subscribers) |
| `spec105` | 2 | 0 | 0 | 2 | 38 | Pub, IdProc: 1 `required` + 1 `optional` each (`onComplete` for finite and empty streams) | Quint `boundary_demand.qnt`: `finiteStreamTerminates` + `rs_publisher_rules_test.rs` (finite and empty stream completion) |
| `spec106` | 1 | 0 | 0 | 1 | 19 | Pub, IdProc: 1 `untested` each (subscription treated as cancelled after termination) | Quint `boundary_demand.qnt`: `terminalCancelsSubscription` (also `untested` in TCK) |
| `spec107` | 2 | 0 | 0 | 2 | 38 | Pub, IdProc: 1 `required` (after `onComplete`) + 1 `untested` (after `onError`) each | Quint `boundary_demand.qnt`: `noSignalAfterTerminal` + `rs_publisher_rules_test.rs` (no signals after terminal signal) |
| `spec108` | 1 | 0 | 0 | 1 | 19 | Pub, IdProc: 1 `untested` each (suppress terminal signals on cancelled subscriptions) | Quint `boundary_demand.qnt`: `cancelledStopsSignals` (also `untested` in TCK) |
| `spec109` | 4 | 0 | 0 | 4 | 76 | Pub, IdProc: 3 `required` (reject null, issue `onSubscribe`, signal `onError` on rejection) + 1 `untested` (do not throw non-fatal exceptions) each | Rust type system forbids null + `rs_publisher_rules_test.rs` (issue `onSubscribe`, signal `onError` on rejected subscription) |
| `spec110` | 1 | 0 | 0 | 1 | 19 | Pub, IdProc: 1 `untested` each (reject duplicate subscription by the same subscriber) | Quint `boundary_demand.qnt`: `duplicateSubscribeRejected` (also `untested` in TCK) |
| `spec111` | 5 | 0 | 0 | 5 | 95 | Pub, IdProc: 5 `optional` each (multiple subscriptions and multicast consistency) | `rs_publisher_rules_test.rs` (independent multiple subscriptions and consistent element order on fanout stages) |
| `spec201` | 0 | 1 | 1 | 1 | 9 | SubBB, SubWB, IdProc: 1 `required` each (`mustSignalDemandViaSubscriptionRequest`) | Quint `boundary_demand.qnt`: `subscriberRequestsDemand` + `rs_subscriber_rules_test.rs` (initial demand request) |
| `spec202` | 0 | 1 | 1 | 1 | 9 | SubBB, SubWB, IdProc: 1 `untested` each (async dispatch recommendation) | Async boundary test on `GraphInterpreter` (also `untested` in TCK) |
| `spec203` | 0 | 2 | 2 | 2 | 18 | SubBB, SubWB, IdProc: 2 `required` each (forbid Subscription/Publisher calls inside `onComplete` / `onError`) | Quint `boundary_demand.qnt`: `noCallbackInTerminal` + `rs_subscriber_rules_test.rs` |
| `spec204` | 0 | 1 | 1 | 1 | 9 | SubBB, SubWB, IdProc: 1 `untested` each (treat subscription as cancelled after termination) | Quint `boundary_demand.qnt`: `terminalReleasesSubscription` (also `untested` in TCK) |
| `spec205` | 0 | 1 | 1 | 1 | 9 | SubBB, SubWB, IdProc: 1 `required` each (immediate `cancel` on duplicate `onSubscribe`) | Quint `boundary_demand.qnt`: `duplicateSubscribeCancels` + `rs_subscriber_rules_test.rs` |
| `spec206` | 0 | 1 | 1 | 1 | 9 | SubBB, SubWB, IdProc: 1 `untested` each (`cancel` on invalidation) | Drop and termination cancellation check in `rs_subscriber_rules_test.rs` (also `untested` in TCK) |
| `spec207` | 0 | 1 | 1 | 1 | 9 | SubBB, SubWB, IdProc: 1 `untested` each (synchronize `Subscription` calls) | Rust ownership, `Send`/`Sync`, and single-island serialization in `GraphInterpreter` (also `untested` in TCK) |
| `spec208` | 0 | 1 | 1 | 1 | 9 | SubBB: 1 `untested`; SubWB, IdProc: 1 `required` each (tolerate in-flight `onNext` after `cancel`) | Quint `boundary_demand.qnt`: `cancelToleratesInFlightNext` + `rs_subscriber_rules_test.rs` |
| `spec209` | 0 | 2 | 2 | 2 | 18 | SubBB, SubWB, IdProc: 2 `required` each (accept `onComplete` with or without prior `request`) | `rs_subscriber_rules_test.rs` (normal `onComplete` before and after `request`) |
| `spec210` | 0 | 2 | 2 | 2 | 18 | SubBB, SubWB, IdProc: 2 `required` each (accept `onError` with or without prior `request`) | `rs_subscriber_rules_test.rs` (normal `onError` handling before and after `request`) |
| `spec211` | 0 | 1 | 1 | 1 | 9 | SubBB, SubWB, IdProc: 1 `untested` each (happens-before guarantee) | Rust channel and `Mutex` happens-before guarantees (also `untested` in TCK) |
| `spec212` | 0 | 1 | 1 | 1 | 9 | SubBB, SubWB, IdProc: 1 `untested` each (forbid calling `onSubscribe` twice on the same object) | Quint `boundary_demand.qnt`: `singleOnSubscribe` (also `untested` in TCK) |
| `spec213` | 0 | 4 | 4 | 4 | 36 | SubBB, SubWB, IdProc: 3 `required` (NPE on null `onSubscribe` / `onNext` / `onError` arguments) + 1 `untested` (forbid exceptions inside signals) each | Rust type system forbids null at compile time + `rs_subscriber_rules_test.rs` (signal handlers do not panic) |
| `spec301` | 0 | 1 | 1 | 1 | 9 | SubBB, SubWB, IdProc: 1 `untested` each (forbid calling outside Subscriber context) | Rust ownership encapsulates `Subscription` inside the Subscriber (also `untested` in TCK) |
| `spec302` | 1 | 0 | 0 | 1 | 19 | Pub, IdProc: 1 `required` each (allow synchronous `request` from `onNext` / `onSubscribe`) | `rs_subscription_rules_test.rs` (reentrant synchronous `request` inside callbacks) |
| `spec303` | 1 | 0 | 0 | 1 | 19 | Pub, IdProc: 1 `required` each (forbid unbounded recursion) | Quint `boundary_demand.qnt`: `boundedSyncRecursion` + `rs_subscription_rules_test.rs` (trampoline / recursion limit) |
| `spec304` | 1 | 0 | 0 | 1 | 19 | Pub, IdProc: 1 `untested` each (forbid heavy synchronous work inside `request`) | `GraphInterpreter` boundary design (also `untested` in TCK) |
| `spec305` | 1 | 0 | 0 | 1 | 19 | Pub, IdProc: 1 `untested` each (forbid heavy synchronous work inside `cancel`) | `GraphInterpreter` boundary design (also `untested` in TCK) |
| `spec306` | 1 | 0 | 0 | 1 | 19 | Pub, IdProc: 1 `required` each (`request` after `cancel` is a no-op) | Quint `boundary_demand.qnt`: `requestAfterCancelIsNoop` + `rs_subscription_rules_test.rs` |
| `spec307` | 1 | 0 | 0 | 1 | 19 | Pub, IdProc: 1 `required` each (`cancel` is idempotent) | Quint `boundary_demand.qnt`: `cancelIsIdempotent` + `rs_subscription_rules_test.rs` |
| `spec308` | 0 | 1 | 1 | 1 | 9 | SubBB: 1 `untested`; SubWB, IdProc: 1 `required` each (register positive demand) | Quint `boundary_demand.qnt`: `positiveDemandAccumulates` + `rs_subscription_rules_test.rs` |
| `spec309` | 3 | 0 | 0 | 3 | 57 | Pub, IdProc: 2 `required` (`IllegalArgumentException` on zero or negative demand) + 1 `optional` (message) each | Quint `boundary_demand.qnt`: `nonPositiveDemandErrors` + `rs_subscription_rules_test.rs` (`onError` for `n <= 0`) |
| `spec310` | 0 | 1 | 1 | 1 | 9 | SubBB, SubWB, IdProc: 1 `untested` each (allow synchronous `onNext` inside `request`) | `rs_subscription_rules_test.rs` (synchronous emission path allowed, also `untested` in TCK) |
| `spec311` | 0 | 1 | 1 | 1 | 9 | SubBB, SubWB, IdProc: 1 `untested` each (allow synchronous terminal signal inside `request`) | `rs_subscription_rules_test.rs` (synchronous termination path allowed, also `untested` in TCK) |
| `spec312` | 1 | 0 | 0 | 1 | 19 | Pub, IdProc: 1 `required` each (stop emitting after `cancel`) | Quint `boundary_demand.qnt`: `cancelledStopsSignals` + `rs_subscription_rules_test.rs` |
| `spec313` | 1 | 0 | 0 | 1 | 19 | Pub, IdProc: 1 `required` each (release Subscriber reference after `cancel`) | `rs_subscription_rules_test.rs` (verify reference release via `Weak::upgrade().is_none()`) |
| `spec314` | 0 | 1 | 1 | 1 | 9 | SubBB, SubWB, IdProc: 1 `untested` each (allow shutdown when no other subscribers remain) | `rs_subscription_rules_test.rs` (shutdown after last subscriber cancels, also `untested` in TCK) |
| `spec315` | 0 | 1 | 1 | 1 | 9 | SubBB, SubWB, IdProc: 1 `untested` each (`cancel` does not throw and signals `onError` if needed) | `rs_subscription_rules_test.rs` (verify `cancel` does not panic, also `untested` in TCK) |
| `spec316` | 0 | 1 | 1 | 1 | 9 | SubBB, SubWB, IdProc: 1 `untested` each (`request` does not throw and signals `onError` if needed) | `rs_subscription_rules_test.rs` (verify `request` does not panic, also `untested` in TCK) |
| `spec317` | 3 | 0 | 0 | 3 | 57 | Pub, IdProc: 3 `required` each (single and accumulated demand up to `Long.MAX_VALUE` and saturation) | Quint `boundary_demand.qnt`: `demandSaturatesAtMax` + `rs_subscription_rules_test.rs` (`i64::MAX` / `u64::MAX` saturation) |
| Other (test validation and Processor-specific) | 4 | 0 | 1 | 7 | 89 | Pub: 4 `required` (1/3 element production, `maxElements`, recursion limit); SubWB: 1 `required` (`exerciseWhiteboxHappyPath`); IdProc: 6 `required` + 1 unprefixed (`mustImmediatelyPassOnOnErrorEventsReceivedFromItsUpstreamToItsDownstream`, `mustRequestFromUpstreamForElementsThatHaveBeenRequestedLongAgo`, and similar checks) | Quint `graph_interpreter.qnt`: `upstreamErrorPropagatesDownstream` + `rs_processor_rules_test.rs` (immediate upstream `onError` propagation, upstream propagation of prior demand, basic emission) |
| **Total** | **38** | **26** | **27** | **68** | **973** | - | - |

## 2.3 All 24 files in Pekko `stream-tests-tck`

| # | File (`stream-tests-tck/.../tck/`) | Base class | Inherited `@Test` count |
|---:|---|---|---:|
| 1 | `CancelledSinkSubscriberTest.scala` | `PekkoSubscriberBlackboxVerification` | 26 |
| 2 | `ConcatTest.scala` | `PekkoPublisherVerification` | 38 |
| 3 | `EmptyPublisherTest.scala` | `PekkoPublisherVerification` | 38 |
| 4 | `FanoutPublisherTest.scala` | `PekkoPublisherVerification` | 38 |
| 5 | `FilePublisherTest.scala` | `PekkoPublisherVerification` | 38 |
| 6 | `FlatMapConcatDoubleSubscriberTest.scala` | `PekkoSubscriberBlackboxVerification` | 26 |
| 7 | `FlatMapPrefixTest.scala` | `PekkoPublisherVerification` | 38 |
| 8 | `FlattenTest.scala` | `PekkoPublisherVerification` | 38 |
| 9 | `FoldSinkSubscriberTest.scala` | `PekkoSubscriberBlackboxVerification` | 26 |
| 10 | `ForeachSinkSubscriberTest.scala` | `PekkoSubscriberBlackboxVerification` | 26 |
| 11 | `FusableProcessorTest.scala` | `PekkoIdentityProcessorVerification` | 68 |
| 12 | `FuturePublisherTest.scala` | `PekkoPublisherVerification` | 38 |
| 13 | `GroupByTest.scala` | `PekkoPublisherVerification` | 38 |
| 14 | `InputStreamSourceTest.scala` | `PekkoPublisherVerification` | 38 |
| 15 | `IterablePublisherTest.scala` | `PekkoPublisherVerification` | 38 |
| 16 | `IterablePublisherViaJavaFlowPublisherTest.scala` | `PekkoPublisherVerification` | 38 |
| 17 | `MapTest.scala` | `PekkoIdentityProcessorVerification` | 68 |
| 18 | `MaybeSourceTest.scala` | `PekkoPublisherVerification` | 38 |
| 19 | `PrefixAndTailTest.scala` | `PekkoPublisherVerification` | 38 |
| 20 | `SingleElementSourceTest.scala` | `PekkoPublisherVerification` | 38 |
| 21 | `SinkholeSubscriberTest.scala` | `SubscriberWhiteboxVerification` | 27 |
| 22 | `SplitWhenTest.scala` | `PekkoPublisherVerification` | 38 |
| 23 | `TransformProcessorTest.scala` | `PekkoIdentityProcessorVerification` | 68 |
| 24 | `VirtualPublisherTest.scala` | `PekkoIdentityProcessorVerification` | 68 |

## 2.4 Draft ledger entries for rule-level alternatives (Quint invariants + Rust tests)

Because the final ledger format awaits owner confirmation, this section shows a draft YAML representation separating verification-class counts from per-rule mappings.

```yaml
# Draft: Reactive Streams 1.0.4 TCK rule-level alternatives (not yet in ledger/nodes.yaml)
verification_classes:
  PublisherVerification:
    pekko_file_count: 15
    tests_by_group: { rule_1x: 20, rule_2x: 0, rule_3x: 14, other: 4, total: 38 }
  SubscriberBlackboxVerification:
    pekko_file_count: 4
    tests_by_group: { rule_1x: 0, rule_2x: 19, rule_3x: 7, other: 0, total: 26 }
  SubscriberWhiteboxVerification:
    pekko_file_count: 1
    tests_by_group: { rule_1x: 0, rule_2x: 19, rule_3x: 7, other: 1, total: 27 }
  IdentityProcessorVerification:
    pekko_file_count: 4
    tests_by_group: { rule_1x: 21, rule_2x: 19, rule_3x: 21, other: 7, total: 68 }

tck_rule_alternatives:
  # --- Rule 1.x (Publisher: 15 files x 20 = 300, IdentityProcessor: 4 files x 21 = 84) ---
  - rule: spec101
    counts_by_class: { PublisherVerification: 1, IdentityProcessorVerification: 1 }
    weighted_total: 19
    quint: boundary_demand.qnt#emittedNeverExceedsDemand
    rust_test: crates/fraktor-stream-testkit/tests/rs_publisher_rules_test.rs
  - rule: spec102
    counts_by_class: { PublisherVerification: 1, IdentityProcessorVerification: 1 }
    weighted_total: 19
    quint: boundary_demand.qnt#emittedNeverExceedsDemand
    rust_test: crates/fraktor-stream-testkit/tests/rs_publisher_rules_test.rs
  - rule: spec103
    counts_by_class: { PublisherVerification: 1, IdentityProcessorVerification: 1 }
    weighted_total: 19
    quint: boundary_demand.qnt#signalsAreSequential
    rust_test: crates/fraktor-stream-testkit/tests/rs_publisher_rules_test.rs
  - rule: spec104
    counts_by_class: { PublisherVerification: 1, IdentityProcessorVerification: 2 }
    weighted_total: 23
    quint: boundary_demand.qnt#failureSignalsOnError
    rust_test: crates/fraktor-stream-testkit/tests/rs_processor_rules_test.rs
  - rule: spec105
    counts_by_class: { PublisherVerification: 2, IdentityProcessorVerification: 2 }
    weighted_total: 38
    quint: boundary_demand.qnt#finiteStreamTerminates
    rust_test: crates/fraktor-stream-testkit/tests/rs_publisher_rules_test.rs
  - rule: spec106
    counts_by_class: { PublisherVerification: 1, IdentityProcessorVerification: 1 }
    weighted_total: 19
    quint: boundary_demand.qnt#terminalCancelsSubscription
    rust_test: untested_in_tck
  - rule: spec107
    counts_by_class: { PublisherVerification: 2, IdentityProcessorVerification: 2 }
    weighted_total: 38
    quint: boundary_demand.qnt#noSignalAfterTerminal
    rust_test: crates/fraktor-stream-testkit/tests/rs_publisher_rules_test.rs
  - rule: spec108
    counts_by_class: { PublisherVerification: 1, IdentityProcessorVerification: 1 }
    weighted_total: 19
    quint: boundary_demand.qnt#cancelledStopsSignals
    rust_test: untested_in_tck
  - rule: spec109
    counts_by_class: { PublisherVerification: 4, IdentityProcessorVerification: 4 }
    weighted_total: 76
    quint: boundary_demand.qnt#subscribeIssuesOnSubscribe
    rust_test: crates/fraktor-stream-testkit/tests/rs_publisher_rules_test.rs
  - rule: spec110
    counts_by_class: { PublisherVerification: 1, IdentityProcessorVerification: 1 }
    weighted_total: 19
    quint: boundary_demand.qnt#duplicateSubscribeRejected
    rust_test: untested_in_tck
  - rule: spec111
    counts_by_class: { PublisherVerification: 5, IdentityProcessorVerification: 5 }
    weighted_total: 95
    quint: boundary_demand.qnt#multicastSubscribersIndependent
    rust_test: crates/fraktor-stream-testkit/tests/rs_publisher_rules_test.rs

  # --- Rule 2.x (SubBB: 4 x 19 = 76, SubWB: 1 x 19 = 19, IdProc: 4 x 19 = 76) ---
  - rule: spec201
    counts_by_class: { SubscriberBlackboxVerification: 1, SubscriberWhiteboxVerification: 1, IdentityProcessorVerification: 1 }
    weighted_total: 9
    quint: boundary_demand.qnt#subscriberRequestsDemand
    rust_test: crates/fraktor-stream-testkit/tests/rs_subscriber_rules_test.rs
  - rule: spec202
    counts_by_class: { SubscriberBlackboxVerification: 1, SubscriberWhiteboxVerification: 1, IdentityProcessorVerification: 1 }
    weighted_total: 9
    quint: graph_interpreter.qnt#asyncBoundaryDispatch
    rust_test: untested_in_tck
  - rule: spec203
    counts_by_class: { SubscriberBlackboxVerification: 2, SubscriberWhiteboxVerification: 2, IdentityProcessorVerification: 2 }
    weighted_total: 18
    quint: boundary_demand.qnt#noCallbackInTerminal
    rust_test: crates/fraktor-stream-testkit/tests/rs_subscriber_rules_test.rs
  - rule: spec204
    counts_by_class: { SubscriberBlackboxVerification: 1, SubscriberWhiteboxVerification: 1, IdentityProcessorVerification: 1 }
    weighted_total: 9
    quint: boundary_demand.qnt#terminalReleasesSubscription
    rust_test: untested_in_tck
  - rule: spec205
    counts_by_class: { SubscriberBlackboxVerification: 1, SubscriberWhiteboxVerification: 1, IdentityProcessorVerification: 1 }
    weighted_total: 9
    quint: boundary_demand.qnt#duplicateSubscribeCancels
    rust_test: crates/fraktor-stream-testkit/tests/rs_subscriber_rules_test.rs
  - rule: spec206
    counts_by_class: { SubscriberBlackboxVerification: 1, SubscriberWhiteboxVerification: 1, IdentityProcessorVerification: 1 }
    weighted_total: 9
    quint: boundary_demand.qnt#invalidatedSubscriberCancels
    rust_test: untested_in_tck
  - rule: spec207
    counts_by_class: { SubscriberBlackboxVerification: 1, SubscriberWhiteboxVerification: 1, IdentityProcessorVerification: 1 }
    weighted_total: 9
    quint: graph_interpreter.qnt#singleIslandSerialized
    rust_test: untested_in_tck
  - rule: spec208
    counts_by_class: { SubscriberBlackboxVerification: 1, SubscriberWhiteboxVerification: 1, IdentityProcessorVerification: 1 }
    weighted_total: 9
    quint: boundary_demand.qnt#cancelToleratesInFlightNext
    rust_test: crates/fraktor-stream-testkit/tests/rs_subscriber_rules_test.rs
  - rule: spec209
    counts_by_class: { SubscriberBlackboxVerification: 2, SubscriberWhiteboxVerification: 2, IdentityProcessorVerification: 2 }
    weighted_total: 18
    quint: boundary_demand.qnt#acceptOnCompleteWithOrWithoutDemand
    rust_test: crates/fraktor-stream-testkit/tests/rs_subscriber_rules_test.rs
  - rule: spec210
    counts_by_class: { SubscriberBlackboxVerification: 2, SubscriberWhiteboxVerification: 2, IdentityProcessorVerification: 2 }
    weighted_total: 18
    quint: boundary_demand.qnt#acceptOnErrorWithOrWithoutDemand
    rust_test: crates/fraktor-stream-testkit/tests/rs_subscriber_rules_test.rs
  - rule: spec211
    counts_by_class: { SubscriberBlackboxVerification: 1, SubscriberWhiteboxVerification: 1, IdentityProcessorVerification: 1 }
    weighted_total: 9
    quint: graph_interpreter.qnt#happensBeforePreserved
    rust_test: untested_in_tck
  - rule: spec212
    counts_by_class: { SubscriberBlackboxVerification: 1, SubscriberWhiteboxVerification: 1, IdentityProcessorVerification: 1 }
    weighted_total: 9
    quint: boundary_demand.qnt#singleOnSubscribe
    rust_test: untested_in_tck
  - rule: spec213
    counts_by_class: { SubscriberBlackboxVerification: 4, SubscriberWhiteboxVerification: 4, IdentityProcessorVerification: 4 }
    weighted_total: 36
    quint: boundary_demand.qnt#signalHandlersDoNotPanic
    rust_test: crates/fraktor-stream-testkit/tests/rs_subscriber_rules_test.rs

  # --- Rule 3.x (Pub: 15 x 14 = 210, SubBB: 4 x 7 = 28, SubWB: 1 x 7 = 7, IdProc: 4 x 21 = 84) ---
  - rule: spec301
    counts_by_class: { SubscriberBlackboxVerification: 1, SubscriberWhiteboxVerification: 1, IdentityProcessorVerification: 1 }
    weighted_total: 9
    quint: boundary_demand.qnt#subscriptionOwnedBySubscriber
    rust_test: untested_in_tck
  - rule: spec302
    counts_by_class: { PublisherVerification: 1, IdentityProcessorVerification: 1 }
    weighted_total: 19
    quint: boundary_demand.qnt#syncRequestAllowed
    rust_test: crates/fraktor-stream-testkit/tests/rs_subscription_rules_test.rs
  - rule: spec303
    counts_by_class: { PublisherVerification: 1, IdentityProcessorVerification: 1 }
    weighted_total: 19
    quint: boundary_demand.qnt#boundedSyncRecursion
    rust_test: crates/fraktor-stream-testkit/tests/rs_subscription_rules_test.rs
  - rule: spec304
    counts_by_class: { PublisherVerification: 1, IdentityProcessorVerification: 1 }
    weighted_total: 19
    quint: graph_interpreter.qnt#nonBlockingRequest
    rust_test: untested_in_tck
  - rule: spec305
    counts_by_class: { PublisherVerification: 1, IdentityProcessorVerification: 1 }
    weighted_total: 19
    quint: graph_interpreter.qnt#nonBlockingCancel
    rust_test: untested_in_tck
  - rule: spec306
    counts_by_class: { PublisherVerification: 1, IdentityProcessorVerification: 1 }
    weighted_total: 19
    quint: boundary_demand.qnt#requestAfterCancelIsNoop
    rust_test: crates/fraktor-stream-testkit/tests/rs_subscription_rules_test.rs
  - rule: spec307
    counts_by_class: { PublisherVerification: 1, IdentityProcessorVerification: 1 }
    weighted_total: 19
    quint: boundary_demand.qnt#cancelIsIdempotent
    rust_test: crates/fraktor-stream-testkit/tests/rs_subscription_rules_test.rs
  - rule: spec308
    counts_by_class: { SubscriberBlackboxVerification: 1, SubscriberWhiteboxVerification: 1, IdentityProcessorVerification: 1 }
    weighted_total: 9
    quint: boundary_demand.qnt#positiveDemandAccumulates
    rust_test: crates/fraktor-stream-testkit/tests/rs_subscription_rules_test.rs
  - rule: spec309
    counts_by_class: { PublisherVerification: 3, IdentityProcessorVerification: 3 }
    weighted_total: 57
    quint: boundary_demand.qnt#nonPositiveDemandErrors
    rust_test: crates/fraktor-stream-testkit/tests/rs_subscription_rules_test.rs
  - rule: spec310
    counts_by_class: { SubscriberBlackboxVerification: 1, SubscriberWhiteboxVerification: 1, IdentityProcessorVerification: 1 }
    weighted_total: 9
    quint: boundary_demand.qnt#syncOnNextAllowed
    rust_test: untested_in_tck
  - rule: spec311
    counts_by_class: { SubscriberBlackboxVerification: 1, SubscriberWhiteboxVerification: 1, IdentityProcessorVerification: 1 }
    weighted_total: 9
    quint: boundary_demand.qnt#syncTerminalAllowed
    rust_test: untested_in_tck
  - rule: spec312
    counts_by_class: { PublisherVerification: 1, IdentityProcessorVerification: 1 }
    weighted_total: 19
    quint: boundary_demand.qnt#cancelledStopsSignals
    rust_test: crates/fraktor-stream-testkit/tests/rs_subscription_rules_test.rs
  - rule: spec313
    counts_by_class: { PublisherVerification: 1, IdentityProcessorVerification: 1 }
    weighted_total: 19
    quint: boundary_demand.qnt#cancelReleasesSubscriber
    rust_test: crates/fraktor-stream-testkit/tests/rs_subscription_rules_test.rs
  - rule: spec314
    counts_by_class: { SubscriberBlackboxVerification: 1, SubscriberWhiteboxVerification: 1, IdentityProcessorVerification: 1 }
    weighted_total: 9
    quint: boundary_demand.qnt#cancelMayShutdownUnusedPublisher
    rust_test: untested_in_tck
  - rule: spec315
    counts_by_class: { SubscriberBlackboxVerification: 1, SubscriberWhiteboxVerification: 1, IdentityProcessorVerification: 1 }
    weighted_total: 9
    quint: boundary_demand.qnt#cancelDoesNotThrow
    rust_test: untested_in_tck
  - rule: spec316
    counts_by_class: { SubscriberBlackboxVerification: 1, SubscriberWhiteboxVerification: 1, IdentityProcessorVerification: 1 }
    weighted_total: 9
    quint: boundary_demand.qnt#requestDoesNotThrow
    rust_test: untested_in_tck
  - rule: spec317
    counts_by_class: { PublisherVerification: 3, IdentityProcessorVerification: 3 }
    weighted_total: 57
    quint: boundary_demand.qnt#demandSaturatesAtMax
    rust_test: crates/fraktor-stream-testkit/tests/rs_subscription_rules_test.rs

  # --- Other (harness validation & IdentityProcessor-specific: Pub 4*15=60, SubWB 1*1=1, IdProc 7*4=28) ---
  - rule: other_harness_and_processor
    counts_by_class: { PublisherVerification: 4, SubscriberWhiteboxVerification: 1, IdentityProcessorVerification: 7 }
    weighted_total: 89
    quint: graph_interpreter.qnt#upstreamErrorPropagatesDownstream
    rust_test: crates/fraktor-stream-testkit/tests/rs_processor_rules_test.rs
```
