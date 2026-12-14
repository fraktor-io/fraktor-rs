# Stream stage 11 verification design: StreamRefs forward spec chain, clean-room Quint, MBT, and Lean 4 handoff contract (#1901)

English | [日本語](stream-stage11-verification-design.ja.md)

- **Target issue**: `#1901` (parent: `#1842`, `docs/design/stream-port-plan.md` stage 11)
- **Pinned upstream baseline**: Apache Pekko `v2.0.0` (commit `9fbd2283b1cf701c90a1223bf621942c191db61f`)
- **Scope**: Handoff contract from stage 11A (1-domain forward spec chain, 3 clean-room Quint specs, `quint-verify/*.json`, `mbt-replays/stream-ref-*.json`) to stage 11B and beyond (implementation, Lean 4 proofs, MBT, and `StreamRefsSpec` port).
- **Out of Lean scope (stage 11A)**: Strict Category 3. Stage 11A adds only specifications, design docs, and Quint definitions, with no production Rust code or Lean 4 proofs. The pure decisions and theorems in §4 land together with zero-`sorry` Lean 4 proofs in the stage 11B implementation PR.

---

## 1. Domain and specification assignment (1 spec, 27 cases)

`StreamRefsSpec.scala` is a single node in the ledger, and 3 pairs among its 27 cases share the same case name (`not receive timeout while data is being sent`, `not allow materializing multiple times`, and `not allow concurrent materialization` — one each on the `SourceRef` side and the `SinkRef` side). Because `requirements_trace.py` links cases by `(node, case_name)`, splitting across multiple domains would leave duplicate-named cases linked to only one domain. Therefore one domain links all 3 `.qnt` files via `quint.specs`.

| `.qnt` (`crates/fraktor-stream-kernel/specs/`) | Upstream scope | Scenarios | EARS | `mbt-replays/` |
|---|---|---|---|---|
| `stream_ref_source_stage.qnt` | `SourceRefImpl.scala` (receive stage) | `SCN-SRF-001` to `004` | `EARS-SRF-001` to `010` | `stream-ref-source-stage.json` |
| `stream_ref_sink_stage.qnt` | `SinkRefImpl.scala` (send stage) | `SCN-SRF-005` to `007` | `EARS-SRF-011` to `020` | `stream-ref-sink-stage.json` |
| `stream_ref_pairing.qnt` | Single materialization, `StreamRefResolverImpl.scala`, cross-end interaction | `SCN-SRF-008` to `010` | `EARS-SRF-021` to `024` | `stream-ref-pairing.json` |

- Domain path: `specs/requirements/stream_stage11_stream_refs/` (`domain_code: SRF`). All 27 cases link to Quint scenarios with 0 gaps. Each duplicate-named pair is recorded on one line listing scenarios from both sides.
- Four GAPs exist, each with a tracking issue: `GAP-SRF-001` (`#1901`, Rust implementation and spec port in stage 11B+), `GAP-SRF-002` (`#1185`, serialization and remote dependency across all cases), `GAP-SRF-003` (`#1896`, `handle concurrent cancel and failure` using `KillSwitches`), and `GAP-SRF-004` (`#1893`, 3 subscription-timeout cases using `throttle`).
- There are no upstream `pending` or `ignore` cases.

---

## 2. Decisions grounded in upstream source reading

1. **`UpstreamTerminated` is not `WeKnowPartner`** (`SourceRefImpl.scala:102-103`). In this state only `SequencedOnNext` is accepted (`277-280`); late `RemoteStreamCompleted` or `RemoteStreamFailure` signals fail as a state mismatch. The receive-stage spec models rejecting late final signals (`sourceLateFinalSignalAfterTerminatedTest`). Conversely, when the send stage receives `Terminated` before the final signal, it waits until the deadline for the final signal (`SinkRefImpl.scala:179-192`).
2. **Sequence number validation runs before state matching** (`SourceRefImpl.scala:246`). Even elements discarded while waiting for cancel Ack advance `expectingSeqNr`. In the spec, `deliverElement` advances the sequence number in all states, and `completeElement` drops the element in `WaitingForCancelAck`.
3. **Transitioning from `AwaitingSubscription` to `Running` on the first element does not cancel the subscription timer** (`SourceRefImpl.scala:248-253`). The timer later fires as a no-op (`369-371`). `sourceStaleSubscriptionTimerTest` verifies this stale timer path.
4. **The cancel deadline is scheduled with `subscriptionTimeout`** (`SourceRefImpl.scala:479`). The send stage schedules the subscription timer only when no initial partner is present (`SinkRefImpl.scala:152-161`).
5. **Partner verification on the send stage is effectively inactive** (`SinkRefImpl.scala:305-337`). The mismatch check sits inside the `partnerRef.isEmpty` branch immediately after assignment, so it never triggers. Send-stage EARS therefore omits rejecting a different sender, and only receive-stage `verifyPartner` (`SourceRefImpl.scala:540-547`) is specified in `EARS-SRF-008`.
6. To keep Apalache runtime bounded, the spec scales receive buffer capacity to 2 and elements to at most 3 (upstream default is 32 in `reference.conf:169`). The formula `lowWatermark = max(1, high / 2)` is preserved unscaled (`lowWatermarkOf(32) == 16` is checked by a run).

---

## 3. Incorporating the 3 Rust-specific abnormal transition aspects (owner-approved 2026-12-10)

| Aspect | Receive stage (`stream_ref_source_stage`) | Send stage (`stream_ref_sink_stage`) | Pairing (`stream_ref_pairing`) |
|---|---|---|---|
| (1) `in-flight` / `deferred` between `pop` and completion | Models dequeued elements with `holding` and accepts no subsequent signal or timer until processing completes (`EARS-SRF-010`). Handles elements arriving after cancel or `Terminated` | Accepts final signals and cumulative demand overtaken by `Terminated` until the deadline (`EARS-SRF-016`) | Cancel and completion cross in flight; each side ignores the other's final signal and waits (`EARS-SRF-024`) |
| (2) Unexecuted `Drop` after enqueue (handshake timeout / remote death / cancel) | Drops signals and timers arriving after stopping on subscription timeout, partner death, or cancel deadline (`EARS-SRF-009`) | Drops cumulative demand and timers after stopping and emits no elements (`EARS-SRF-020`) | Drops signals targeting a stopped peer; the waiting side progresses via deadline and `Terminated` alone |
| (3) Callback reentrancy | Never nests element handling (`noNestedHandling`) | `onPush` increments consumed count before sending and before `tryPull` (`EARS-SRF-013`) | Materialization claim is a single compare-and-swap without splitting read and write (`EARS-SRF-022`) |

Upstream grounds this behavior in two mechanisms: the stage actor processes one message at a time and forwards `Terminated` only for watched partners (`SourceRefImpl.scala:172-175`, `GraphStage.scala:283-292`), and stopping a stage detaches its stage actor, cancels all timers, and ignores timers from cancelled generations (`GraphStage.scala:1654-1658,1966-1975,1986-1992`). `DeadLetterSuppression` (`StreamRefsProtocol.scala:37-41,47-49,75-77,85`) only suppresses dead-letter logging for undeliverable notifications and does not govern post-stop behavior. This matches upstream behavior exactly rather than extending it.

---

## 4. Handoff targets for `fraktor-stream-kernel-domain` + Lean 4 (`sorry 0`, stage 11B)

Issue `#1901` acceptance criteria originally listed no Lean targets. Under the owner policy (extract decisions into pure functions and value objects for Lean verification), stage 11B extracts and proves the following decisions in `fraktor-stream-kernel-domain::stream_ref`.

| Decision (source) | Upstream | Theorem statement |
|---|---|---|
| `WatermarkRequestStrategy::new`, `request_demand` (`stream_ref_source_stage::requestDemand`, `lowWatermarkOf`) | `SourceRefImpl.scala:63-85` | For `low = max(1, high / 2)`, `0 <= low <= high`. If `remaining < low`, `request_demand(remaining) = high - remaining`, otherwise `0`. The result never exceeds `high`. |
| `demand_to_add` (`demandToAdd`) | `SourceRefImpl.scala:483-489` | If `buffer_used + remaining <= capacity` and `high = capacity`, then `buffer_used + remaining + add <= capacity` after adding demand (receive buffer never overflows). |
| `is_invalid_sequence_nr` (`isInvalidSequenceNr`) | `SourceRefImpl.scala:549-559` | Accepted sequence numbers form `0, 1, 2, ...` with no gaps and no duplicates. |
| `merge_cumulative_demand` (`mergeCumulativeDemand`) | `SinkRefImpl.scala:194-200` | Result is `max(received, incoming)`: monotonic, idempotent, and order-independent under redelivery. |
| `should_pull` (`shouldPull`) | `SinkRefImpl.scala:240-243` | If `should_pull` is true, then `consumed < received`. Sent count never exceeds cumulative demand. |
| `CumulativeDemand::new` (`isValidCumulativeDemand`) | `StreamRefsProtocol.scala:75-77` | Rejects values <= 0. |
| `MaterializationClaim::try_claim` (`tryClaim`) | `SourceRefImpl.scala:34-37`, `SinkRefImpl.scala:35-38` | Over any sequence of claim requests, at most one succeeds. |
| Receive-stage transition table (`SourceRefState::on_*`) | `SourceRefImpl.scala:87-103,217-357` | `UpstreamTerminated` is excluded from partner-known states; `Ack` is accepted only in `WaitingForCancelAck`; `Terminated` transitions partner-known states to `UpstreamTerminated`. |
| Send-stage `Terminated` decision (`SinkRefTermination::on_terminated`) | `SinkRefImpl.scala:166-192` | Completes or fails if the final signal was already sent; otherwise schedules the deadline. |
| Serialization round-trip (`canonicalAddress`, `toSerializationFormat`) | `StreamRefResolverImpl.scala:28-44` | `resolve(format(path, addr)) = (path, canonical(addr))`. |

- **Out of Lean scope (strict 4-category policy)**: stage actor and timer driving (Category 1), `AtomicBool` compare-and-swap itself (Category 1; the claim rule is proved in Lean above), and Artery lanes, remote DeathWatch, and `SerializationExtension` serialization (Category 2). These are verified by Quint and MBT.

---

## 5. MBT replay structure (wired in stage 11B)

| `mbt-replays/` | `target` | `test` | `selection_tracking_issue` |
|---|---|---|---|
| `stream-ref-source-stage.json` | `stream_ref_source_stage_mbt_test` | `stream_ref_source_stage_runs_replay_on_interpreter` | `1901` |
| `stream-ref-sink-stage.json` | `stream_ref_sink_stage_mbt_test` | `stream_ref_sink_stage_runs_replay_on_interpreter` | `1901` |
| `stream-ref-pairing.json` | `stream_ref_pairing_mbt_test` | `stream_ref_pairing_runs_replay_on_interpreter` | `1901` |

- `.qnt` specs and MBT tests are 1:1. Each replay executes the positive runs of its `.qnt` spec against the public Rust API (`SourceRef`/`SinkRef` stages and `StreamRefResolver`), and demonstrates in the same PR that the Rust replay rejects the broken behaviors of all 24 negative controls (`negative_control_runs` in `links.yaml`).
- The stage 11B implementation PR removes `selection_tracking_issue` from the corresponding registrations in the same PR where its MBT replays become selected by CI (`docs/design/stream-port-plan.md` §4.6).

---

## 6. Phased PR handoff order (stage 11A -> stage 11B+)

1. **Stage 11A (covered by this design)**: spec chain (`specs/requirements/stream_stage11_stream_refs/`), 3 `.qnt` specs, 3 `quint-verify/stream_ref_*.json`, and 3 `mbt-replays/stream-ref-*.json` (`selection_tracking_issue: 1901`). No production code.
2. **Stage 11B (entry prerequisites: stage 9 and `#1185` / remote)**: `fraktor-stream-kernel-domain::stream_ref` decisions and §4 Lean 4 proofs, `SourceRef` and `SinkRef` stages, 3 MBT replays and negative controls, RED-to-GREEN port of `StreamRefsSpec`, removing `selection_tracking_issue`, and closing `GAP-SRF-001`.
3. **After stage 11B**: close `GAP-SRF-003` (`#1896`) and `GAP-SRF-004` (`#1893`) by porting their cases once the dependent stages land.

---

## 7. Stage 11A verification measurements (Apalache 0.56.1)

Measured `quint verify --max-steps=6 --invariant=invariant`, `--step=mutantStep`, and the PR `full_max_steps` setting on Mac with `heavy-queue run --kind apalache -- timeout 300`.

| `.qnt` spec | `quint test` | `[ok]` (`max_steps=6`) | `[ok]` (`full_max_steps`) | Mutant (`--step=mutantStep`) | Violated invariant and counterexample |
|---|---:|---:|---:|---:|---|
| `stream_ref_source_stage.qnt` | 21 passing | 18.05s (wall 19s) | 42.64s (`full_max_steps=7`) | `[violation]` 4.34s | `bugDemandIgnoresBuffer` -> `demandBoundedByBuffer` at State 2 |
| `stream_ref_sink_stage.qnt` | 17 passing | 3.89s (wall 5s) | 4.47s (`full_max_steps=8`) | `[violation]` 3.67s | `bugStopOnLateDemand` -> `stopsOnlyAfterPartnerSignal` at State 2 |
| `stream_ref_pairing.qnt` | 12 passing | 4.89s (wall 6s) | 6.23s (`full_max_steps=8`) | `[violation]` 4.27s | `bugCancelWithoutDeadline` -> `pairNeverHangs` at State 4 |

- The receive stage took 66.3s at `full_max_steps=8`, close to 80% of `full_timeout_sec=90` (72s), so it is registered with `full_max_steps=7`.
- The receive stage was also measured on Spark (`heavy-queue-quint-verify`, `spark2`), completing in 22.76s at `max_steps=6` and 46.12s at `full_max_steps=7` (51% of `full_timeout_sec=90`).
- All 3 specs passed `quint run --invariant=invariant --max-steps=25 --max-samples=5000` with zero violations.
