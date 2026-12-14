# Stream stage 5 formal verification design: forward spec chain, 1:1 MBT replay plan, Lean 4 proof targets, and GraphDSL/BidiFlow API contract (#1891 / #1842)

English | [日本語](stream-stage5-verification-design.ja.md)

- Target issue: `#1891` (parent `#1842`, `docs/design/stream-port-plan.md` stage 5; this change covers stage 5A: forward spec chain, 6 clean-room Quint specs, and verification registrations only)
- Pinned upstream baseline: Apache Pekko `v2.0.0` (commit `9fbd2283b1cf701c90a1223bf621942c191db61f`)
- Reference plans: `docs/design/stream-port-plan.md`, `docs/guides/lean-aeneas.md`, `docs/guides/testing-and-verification.md`

---

## 1. Forward specification chain and clean-room Quint specifications (6 specs)

Following the one-domain-per-`.qnt` rule in `tools/requirements-trace/requirements_trace.py`, all 42 specs in stage 5 (382 static cases / 360 ledger cases) are assigned across 6 domains with no omissions.

| Domain (`specs/requirements/<domain>/`) | Code | Clean-room `.qnt` (`crates/fraktor-stream-kernel/specs/`) | `quint-verify/*.json` | `mbt-replays/*.json` (tracking `#1891`) | Primary specs | Primary upstream `file:line` |
|---|---|---|---|---|---:|---|
| `graph_dsl_topology` | `GDT` | `graph_dsl_topology.qnt` | `quint-verify/graph_dsl_topology.json` | `mbt-replays/stream-graph-dsl-topology.json` | 6 | `Graph.scala:1683-1980`, `Shape.scala:83-390`, `SourceSink.scala:38-118` |
| `fanout_routing` | `FOR` | `fanout_routing.qnt` | `quint-verify/fanout_routing.json` | `mbt-replays/stream-fanout-routing.json` | 6 | `Graph.scala:603-1084`, `Flow.scala:3918-4038` |
| `fanin_merge_variants` | `FMV` | `fanin_merge_variants.qnt` | `quint-verify/fanin_merge_variants.json` | `mbt-replays/stream-fanin-merge-variants.json` | 8 | `Graph.scala:76-438,543-602,1548-1680`, `MergeLatest.scala:34-98` |
| `zip_unzip_alignment` | `ZUA` | `zip_unzip_alignment.qnt` | `quint-verify/zip_unzip_alignment.json` | `mbt-replays/stream-zip-unzip-alignment.json` | 12 | `Graph.scala:1086-1362`, `Flow.scala:3222-3395`, `ZipWithIndex.scala:24-67` |
| `concat_interleave_orelse` | `CIO` | `concat_interleave_orelse.qnt` | `quint-verify/concat_interleave_orelse.json` | `mbt-replays/stream-concat-interleave-orelse.json` | 7 | `Graph.scala:440-542,1364-1546`, `impl/*Concat.scala`, `Flow.scala:3414-3915` |
| `bidi_coupled_flow` | `BCF` | `bidi_coupled_flow.qnt` | `quint-verify/bidi_coupled_flow.json` | `mbt-replays/stream-bidi-coupled-flow.json` | 3 | `BidiFlow.scala:23-325`, `CoupledTerminationFlow.scala:21-51`, `Flow.scala:247-330` |

### 1.1 Upstream `pending` (6 cases) and cross-stage GAP tracking

- Upstream `pending` (tracked under `#1891`): `GraphDSLCompileSpec:138` (`GAP-GDT-001`), `FlowMergeSpec:87,:92` and `GraphMergeSpec:173,:178` (`GAP-FMV-001`), `FlowInterleaveSpec:230` (`GAP-CIO-001`).
- Stage 6 (`#1893` time and async) dependencies: `FlowConcatSpec:156,:373,:376,:386` and `GraphConcatSpec:150` (`GAP-CIO-002`), `GraphMergePrioritizedSpec:162` and `GraphMergePrioritizedNSpec:145` (`GAP-FMV-002`), `GraphZipLatestWithSpec:59,:94` (`GAP-ZUA-001`).
- Stage 7 (`#1895` substreams) dependency: `GraphZipLatestSpec:281` (`GAP-ZUA-002`).
- Stage 8 (`#1896` control) dependencies: `FlowConcatSpec:29,:531` (`GAP-CIO-003`), `GraphUnzipWithSpec:225,:236,:237` (`GAP-ZUA-003`).
- JVM-specific (subject to owner review per `#1842` design §3.2): `FlowConcatSpec:287,:292,:305,:319` (`fromJavaStream`, `GAP-CIO-004`).

---

## 2. 1:1 Rust MBT replay design for stages 5B to 5F

Each implementation PR in stages 5B to 5F replays the positive witnesses and negative controls of its `.qnt` spec in `crates/fraktor-stream-kernel/tests/<domain>_mbt_test.rs` and removes `selection_tracking_issue: 1891` from `mbt-replays/stream-*.json`.

| Domain | Implementation PR | Rust MBT test file / function | Positive witness `run`s | Negative-control `run`s (mutants) |
|---|---|---|---|---|
| `graph_dsl_topology` | Stage 5B | `graph_dsl_topology_mbt_test.rs::graph_dsl_topology_runs_replay` | `wireAndBuildPartialGraphTest`, `autoAllocAndExhaustionRejectsTest`, `duplicateWireAndPortOpsAttrRejectTest`, `sourceSinkWarnThenSubscribeTest`, `sourceSinkCancelTimeoutTest` | `bugAllowUnwiredInternalPortTest`, `bugDoubleWireAcceptedTest`, `bugAutoAllocReusesWiredPortTest`, `bugSourceSinkTimeoutAfterSubscribeTest` |
| `bidi_coupled_flow` | Stage 5B | `bidi_coupled_flow_mbt_test.rs::bidi_coupled_flow_runs_replay` | `uncoupledBidiIndependentChannelsTest`, `coupledCompletePropagatesTest`, `coupledFailPropagatesTest`, `coupledCancelCompletesOppositeOutputTest`, `uncoupledFailAndCancelIndependentTest` | `bugUncoupledKillsOtherChannelTest`, `bugCoupledLeavesOtherChannelOpenOnCompleteTest`, `bugCoupledSwallowsCancelTest` |
| `fanout_routing` | Stage 5C | `fanout_routing_mbt_test.rs::fanout_routing_runs_replay` | `broadcastSyncPullPushTest`, `broadcastNonEagerCancelContinuesTest`, `balanceWaitForAllReleasesOnCancelTest`, `partitionOobFailsStageTest`, `wireTapIgnoresTapCancelTest` | `bugBroadcastPullsWithOneMissingTest`, `bugBroadcastIgnoresEagerCancelTest`, `bugBalanceDropsWaitForAllTest`, `bugWireTapCancelsMainTest` |
| `fanin_merge_variants` | Stage 5D | `fanin_merge_variants_mbt_test.rs::fanin_merge_variants_runs_replay` | `mergeEagerCompleteTest`, `mergeNormalBothFinishTest`, `mergePreferredSelectsPrimaryTest`, `mergePrioritizedSelectsAvailableTest`, `mergeLatestEmitsEachUpdateAfterAllReadyTest`, `mergeSequenceOrdersAndFailsOnAnomalyTest`, `mergeSortedComparesAndPassesThroughTest` | `bugMergePreferredPicksSecondaryTest`, `bugMergePrioritizedPicksUnavailableTest`, `bugMergeLatestEmitsPartialTest`, `bugMergeSeqIgnoresRegressionTest` |
| `zip_unzip_alignment` | Stage 5E | `zip_unzip_alignment_mbt_test.rs::zip_unzip_alignment_runs_replay` | `zipSyncPairAndCompleteTest`, `zipAllNormalPairThenPadAndCompleteTest`, `zipLatestNonEagerAndEagerCloseTest`, `unzipContinuesAfterOneCancelAndCancelsOnBothTest`, `unzipBothOutputsPullSyncTest` | `bugZipEmitsSingleInputTest`, `bugZipAllCompletesOnFirstCloseTest`, `bugZipLatestEmitsBeforeBothReadyTest`, `bugUnzipPullsWithOneMissingTest` |
| `concat_interleave_orelse` | Stage 5F | `concat_interleave_orelse_mbt_test.rs::concat_interleave_orelse_runs_replay` | `concatSequentialSwitchTest`, `concatAndInterleaveUpstreamFailTest`, `interleaveSegmentSwitchAndFinishTest`, `interleaveUpstreamFailTest`, `orElsePrimaryCancelsSecondaryTest`, `orElseEmptyPrimarySwitchesToSecondaryTest`, `orElsePrimaryFailFailsStageTest` | `bugConcatPullsSecondEarlyTest`, `bugInterleaveForgetsCounterResetTest`, `bugOrElseKeepsSecondaryOpenTest`, `bugOrElseFallsBackOnErrorTest` |

---

## 3. `fraktor-stream-kernel-domain` + Lean 4 (`sorry 0`) design (5 modules, 20 theorems)

Following `docs/guides/lean-aeneas.md`, every theorem is translated from invariants and actions of a Quint-verified `.qnt` spec and proved with zero `sorry`, no `omega` (using `scalar_tac` / `agrind`), and `-loops-to-rec`.

| Module (`crates/fraktor-stream-kernel-domain/src/`) | Implementation PR | Primary pure types and decisions | Candidate Lean 4 theorems (20 total) |
|---|---|---|---|
| `topology/` | Stage 5B | `PortWiringState`, `CoupledTerminationRule` | `wire_edge_rejects_already_wired`, `next_free_in_returns_unwired_index`, `is_closed_rejects_unexposed_unwired`, `coupled_complete_always_propagates` |
| `fanout/` | Stage 5C | `BroadcastCancelPolicy`, `BroadcastDemandState`, `BalanceWaitState`, `PartitionIndexCheck` | `broadcast_eager_cancel_respects_non_eager_mask`, `broadcast_last_downstream_always_cancels`, `broadcast_pulls_upstream_iff_pending_zero`, `partition_validate_accepts_iff_in_range` |
| `fanin/` | Stage 5D | `MergePreferredSelector`, `PriorityWheel`, `MergeSequenceRule` | `merge_preferred_always_picks_preferred`, `priority_wheel_picks_only_available`, `merge_sequence_regression_detected`, `merge_sequence_deadlock_condition` |
| `alignment/` | Stage 5E | `ZipAlignmentState`, `ZipLatestReadyState`, `UnzipDemandState` | `zip_all_available_requires_every_bit`, `zip_completes_when_any_closed_and_unavail`, `zip_latest_never_emits_before_all_seen`, `unzip_pulls_only_when_all_outputs_pulled` |
| `sequencing/` | Stage 5F | `InterleaveCursor`, `ConcatCursor`, `OrElseState` | `interleave_rejects_zero_ports_or_segment`, `interleave_counter_always_below_segment_size`, `orelse_first_primary_push_cancels_secondary`, `orelse_empty_primary_switches_iff_secondary_open` |

### 3.1 Out-of-scope classification for Lean (strict 4-category policy)

- **Category 1 (interior mutability, concurrency, time, scheduler)**: PRNG state in `MergePrioritized` (equivalent to `SplittableRandom`), and `SubSourceOutlet` + `StreamSubscriptionTimeout` timer driving in `SourceSink`.
- **Category 3 (dynamic dispatch, user closures, type erasure)**: `partitioner` in `Partition`, `zipper`/`unzipper` in `ZipWith*`/`UnzipWith*`, `extractSequence` in `MergeSequence`, `Ord` comparisons in `MergeSorted`, type-erased `TraversalBuilder` wiring in `GraphDSL.Builder`, and generic element storage (`VecDeque<T>` / `BinaryHeap`).
- **Category 4 (terminal model stutter / thin delegation)**: `idle` in each `.qnt` spec and port-rewiring wrappers in `BidiFlow`.

---

## 4. Rust `GraphDSL` / `BidiFlow` / `Shape` / reverse wiring API contract (stages 5B to 5F)

- **`no_std` + `alloc`, zero compatibility shims, zero `parking_lot`, zero `syn-check: allow`**: all stage 5 stages run single-threaded inside an island and require no locks. Satisfy one-type-per-file, `module-wiring`, and `cfg-std-forbid` structurally.
- **Copyable typed port handles**: `Inlet<T>` and `Outlet<T>` are lightweight `Copy` handles carrying `PortId(u32)` + `PhantomData` (without requiring `T: Copy`), avoiding ownership conflicts between wiring calls and returned `Shape` values.
- **Two-layer forward and reverse wiring API**: the core method API (`b.from(out).via(flow).to(inlet)` and `b.to(inlet).from_flow(flow).from(out)`) is authoritative, paired with thin syntax-sugar macros `graph_wire!(b, a ~> c)` and `graph_wire!(b, c <~ a)`.
- **Variable-arity tuples (`ZipWith*`, `ZipLatestWith*`, `UnzipWith*`)**: built over one shared type-erased engine, exposing fixed-arity thin wrappers (arities 2 to 8, extensible up to 22 as needed) alongside homogeneous N-input variants (`ZipN`, `ZipWithN`, `MergePrioritizedN`).

---

## 5. Phased PR split plan (stage 5A -> 5B -> parallel 5C/5D/5E -> 5F)

1. **Stage 5A (this change)**: 6-domain spec chain + 6 clean-room `.qnt` specs + `quint-verify/*.json` + `mbt-replays/stream-*.json` (`selection_tracking_issue: 1891`) + this design doc. No production code.
2. **Stage 5B**: `GDT` + `BCF` (9 specs, Lean 4 theorems, 2 MBT suites). Lands the `GraphDsl` / `Shape` / `BidiFlow` / `CoupledTerminationBidi` foundation.
3. **Stages 5C / 5D / 5E (3 parallelizable tracks)**:
   - **Stage 5C**: `FOR` (6 specs, Lean 4 theorems, 1 MBT suite) for `Broadcast`, `Balance`, `Partition`, `WireTap`, `alsoTo`.
   - **Stage 5D**: `FMV` (8 specs, Lean 4 theorems, 1 MBT suite) for all 7 `Merge` variants.
   - **Stage 5E**: `ZUA` (12 specs, Lean 4 theorems, 1 MBT suite) for `Zip*`, `ZipAll`, `ZipLatest*`, `ZipWithIndex`, `Unzip*`.
4. **Stage 5F**: `CIO` (7 specs, Lean 4 theorems, 1 MBT suite) for `Concat` (including v2.0.0 `*Concat`), `Interleave`, `OrElse`, final green `GraphOpsIntegrationSpec`, and removal of all 6 `selection_tracking_issue` entries.
