# Stream stage 3 formal verification design: forward spec chain, 1:1 MBT replay plan, and Lean 4 proof targets (#1888 / #1842)

English | [日本語](stream-stage3-verification-design.ja.md)

- Target issue: `#1888` (parent `#1842`, stream stage 3A forward spec chain first)
- Pinned upstream baseline: Apache Pekko `v2.0.0` (commit `9fbd2283b1cf701c90a1223bf621942c191db61f`)
- Reference plans: `docs/design/stream-port-plan.md` (stage 3, §4 verification chain), `docs/guides/lean-aeneas.md`, `docs/guides/testing-and-verification.md`

---

## 1. Forward specification chain and clean-room Quint specifications (4 specs)

Following the one-domain-per-`.qnt` rule in `tools/requirements-trace/requirements_trace.py`, the 19 target specs for stage 3 (285 upstream static cases, 275 extracted in `pekko-snapshot.json`) are split across 4 domains. Every `.qnt` file is written clean-room from Apache Pekko v2.0.0 source and specs alone.

| Domain (`specs/requirements/<domain>/`) | Code | Clean-room `.qnt` (`crates/fraktor-stream-kernel/specs/`) | `quint-verify/*.json` | Target specs (snapshot cases / GAPs) | Primary upstream `file:line` |
|---|---|---|---|---|---|
| `traversal_builder` | `STB` | `traversal_builder.qnt` | `quint-verify/traversal_builder.json` | 3 (116 / 0) | `TraversalBuilder.scala:51-205,478-481,541,657-676,739-748,816-881,1312-1330`, `Materialization.scala:23-32`, `PhasedFusingActorMaterializer.scala:532-566,590` |
| `attributes_resolution` | `SAR` | `attributes_resolution.qnt` | `quint-verify/attributes_resolution.json` | 7 (72 / 11) | `Attributes.scala:54-347`, `PhasedFusingActorMaterializer.scala:495,511-512,567-572`, `MaterializerGuardian.scala:68-72`, `Source.scala:400`, `Flow.scala:529`, `Sink.scala:167` |
| `async_island_boundary` | `SAI` | `async_island_boundary.qnt` | `quint-verify/async_island_boundary.json` | 6 (55 / 3) | `PhasedFusingActorMaterializer.scala:175-418,447-450,491,583-595,722-893`, `ActorGraphInterpreter.scala:61-152,251-284,681-1082`, `GraphStages.scala:95-132` |
| `fanout_ring_buffer` | `SFB` | `fanout_ring_buffer.qnt` | `quint-verify/fanout_ring_buffer.json` | 3 (32 / 0) | `Buffers.scala:41-150`, `ResizableMultiReaderRingBuffer.scala:30-185`, `FanoutPublisherBridgeStage.scala:45-246` |

### 1.1 Registered GAPs (upstream pending, cross-stage dependencies, Java DSL-specific)

| GAP ID | Tracking issue | Target spec / case | Reason |
|---|---|---|---|
| `GAP-SAR-001` | `#1888` | `AttributesSpec.scala:379` | Upstream Pekko v2.0.0 itself marks this `pendingUntilFixed` (`InputBuffer` on `Source.fromPublisher`) |
| `GAP-SAR-002` | `#1888` | `FlowSectionSpec.scala:69-70` (`include name in toString`) | Upstream Pekko v2.0.0 itself marks this `pending` |
| `GAP-SAR-003` | `#1888` | `RunnableGraphSpec.scala:37,42` | `scaladsl` <-> `javadsl` interop conversion (Java DSL-specific, subject to conditional exclusion review) |
| `GAP-SAR-004` | `#256` | `StreamDispatcherSpec.scala` / `FlowDispatcherSpec.scala` | Depends on custom and blocking-io dispatcher infrastructure (`#256`) |
| `GAP-SAR-005` | `#1888` | `FromMaterializationSpec.scala` (`handle factory failure` / `handle materialization failure`) | Runtime failure propagation separate from attribute precedence (`SCN-SAR-001`); verified in stage 3B implementation |
| `GAP-SAI-001` | `#1881` | `SystemMaterializerSpec.scala` | Depends on `ClassicActorSystemProvider` (`#1881`) and `InternalDispatcherId` (`#256`) |
| `GAP-SAI-002` | `#1900` | `MaterializerStateSpec.scala:62` (`TLSActor`) | Depends on stage 10 (`#1900` TLS port) |

---

## 2. Apalache verification (<= 48s) and negative-control mutant measurements

All 4 specs are registered with `max_steps = 6`, `timeout_sec = 48` (`full_max_steps = 8`, `full_timeout_sec = 90`), and measured under `heavy-queue run --kind apalache`.

| `.qnt` | Positive verify (`max-steps=6`) | Elapsed | Mutant (temporary edit) | Mutant result |
|---|---|---|---|---|
| `traversal_builder.qnt` | `[ok]` (4613ms) | 5s | Set `isComplete' = true` in `acquireTraversalWhenIncomplete` | `[violation]` (3337ms / 4s) |
| `attributes_resolution.qnt` | `[ok]` (3442ms) | 4s | Set `resolvedMostDisp' = defaultDisp` in `pushGraphAttributes` | `[violation]` (3312ms / 4s) |
| `async_island_boundary.qnt` | `[ok]` (4947ms) | 6s | Remove `parentSkipped` addition in `exitIsland` | `[violation]` (4464ms / 6s) |
| `fanout_ring_buffer.qnt` | `[ok]` (4103ms) | 4s | Relax `bufWrite` guard to `<= maxCap` | `[violation]` (3704ms / 4s) |

---

## 3. 1:1 Rust MBT replay plan for stage 3B

Stage 3A registers `mbt-replays/stream-*.json` with `selection_tracking_issue: 1888`. Stage 3B wires each Rust replay test and negative-control replay, then removes `selection_tracking_issue`.

| `.qnt` | `mbt-replays/*.json` | Stage 3B Rust replay test (`crates/fraktor-stream-kernel/tests/`) | Positive witness `run`s | Negative-control `run`s (all EARS covered) |
|---|---|---|---|---|
| `traversal_builder.qnt` | `mbt-replays/stream-traversal-builder.json` | `traversal_builder_mbt_test.rs::traversal_builder_runs_replay` | `wireCompleteAndKeepLeftTest`, `keepRightBothNoneAndTransformTest`, `asyncIslandNestingBalancedTest` | `bugAcquireIncompleteTraversalTest`, `bugLinearOffsetWithoutCompositeRewireTest`, `bugKeepLeftRightSwappedTest`, `bugFinishWithWrongStackDepthTest`, `bugDropTransformBeforeEvalTest`, `bugDoubleExecuteTransformTest`, `bugEnterIslandBeforePushAttributesTest` |
| `attributes_resolution.qnt` | `mbt-replays/stream-attributes-resolution.json` | `attributes_resolution_mbt_test.rs::attributes_resolution_runs_replay` | `nestedScopePushPopAndFromMaterializerTest`, `asyncBoundaryOnlyAndMandatoryQueryTest` | `bugAndPrependsWrongOrderTest`, `bugPopFailsToRestoreParentScopeTest`, `bugGetFirstReturnsHeadTest`, `bugMandatoryMissingFromDefaultsTest`, `bugNameLiftedInnermostFirstTest`, `bugIsAsyncIgnoresDispatcherTest`, `bugOuterOverridesFromMaterializerInnerTest` |
| `async_island_boundary.qnt` | `mbt-replays/stream-async-island-boundary.json` | `async_island_boundary_mbt_test.rs::async_island_boundary_runs_replay` | `islandNestingAndWiringLocalityTest`, `subfusedShellShortCircuitAndBatchTest`, `abruptStopShutdownAndDetacherTest` | `bugExitIslandForgetsSkippedSlotsTest`, `bugCrossIslandDirectFuseTest`, `bugZeroLimitSkipsResumeTest`, `bugBatchEmitsAfterFailureTest`, `bugStopActorWithSubfusedShellAliveTest`, `bugAbruptStopLeavesNewShellUnabortedTest`, `bugMaterializeAfterShutdownAllowedTest`, `bugDetacherCompletesDroppingLastElemTest` |
| `fanout_ring_buffer.qnt` | `mbt-replays/stream-fanout-ring-buffer.json` | `fanout_ring_buffer_mbt_test.rs::fanout_ring_buffer_runs_replay` | `ringBufferGrowCursorAndRebaseTest`, `ringBufferRejectsWriteWhenFullTest`, `fanoutPartialCancelAndLateSubscriberTest`, `fanoutBothCursorsDrainAndLateSubWhileNonEmptyTest`, `fanoutLastSubscriberCancelShutsDownTest`, `fanoutTimeoutModesAndFailTest`, `fanoutUpstreamFailLateSubscriberTest` | `bugBufferSelectionWrongKindTest`, `bugZeroSizeBufferAcceptedTest`, `bugRingWriteOverflowsMaxCapTest`, `bugFullWriteReportsSuccessTest`, `bugRebaseDropsCursorOffsetTest`, `bugCancelOneKillsAllSubscribersTest`, `bugLateSubscriberWrongTerminalSignalTest`, `bugWarnTimeoutFailsStageTest` |

---

## 4. Lean 4 proof targets in `fraktor-stream-kernel-domain` (14 theorems) and strict 4-category classification

Every Lean 4 theorem is translated from invariants and actions of a Quint-verified `.qnt` spec, extracted into `fraktor-stream-kernel-domain` (`no_std`, zero external dependencies, zero `dyn`) in stage 3B, and proved with zero `sorry` via `tools/lean/scripts/build.sh` (`heavy-queue run --kind lean`).

### 4.1 3 target modules and 14 theorems

| Module (`crates/fraktor-stream-kernel-domain/src/`) | Pure types and functions | Corresponding Quint invariants | Lean 4 theorems (`tools/lean/StreamDomain/Proofs.lean`) |
|---|---|---|---|
| `attributes` | `AttributeKind`, `AttributeEntry`, `AttributeLookup::{resolve_most_specific, resolve_least_specific, is_async}` | `SAR`: `mostSpecificWinsOverDefault`, `leastSpecificMatchesTail`, `isAsyncMatchesBoundaryOrDispatcher` | 1. `most_specific_picks_head_match`<br>2. `least_specific_picks_tail_match`<br>3. `is_async_iff_boundary_or_dispatcher`<br>4. `empty_attributes_not_async` |
| `traversal` | `KeepKind`, `MatOpKind`, `MatStackDelta::apply_delta`, `KeepPlan::linear_stack_effect`, `IslandCursor::{local_in_slot, exit_to_parent}`, `WireLocality::classify` | `STB`: `matStackNonNegativeAndFinalOne`<br>`SAI`: `localSlotMonotonicPerIsland`, `crossIslandAlwaysUsesBoundary` | 5. `keep_plans_reduce_two_values_to_one`<br>6. `transform_preserves_stack_depth`<br>7. `pop_on_empty_stack_rejected`<br>8. `local_in_slot_monotonic_after_step`<br>9. `exit_island_preserves_parent_next_local_slot`<br>10. `wire_locality_iff_same_island` |
| `buffer` | `BufferAllocationKind`, `BufferSelection::select`, `ModuloRebase::{compute_shift, rebase_indices}`, `RingBufferBounds::{validate, can_grow}` | `SFB`: `bufferSelectionMatchesPekko`, `ringGrowthPreservesCount`, `ringSizeWithinMaxAndCursorOrder` | 11. `buffer_selection_rejects_zero` (corresponds to `selectZeroSizeBuffer`)<br>12. `buffer_selection_small_uses_fixed`<br>13. `modulo_rebase_preserves_used_and_residue`<br>14. `ring_bounds_valid_implies_power_of_two_and_ordered` (`can_grow(max_cap, max_cap) == false` also covers full-write rejection `bufWriteRejectedFull`) |

### 4.2 Out-of-scope classification for Lean under the strict 4-category policy (1:1 with §4.1)

| `.qnt` | `Lean #1888` (extracted to `fraktor-stream-kernel-domain` and proved via §4.1's 14 theorems) | Out of Lean scope (strict 4-category rationale + alternative verification) |
|---|---|---|
| `traversal_builder.qnt` | `matStackNonNegativeAndFinalOne` (theorems 5, 6, 7), `emitMaterializeAtomic`, `applyKeepLeft`, `applyKeepRight`, `applyKeepBoth`, `applyKeepNone`, `applyTransformMat`, `finishMaterialize` | `noTraversalWhileUnwired`, `linearDefaultOffsetConsistent`, `keepSelectionMatchesPekko`, `transformSideEffectPreserved`, `islandAlwaysInsideAttributes`, `wireOutSlot`, `acquireTraversalWhenIncomplete`, `completeBuilder`, `rewireCompositeInput`, `enterAsyncIsland`, `exitAsyncIsland` (Category 1: mutable graph-wiring builder state and invocation counts of type-erased `Box<dyn FnOnce>` closures; verified by Quint/Apalache, stage 3B MBT, and `TraversalBuilderSpec`/`GraphMatValueSpec`), `idle` (Category 4: terminal model stutter helper) |
| `attributes_resolution.qnt` | `mostSpecificWinsOverDefault` (theorem 1), `leastSpecificMatchesTail` (theorem 2), `isAsyncMatchesBoundaryOrDispatcher` (theorems 3, 4), `pushGraphAttributes`, `pushGraphAsyncBoundaryOnly`, `pushStageAttributes`, `fromMaterializerMerge`, `popAttributes` | `mandatoryAlwaysPresentAfterDefaults`, `nameConcatOutermostFirst`, `fromMaterializerInnerOverridesOuter`, `queryMissingMandatory` (Category 1: kernel-side representation involving `Box<dyn Attribute>`, `Any` downcasts, `fromMaterializer` factory closures, and string concatenation; verified by Quint/Apalache, stage 3B MBT, and `AttributesSpec`/`FromMaterializationSpec`), `idle` (Category 4: terminal model stutter helper) |
| `async_island_boundary.qnt` | `localSlotMonotonicPerIsland` (theorems 8, 9), `crossIslandAlwaysUsesBoundary` (theorem 10), `enterIsland`, `exitIsland`, `wireInSlot`, `wireOutSameIsland`, `wireOutCrossIsland` | `zeroLimitSchedulesResume`, `batchDeliveryRespectsDemandAndFailure`, `actorAliveWhileAnyShellActive`, `abruptStopAbortsAllRemainingShells`, `noMaterializeAfterShutdown`, `detacherDrainsHeldBeforeComplete`, `startIslandActor`, `registerSubShell`, `finishShellReg`, `completeShell`, `enqueueAndProcessShortCircuit`, `drainShortCircuitStep`, `handleResume`, `receiveAndDrainBatch`, `deliverFromBatch`, `failBatchBoundary`, `actorPostStop`, `shutdownMaterializer`, `attemptMaterializeAfterShutdown`, `detacherReceiveElem`, `detacherUpstreamComplete`, `detacherDownstreamPull` (Category 1: actor lifecycle, mailbox, `AtomicBool` shutdown, and concurrent boundary batch execution; verified by Quint/Apalache, stage 3B MBT, and specs), `idle` (Category 4: stutter helper) |
| `fanout_ring_buffer.qnt` | `bufferSelectionMatchesPekko` (theorems 11, 12), `ringGrowthPreservesCount` (theorem 13), `ringSizeWithinMaxAndCursorOrder` (theorem 14), `selectBufferKind`, `selectZeroSizeBuffer`, `bufWrite`, `bufWriteRejectedFull`, `bufAddSecondCursor`, `bufReadCursor1`, `bufReadCursor2`, `bufRemoveCursor1`, `bufModuloRebase` | `partialCancelKeepsRemainingAlive`, `lateSubscriberReceivesTerminalSignal`, `timeoutModeSemantics`, `fanoutSubscribe`, `fanoutCancelSub`, `fanoutUpstreamComplete`, `fanoutCompleteAfterDrain`, `fanoutUpstreamFail`, `fanoutTimeoutCancel`, `fanoutTimeoutWarn` (Category 1: `AsyncCallback`, `TimerGraphStageLogic`, and `LockCell`-shared publisher state in `FanoutPublisherBridgeStage`; verified by Quint/Apalache, stage 3B MBT, and `FanoutPublisherBehaviorSpec`), `idle` (Category 4: stutter helper) |

---

## 5. Stage 3B handoff checklist

1. **Verify prerequisites**: confirm landing status of stage 2 (`#1886`), `ClassicActorSystemProvider` (`#1881`), and dispatcher (`#256`).
2. **`fraktor-stream-kernel-domain` + Lean 4 (`sorry 0`)**: add the `attributes`, `traversal`, and `buffer` modules and prove the 14 theorems in `tools/lean/StreamDomain/Proofs.lean` via `tools/lean/scripts/build.sh`.
3. **`!Sync` element boundary design (`stream-port-plan.md` §2.16)**: use a single-owner `LockCell<Option<Box<dyn Any + Send>>>` wrapper and add tests proving `T: Send + 'static` (allowing `!Sync`, such as `core::cell::Cell<u32>`) crosses `.async()` boundaries with zero `unsafe` and full `syn-check` `lock-callback` compliance.
4. **19-spec RED-to-GREEN port and MBT wiring**: port all 19 specs (documenting tracking for the 6 GAPs) as RED tests in `fraktor-stream-testkit`, turn them GREEN with the `fraktor-stream-kernel` implementation, implement the 4 `*_mbt_test.rs` suites (positive replays plus negative controls), and remove `selection_tracking_issue` from `mbt-replays/stream-*.json`.
