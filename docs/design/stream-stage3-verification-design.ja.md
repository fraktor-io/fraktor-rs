# stream 段 3 形式検証設計：順方向仕様鎖・1:1 MBT 再生計画・Lean 4 証明対象設計（#1888 / #1842）

[English](stream-stage3-verification-design.md) | 日本語

- 対象 Issue：`#1888`（親 `#1842`、stream 段 3A 順方向仕様鎖先行）
- 原典固定版：Apache Pekko `v2.0.0`（commit `9fbd2283b1cf701c90a1223bf621942c191db61f`）
- 参照計画：`docs/design/stream-port-plan.md`（段 3・§4 検証鎖）、`docs/guides/lean-aeneas.md`、`docs/guides/testing-and-verification.md`

---

## 1. 順方向仕様鎖とクリーンルーム Quint 4 仕様の対応

`tools/requirements-trace/requirements_trace.py` の 1 領域 = 1 `.qnt` 規則に従い、段 3 対象 19 Spec（原典静的 285 ケース・`pekko-snapshot.json` 抽出 275 ケース）を 4 領域へ分割する。すべての `.qnt` は Pekko v2.0.0 のソースおよび Spec のみを根拠とするクリーンルーム記述である。

| 領域（`specs/requirements/<domain>/`） | コード | クリーンルーム `.qnt`（`crates/fraktor-stream-kernel/specs/`） | `quint-verify/*.json` | 対象 Spec 数（snapshot ケース / GAP） | 主な原典 `file:line` |
|---|---|---|---|---|---|
| `traversal_builder` | `STB` | `traversal_builder.qnt` | `quint-verify/traversal_builder.json` | 3（116 / 0） | `TraversalBuilder.scala:51-205,478-481,541,657-676,739-748,816-881,1312-1330`, `Materialization.scala:23-32`, `PhasedFusingActorMaterializer.scala:532-566,590` |
| `attributes_resolution` | `SAR` | `attributes_resolution.qnt` | `quint-verify/attributes_resolution.json` | 7（72 / 11） | `Attributes.scala:54-347`, `PhasedFusingActorMaterializer.scala:495,511-512,567-572`, `MaterializerGuardian.scala:68-72`, `Source.scala:400`, `Flow.scala:529`, `Sink.scala:167` |
| `async_island_boundary` | `SAI` | `async_island_boundary.qnt` | `quint-verify/async_island_boundary.json` | 6（55 / 3） | `PhasedFusingActorMaterializer.scala:175-418,447-450,491,583-595,722-893`, `ActorGraphInterpreter.scala:61-152,251-284,681-1082`, `GraphStages.scala:95-132` |
| `fanout_ring_buffer` | `SFB` | `fanout_ring_buffer.qnt` | `quint-verify/fanout_ring_buffer.json` | 3（32 / 0） | `Buffers.scala:41-150`, `ResizableMultiReaderRingBuffer.scala:30-185`, `FanoutPublisherBridgeStage.scala:45-246` |

### 1.1 GAP 登録一覧（原典 pending・段間依存・Java DSL 固有）

| GAP ID | 追跡 Issue | 対象 Spec・ケース | 理由 |
|---|---|---|---|
| `GAP-SAR-001` | `#1888` | `AttributesSpec.scala:379` | Pekko v2.0.0 原典自体が `pendingUntilFixed`（`Source.fromPublisher` の `InputBuffer`） |
| `GAP-SAR-002` | `#1888` | `FlowSectionSpec.scala:69-70`（`include name in toString`） | Pekko v2.0.0 原典自体が `pending` |
| `GAP-SAR-003` | `#1888` | `RunnableGraphSpec.scala:37,42` | `scaladsl`↔`javadsl` 相互変換（Java DSL 固有、条件付き除外伺い対象） |
| `GAP-SAR-004` | `#256` | `StreamDispatcherSpec.scala` / `FlowDispatcherSpec.scala` | カスタム／blocking-io dispatcher 基盤（`#256`）依存 |
| `GAP-SAR-005` | `#1888` | `FromMaterializationSpec.scala`（`handle factory failure` / `handle materialization failure`） | 属性優先解決（`SCN-SAR-001`）とは別のランタイム失敗伝播ケースのため Stage 3B 実装で検証 |
| `GAP-SAI-001` | `#1881` | `SystemMaterializerSpec.scala` | `ClassicActorSystemProvider`（`#1881`）および `InternalDispatcherId`（`#256`）依存 |
| `GAP-SAI-002` | `#1900` | `MaterializerStateSpec.scala:62`（`TLSActor`） | 段 10（`#1900` TLS 移植）依存 |

---

## 2. Apalache 検証（<= 48s）と負の対照ミュータント実測

全 4 仕様は `max_steps = 6`・`timeout_sec = 48`（`full_max_steps = 8`・`full_timeout_sec = 90`）で登録し、`heavy-queue run --kind apalache` で以下を実測した。

| `.qnt` | 正の検証（`max-steps=6`） | 所要時間 | ミュータント（一時変更） | ミュータント結果 |
|---|---|---|---|---|
| `traversal_builder.qnt` | `[ok]`（4613ms） | 5s | `acquireTraversalWhenIncomplete` で `isComplete' = true` へ改変 | `[violation]`（3337ms / 4s） |
| `attributes_resolution.qnt` | `[ok]`（3442ms） | 4s | `pushGraphAttributes` で `resolvedMostDisp' = defaultDisp` へ改変 | `[violation]`（3312ms / 4s） |
| `async_island_boundary.qnt` | `[ok]`（4947ms） | 6s | `exitIsland` で `parentSkipped` 加算を削除 | `[violation]`（4464ms / 6s） |
| `fanout_ring_buffer.qnt` | `[ok]`（4103ms） | 4s | `bufWrite` のガードを `<= maxCap` へ緩和 | `[violation]`（3704ms / 4s） |

---

## 3. Stage 3B 向け 1:1 Rust MBT 再生計画

Stage 3A では `mbt-replays/stream-*.json` を `selection_tracking_issue: 1888` 付きで入口登録し、Stage 3B で各 Rust 再生テストと負の対照再生を接続して `selection_tracking_issue` を外す。

| `.qnt` | `mbt-replays/*.json` | Stage 3B Rust 再生テスト（`crates/fraktor-stream-kernel/tests/`） | 正の証人 `run` | 負の対照 `run`（全 EARS 網羅） |
|---|---|---|---|---|
| `traversal_builder.qnt` | `mbt-replays/stream-traversal-builder.json` | `traversal_builder_mbt_test.rs::traversal_builder_runs_replay` | `wireCompleteAndKeepLeftTest`, `keepRightBothNoneAndTransformTest`, `asyncIslandNestingBalancedTest` | `bugAcquireIncompleteTraversalTest`, `bugLinearOffsetWithoutCompositeRewireTest`, `bugKeepLeftRightSwappedTest`, `bugFinishWithWrongStackDepthTest`, `bugDropTransformBeforeEvalTest`, `bugDoubleExecuteTransformTest`, `bugEnterIslandBeforePushAttributesTest` |
| `attributes_resolution.qnt` | `mbt-replays/stream-attributes-resolution.json` | `attributes_resolution_mbt_test.rs::attributes_resolution_runs_replay` | `nestedScopePushPopAndFromMaterializerTest`, `asyncBoundaryOnlyAndMandatoryQueryTest` | `bugAndPrependsWrongOrderTest`, `bugPopFailsToRestoreParentScopeTest`, `bugGetFirstReturnsHeadTest`, `bugMandatoryMissingFromDefaultsTest`, `bugNameLiftedInnermostFirstTest`, `bugIsAsyncIgnoresDispatcherTest`, `bugOuterOverridesFromMaterializerInnerTest` |
| `async_island_boundary.qnt` | `mbt-replays/stream-async-island-boundary.json` | `async_island_boundary_mbt_test.rs::async_island_boundary_runs_replay` | `islandNestingAndWiringLocalityTest`, `subfusedShellShortCircuitAndBatchTest`, `abruptStopShutdownAndDetacherTest` | `bugExitIslandForgetsSkippedSlotsTest`, `bugCrossIslandDirectFuseTest`, `bugZeroLimitSkipsResumeTest`, `bugBatchEmitsAfterFailureTest`, `bugStopActorWithSubfusedShellAliveTest`, `bugAbruptStopLeavesNewShellUnabortedTest`, `bugMaterializeAfterShutdownAllowedTest`, `bugDetacherCompletesDroppingLastElemTest` |
| `fanout_ring_buffer.qnt` | `mbt-replays/stream-fanout-ring-buffer.json` | `fanout_ring_buffer_mbt_test.rs::fanout_ring_buffer_runs_replay` | `ringBufferGrowCursorAndRebaseTest`, `ringBufferRejectsWriteWhenFullTest`, `fanoutPartialCancelAndLateSubscriberTest`, `fanoutBothCursorsDrainAndLateSubWhileNonEmptyTest`, `fanoutLastSubscriberCancelShutsDownTest`, `fanoutTimeoutModesAndFailTest`, `fanoutUpstreamFailLateSubscriberTest` | `bugBufferSelectionWrongKindTest`, `bugZeroSizeBufferAcceptedTest`, `bugRingWriteOverflowsMaxCapTest`, `bugFullWriteReportsSuccessTest`, `bugRebaseDropsCursorOffsetTest`, `bugCancelOneKillsAllSubscribersTest`, `bugLateSubscriberWrongTerminalSignalTest`, `bugWarnTimeoutFailsStageTest` |

---

## 4. `fraktor-stream-kernel-domain` Lean 4 証明対象（14 定理）と厳格 4 類分類

すべての Lean 4 定理は Quint Verify 通過済み `.qnt` の不変条件・action から翻訳し、Stage 3B で `fraktor-stream-kernel-domain`（`no_std`・外部依存ゼロ・`dyn` ゼロ）へ切り出し、`tools/lean/scripts/build.sh`（`heavy-queue run --kind lean`）で `sorry 0` 証明する。

### 4.1 証明対象 3 モジュール・14 定理

| モジュール（`crates/fraktor-stream-kernel-domain/src/`） | 純粋型・関数 | 対応 Quint 不変条件 | Lean 4 定理（`tools/lean/StreamDomain/Proofs.lean`） |
|---|---|---|---|
| `attributes` | `AttributeKind`, `AttributeEntry`, `AttributeLookup::{resolve_most_specific, resolve_least_specific, is_async}` | `SAR`: `mostSpecificWinsOverDefault`, `leastSpecificMatchesTail`, `isAsyncMatchesBoundaryOrDispatcher` | 1. `most_specific_picks_head_match`<br>2. `least_specific_picks_tail_match`<br>3. `is_async_iff_boundary_or_dispatcher`<br>4. `empty_attributes_not_async` |
| `traversal` | `KeepKind`, `MatOpKind`, `MatStackDelta::apply_delta`, `KeepPlan::linear_stack_effect`, `IslandCursor::{local_in_slot, exit_to_parent}`, `WireLocality::classify` | `STB`: `matStackNonNegativeAndFinalOne`<br>`SAI`: `localSlotMonotonicPerIsland`, `crossIslandAlwaysUsesBoundary` | 5. `keep_plans_reduce_two_values_to_one`<br>6. `transform_preserves_stack_depth`<br>7. `pop_on_empty_stack_rejected`<br>8. `local_in_slot_monotonic_after_step`<br>9. `exit_island_preserves_parent_next_local_slot`<br>10. `wire_locality_iff_same_island` |
| `buffer` | `BufferAllocationKind`, `BufferSelection::select`, `ModuloRebase::{compute_shift, rebase_indices}`, `RingBufferBounds::{validate, can_grow}` | `SFB`: `bufferSelectionMatchesPekko`, `ringGrowthPreservesCount`, `ringSizeWithinMaxAndCursorOrder` | 11. `buffer_selection_rejects_zero`（`selectZeroSizeBuffer` に対応）<br>12. `buffer_selection_small_uses_fixed`<br>13. `modulo_rebase_preserves_used_and_residue`<br>14. `ring_bounds_valid_implies_power_of_two_and_ordered`（`can_grow(max_cap, max_cap) == false` により満杯時書込拒否 `bufWriteRejectedFull` も対象） |

### 4.2 厳格 4 類に基づく `Lean 対象外` 分類（§4.1 の 14 定理と 1:1 整合）

| `.qnt` | `Lean #1888`（§4.1 の 14 定理で `fraktor-stream-kernel-domain` へ切り出し Lean 4 証明） | `Lean 対象外`（厳格 4 類根拠＋代替検証） |
|---|---|---|
| `traversal_builder.qnt` | `matStackNonNegativeAndFinalOne`（定理 5・6・7）、`emitMaterializeAtomic`, `applyKeepLeft`, `applyKeepRight`, `applyKeepBoth`, `applyKeepNone`, `applyTransformMat`, `finishMaterialize` | `noTraversalWhileUnwired`, `linearDefaultOffsetConsistent`, `keepSelectionMatchesPekko`, `transformSideEffectPreserved`, `islandAlwaysInsideAttributes`, `wireOutSlot`, `acquireTraversalWhenIncomplete`, `completeBuilder`, `rewireCompositeInput`, `enterAsyncIsland`, `exitAsyncIsland`（①グラフ配線ビルダー可変状態および型消去クロージャ `Box<dyn FnOnce>` の実行回数のため Quint/Apalache と Stage 3B MBT・`TraversalBuilderSpec`/`GraphMatValueSpec` で検証）、`idle`（④モデル終端の stutter 補助） |
| `attributes_resolution.qnt` | `mostSpecificWinsOverDefault`（定理 1）、`leastSpecificMatchesTail`（定理 2）、`isAsyncMatchesBoundaryOrDispatcher`（定理 3・4）、`pushGraphAttributes`, `pushGraphAsyncBoundaryOnly`, `pushStageAttributes`, `fromMaterializerMerge`, `popAttributes` | `mandatoryAlwaysPresentAfterDefaults`, `nameConcatOutermostFirst`, `fromMaterializerInnerOverridesOuter`, `queryMissingMandatory`（①`Box<dyn Attribute>`・`Any` ダウンキャスト・`fromMaterializer` factory クロージャおよび文字列連結を含む kernel 側表現のため Quint/Apalache と Stage 3B MBT・`AttributesSpec`/`FromMaterializationSpec` で検証）、`idle`（④モデル終端の stutter 補助） |
| `async_island_boundary.qnt` | `localSlotMonotonicPerIsland`（定理 8・9）、`crossIslandAlwaysUsesBoundary`（定理 10）、`enterIsland`, `exitIsland`, `wireInSlot`, `wireOutSameIsland`, `wireOutCrossIsland` | `zeroLimitSchedulesResume`, `batchDeliveryRespectsDemandAndFailure`, `actorAliveWhileAnyShellActive`, `abruptStopAbortsAllRemainingShells`, `noMaterializeAfterShutdown`, `detacherDrainsHeldBeforeComplete`, `startIslandActor`, `registerSubShell`, `finishShellReg`, `completeShell`, `enqueueAndProcessShortCircuit`, `drainShortCircuitStep`, `handleResume`, `receiveAndDrainBatch`, `deliverFromBatch`, `failBatchBoundary`, `actorPostStop`, `shutdownMaterializer`, `attemptMaterializeAfterShutdown`, `detacherReceiveElem`, `detacherUpstreamComplete`, `detacherDownstreamPull`（①Actor 寿命・mailbox・`AtomicBool` shutdown・境界バッチ並行実行のため Quint/Apalache と Stage 3B MBT・Spec で検証）、`idle`（④stutter 補助） |
| `fanout_ring_buffer.qnt` | `bufferSelectionMatchesPekko`（定理 11・12）、`ringGrowthPreservesCount`（定理 13）、`ringSizeWithinMaxAndCursorOrder`（定理 14）、`selectBufferKind`, `selectZeroSizeBuffer`, `bufWrite`, `bufWriteRejectedFull`, `bufAddSecondCursor`, `bufReadCursor1`, `bufReadCursor2`, `bufRemoveCursor1`, `bufModuloRebase` | `partialCancelKeepsRemainingAlive`, `lateSubscriberReceivesTerminalSignal`, `timeoutModeSemantics`, `fanoutSubscribe`, `fanoutCancelSub`, `fanoutUpstreamComplete`, `fanoutCompleteAfterDrain`, `fanoutUpstreamFail`, `fanoutTimeoutCancel`, `fanoutTimeoutWarn`（①`FanoutPublisherBridgeStage` の `AsyncCallback`・`TimerGraphStageLogic`・`LockCell` 共有 Publisher 状態のため Quint/Apalache と Stage 3B MBT・`FanoutPublisherBehaviorSpec` で検証）、`idle`（④stutter 補助） |

---

## 5. Stage 3B 引き継ぎチェックリスト

1. **依存前提確認**：段 2（`#1886`）・`ClassicActorSystemProvider`（`#1881`）・dispatcher（`#256`）の着地状況を確認する。
2. **`fraktor-stream-kernel-domain` + Lean 4（`sorry 0`）**：`attributes`・`traversal`・`buffer` の 3 モジュールを追加し、`tools/lean/StreamDomain/Proofs.lean` の 14 定理を `tools/lean/scripts/build.sh` で証明する。
3. **`!Sync` 要素境界設計（`stream-port-plan.md` §2.16）**：`LockCell<Option<Box<dyn Any + Send>>>` による単一所有ラッパで `T: Send + 'static`（`!Sync` 許容、例：`core::cell::Cell<u32>`）が `.async()` 境界を `unsafe` ゼロかつ `syn-check` `lock-callback` 準拠で越えるテストを追加する。
4. **19 Spec RED→GREEN 移植と MBT 接続**：19 Spec（GAP 6 件の追跡を明記）を `fraktor-stream-testkit` へ RED 移植してから `fraktor-stream-kernel` 実装で GREEN にし、4 本の `*_mbt_test.rs`（正の再生＋負の対照）を実装して `mbt-replays/stream-*.json` から `selection_tracking_issue` を外す。
