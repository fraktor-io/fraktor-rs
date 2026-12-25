# stream 段 1 形式検証設計：順方向仕様鎖・1:1 MBT 再生計画・Lean 4 証明対象設計

[English](stream-stage1-verification-design.md) | 日本語

> **issue の番号。** `legacy-N` の形の参照は、このリポジトリを 2026-12-14 に作り直す前の tracker の issue や PR の番号である。ここでは解決しないので、ラベルとしてだけ残す。

- 対象 Issue：legacy-2182（親 legacy-1884 の sub-issue、stream 段 1A）
- 原典固定版：Apache Pekko `v2.0.0`（commit `9fbd2283b1cf701c90a1223bf621942c191db61f`）
- 参照計画：`docs/design/stream-port-plan.md`、`docs/design/stream-inventory-v2.0.0.md`

> **一時保留事項（オーナー方針確認待ち：オーナー承認）**
> `ExecutionHost::catch` による panic 捕捉前提の失敗契約（利用者コールバックの panic vs `Result` 返却契約）はオーナー方針確定まで未確定とし、本段 1A では失敗契約に依存しない抽象状態遷移・純粋ドメイン判定・境界要求数・仮 Publisher の範囲に絞って確定する。`docs/pekko-differences.md` への stream 差異追記も行わない。

---

## 1. 順方向仕様鎖とクリーンルーム Quint 4 仕様の対応

`tools/requirements-trace/requirements_trace.py` の 1 領域 = 1 `.qnt` 規則（`docs/design/stream-port-plan.md` §4.1）に従い、段 1 の 4 領域を以下に配置する。

| 領域（`specs/requirements/<domain>/`） | コード | クリーンルーム `.qnt`（段 1A 配置：`crates/actor/bundle/specs/`、段 1B で `crates/stream/kernel/specs/` へ移設） | `quint-verify/*.json` | 主な原典 `file:line` |
|---|---|---|---|---|
| `port_protocol` | `SPP` | `port_protocol.qnt` | `quint-verify/port_protocol_contract.json` | `GraphInterpreter.scala:46-58,646-728,884-935`、`GraphStage.scala:735-752,872-893`、`SourceSpec.scala:56-64` |
| `stage_lifecycle` | `SSL` | `stage_lifecycle.qnt`（保留 `Emitting` なし前提、`GraphStage.scala:971-974,1241-1246` の延期は段 2 legacy-1886） | `quint-verify/stage_lifecycle_contract.json` | `GraphStage.scala:904-975,1241-1246,1684-1690`、`GraphInterpreter.scala:60-61,752-781,825-868,900-916` |
| `virtual_publisher` | `SVP` | `virtual_publisher.qnt` | `quint-verify/virtual_publisher_contract.json` | `StreamLayout.scala:473-536`、`Sinks.scala:88-109`、`SourceSpec.scala:56-64,78-93` |
| `boundary_demand` | `SBD` | `boundary_demand.qnt` | `quint-verify/boundary_demand_contract.json` | `ActorGraphInterpreter.scala:153-325,426-607`、`ActorMaterializer.scala:259-265`、`StreamTestKitSpec.scala:31-209`、`TestPublisherSubscriberSpec.scala:30-85` |

---

## 2. Stage 1B 向け 1:1 Rust MBT 再生設計

Stage 1B（legacy-1884 の実装 sub-issue）では、4 つの `.qnt` ごとに 1:1 で Rust MBT 再生テストと `mbt-replays/<id>.json`・`scripts/quint_fixtures/<name>.py` を接続する。再生は `crates/stream/kernel/tests/<qnt>_mbt_test.rs` に置き、島内部の再生は actor 系を使わず `GraphInterpreter` の `execute(event_limit)` を 1 歩ずつ駆動する（`stream-port-plan.md` §4.3）。

### 2.1 `port_protocol.qnt` → `crates/stream/kernel/tests/quint_replays/port_protocol_mbt_test.rs`

- 再生登録：`mbt-replays/stream-port-protocol.json`（名前付きの run）、`mbt-replays/stream-port-protocol-walks.json`（乱数の経路）、`mbt-replays/stream-port-protocol-mutants.json`（負の対照）
- 対象 Rust 実装：`fraktor-stream-kernel-domain::port_state`＋`fraktor-stream-kernel::kernel::interpreter::GraphInterpreter`

| Quint `run` | 種別 | Stage 1B Rust 再生テスト関数 | 検証内容・壊した版（負の対照） |
|---|---|---|---|
| `singleElementPullPushCompleteTest` | 正の証人 | `port_protocol_runs_replay_on_interpreter` | `pull`→`deliverPull`→`push`→`complete`→`deliverPush`→`deliverComplete` の状態遷移一致 |
| `failAfterPendingPushDeliversElementFirstTest` | 正の証人 | `port_protocol_runs_replay_on_interpreter` | 保留 `push` ありの `fail` で要素配送が失敗通知より先になる順 |
| `cancelBeforePushDeliversCancelOnlyTest` | 正の証人 | `port_protocol_runs_replay_on_interpreter` | `cancel` 後に `onDownstreamFinish` のみ届き `onPush` が届かないこと |
| `ignoredPushUsesUpDemandTest` | 正の証人 | `port_protocol_runs_replay_on_interpreter` | 取り消し済みの入口への `push` は配送されず、出口の需要だけを使うこと |
| `cancelDiscardsElementOfOpenUpstreamTest` | 正の証人 | `port_protocol_runs_replay_on_interpreter` | 上流が開いている間の `cancel` が未取得の要素を捨てること |
| `cancelKeepsElementOfEndedUpstreamTest` | 正の証人 | `port_protocol_runs_replay_on_interpreter` | 上流が終わった後の `cancel` が届いた要素を残し、`grab` できること |
| `bugDoublePullTest` | 負の対照 | `port_protocol_rejects_broken_modes`（`double_pull`） | `InReady` を落とさず `Pulling` を立てる壊した遷移を再生が退ける |
| `bugPushWithoutPullTest` | 負の対照 | `port_protocol_rejects_broken_modes`（`push_without_pull`） | `OutReady` 検査を省く壊した遷移を再生が退ける |
| `bugDeliverPushAfterCancelTest` | 負の対照 | `port_protocol_rejects_broken_modes`（`push_after_cancel`） | `InClosed` 検査を省く壊した配送を再生が退ける |
| `bugDeliverCloseBeforePendingPushTest` | 負の対照 | `port_protocol_rejects_broken_modes`（`close_before_push`） | `Pushing` 優先を省く壊した事象判定を再生が退ける |
| `bugDoubleCompleteTest` | 負の対照 | `port_protocol_rejects_broken_modes`（`double_complete`） | 終端閉鎖後の再通知を許す壊した配送を再生が退ける |
| `bugFailWithoutOutClosedTest` | 負の対照 | `port_protocol_rejects_broken_modes`（`fail_without_out_closed`） | `OutClosed` を立てずに `InFailed` のみ立てる壊した遷移を再生が退ける |
| `bugIgnoredPushKeepsDemandTest` | 負の対照 | `port_protocol_rejects_broken_modes` | 取り消し済みの入口への `push` の後も出口を押せるままにする壊した遷移を再生が退ける |
| `bugCancelDropsElementOfEndedUpstreamTest` | 負の対照 | `port_protocol_rejects_broken_modes` | 上流が終わった後の `cancel` で要素を捨てる壊した遷移を再生が退ける |
| `bugCancelKeepsElementOfOpenUpstreamTest` | 負の対照 | `port_protocol_rejects_broken_modes` | 上流が開いている間の `cancel` で要素を残す壊した遷移を再生が退ける |

### 2.2 `stage_lifecycle.qnt` → `crates/stream/kernel/tests/stage_lifecycle_mbt_test.rs`

- 再生登録予定：`mbt-replays/stream-stage-lifecycle.json`
- 対象 Rust 実装：`fraktor-stream-kernel-domain::stage_shutdown`＋`fraktor-stream-kernel::kernel::interpreter::GraphInterpreter`

| Quint `run` | 種別 | Stage 1B Rust 再生テスト関数 | 検証内容・壊した版（負の対照） |
|---|---|---|---|
| `normalPortCloseFinalizesStageTest` | 正の証人 | `stage_lifecycle_runs_replay_on_interpreter` | `preStart`→全ポート閉鎖→`postStop` 1 回のみ |
| `keepGoingDelaysFinalizationUntilClearedTest` | 正の証人 | `stage_lifecycle_runs_replay_on_interpreter` | `setKeepGoing(true)` 中の終了保留と `false` 解除時の終了 |
| `completeStageClosesBothPortsAndFinalizesTest` | 正の証人 | `stage_lifecycle_runs_replay_on_interpreter` | `completeStage` による全ポート閉鎖・`keepGoing` 解除・正常終了 |
| `failStageClosesBothPortsAndMarksFailedTest` | 正の証人 | `stage_lifecycle_runs_replay_on_interpreter` | `failStage` による全ポート閉鎖・出力失敗化・終了 |
| `bugDoublePreStartTest` | 負の対照 | `stage_lifecycle_rejects_broken_modes`（`double_pre_start`） | 二重 `preStart` を再生が退ける |
| `bugDoublePostStopTest` | 負の対照 | `stage_lifecycle_rejects_broken_modes`（`double_post_stop`） | 二重 `postStop` を再生が退ける |
| `bugFinalizeBeforePreStartTest` | 負の対照 | `stage_lifecycle_rejects_broken_modes`（`finalize_before_start`） | 未開始ステージの終了を再生が退ける |
| `bugFinalizeWhileKeepGoingTest` | 負の対照 | `stage_lifecycle_rejects_broken_modes`（`finalize_while_keep_going`） | `keepGoing` 維持中の終了を再生が退ける |
| `bugHandlerAfterStopTest` | 負の対照 | `stage_lifecycle_rejects_broken_modes`（`handler_after_stop`） | 終了後ハンドラ呼び出しを再生が退ける |
| `bugFailWithoutClosingOutTest` | 負の対照 | `stage_lifecycle_rejects_broken_modes`（`fail_without_close_out`） | 出力未閉鎖のまま失敗化する壊した遷移を再生が退ける |

### 2.3 `virtual_publisher.qnt` → `crates/stream/kernel/tests/virtual_publisher_mbt_test.rs`

- 再生登録予定：`mbt-replays/stream-virtual-publisher.json`
- 対象 Rust 実装：`fraktor-stream-kernel::kernel::boundary::VirtualPublisher`

| Quint `run` | 種別 | Stage 1B Rust 再生テスト関数 | 検証内容・壊した版（負の対照） |
|---|---|---|---|
| `subscribeBeforeRegisterAttachesOnceTest` | 正の証人 | `virtual_publisher_runs_replay` | `subscribe` 先行→`register_publisher`→2 人目拒否 |
| `registerBeforeSubscribeAttachesOnceTest` | 正の証人 | `virtual_publisher_runs_replay` | `register_publisher` 先行→`subscribe`→2 人目拒否 |
| `cancelTimeoutBeforeRegisterRejectsLaterUserTest` | 正の証人 | `virtual_publisher_runs_replay` | 未登録時 `CancelTermination`→後の利用者拒否 |
| `cancelTimeoutAfterRegisterRejectsLaterUserTest` | 正の証人 | `virtual_publisher_runs_replay` | 登録後 `CancelTermination`→後の利用者拒否 |
| `warnTimeoutAllowsSubsequentSubscriptionTest` | 正の証人 | `virtual_publisher_runs_replay` | `WarnTermination` 後の正常購読 |
| `bugAcceptSecondSubscriberTest` | 負の対照 | `virtual_publisher_rejects_broken_modes`（`accept_second`） | 2 人目を受け入れる壊した版を再生が退ける |
| `bugSubscribeAfterCancelTimeoutTest` | 負の対照 | `virtual_publisher_rejects_broken_modes`（`accept_after_timeout`） | `CancelTermination` 後の購読を受け入れる壊した版を退ける |
| `bugDeliverOnSubscribeWithoutPublisherTest` | 負の対照 | `virtual_publisher_rejects_broken_modes`（`subscribe_without_pub`） | 実 Publisher 未登録で接続成立とする壊した版を退ける |
| `bugKeepPublisherStateAfterSubscribeTest` | 負の対照 | `virtual_publisher_rejects_broken_modes`（`keep_publisher_ref`） | 接続後に `Inert` へ遷移しない壊した版を退ける |

### 2.4 `boundary_demand.qnt` → `crates/stream/kernel/tests/boundary_demand_mbt_test.rs`

- 再生登録予定：`mbt-replays/stream-boundary-demand.json`
- 対象 Rust 実装：`fraktor-stream-kernel-domain::boundary_demand`＋`fraktor-stream-kernel::kernel::boundary::{BatchingActorInputBoundary, ActorOutputBoundary}`

| Quint `run` | 種別 | Stage 1B Rust 再生テスト関数 | 検証内容・壊した版（負の対照） |
|---|---|---|---|
| `singleSourceRequestOneDeliverAndCompleteTest` | 正の証人 | `boundary_demand_runs_replay` | `request(1)`→1 件配送→完了（要求前の非配送を含む） |
| `inputBoundaryPrefetchAndBatchReplenishTest` | 正の証人 | `boundary_demand_runs_replay` | 初期 `size` 先行要求と `max(1, size/2)` バッチ補充 |
| `outputDemandSaturatesAndDecrementsOnDeliveryTest` | 正の証人 | `boundary_demand_runs_replay` | `i64::MAX` 飽和（Quint では有限抽象 `MAX_DEMAND = 10`）と配送ごとの 1 減算、キャンセル後の停止 |
| `nonPositiveRequestCancelsAndFailsTest` | 正の証人 | `boundary_demand_runs_replay` | `elements < 1` によるキャンセル＋失敗終了 |
| `bugInputBufferOverrunTest` | 負の対照 | `boundary_demand_rejects_broken_modes`（`buffer_overrun`） | 容量超過を許す壊した版を退ける |
| `bugOverRequestBeyondBufferTest` | 負の対照 | `boundary_demand_rejects_broken_modes`（`over_request`） | 容量予算を超える補充を退ける |
| `bugDeliverWithoutDemandTest` | 負の対照 | `boundary_demand_rejects_broken_modes`（`deliver_without_demand`） | 要求 0 での `on_next` 送出を退ける |
| `bugDemandOverflowWrapsNegativeTest` | 負の対照 | `boundary_demand_rejects_broken_modes`（`demand_overflow_wraps`） | 加算溢れを飽和させず負へ折り返す壊した版を退ける |
| `bugDeliverAfterCancelTest` | 負の対照 | `boundary_demand_rejects_broken_modes`（`deliver_after_cancel`） | キャンセル後の `on_next` 送出を退ける |
| `bugNonPositiveRequestLeavesOpenTest` | 負の対照 | `boundary_demand_rejects_broken_modes`（`non_positive_stays_open`） | 1 未満要求で開いたままにする壊した版を退ける |

---

## 3. `fraktor-stream-kernel-domain` Lean 4 定理証明対象設計

`fraktor-stream-kernel-domain`（no_std・外部依存なし・`publish = false`）に配置し、Stage 1B で Charon・Aeneas により `tools/lean/` へ抽出して `sorry` なしで証明する純粋判定と定理文を以下に定める。

### 3.1 証明対象一覧と定理文

| モジュール（`crates/stream/kernel-domain/src/`） | 純粋関数・値型 | 原典 `file:line` | Lean 4 定理文（概要） |
|---|---|---|---|
| `port_state.rs` | `PortState`、`pull_in`、`deliver_pull`、`push_out`、`deliver_push`、`complete_out`、`fail_out`、`cancel_in`、`decode_event` | `GraphInterpreter.scala:46-58,646-700,884-935`、`GraphStage.scala:735-752,872-893` | 1. `theorem pull_preserves_phase_exclusivity`: 活性相が高々 1 つの状態から `pull_in` が成功した後の状態も活性相が高々 1 つ。<br>2. `theorem push_requires_out_ready`: `push_out` が `Ok` を返すならば入力状態は `OutReady` かつ未閉鎖。<br>3. `theorem decode_never_push_after_cancel`: `InClosed` が立った状態に対して `decode_event` は `PortEvent.Push` を返さない。<br>4. `theorem decode_push_before_close`: `OutClosed ∧ Pushing ∧ ¬InClosed` が同時に立つとき `decode_event` は `PortEvent.PushAndReenqueueClose` を返す。<br>5. `theorem fail_sets_out_closed`: `fail_out` 後の状態で `InFailed` が立つならば必ず `OutClosed` が立つ。 |
| `boundary_demand.rs` | `request_batch_size(buf_size)`、`dequeue_replenish(batch_rem, batch_size, upstream_completed)`、`add_demand_saturating(current, n)`、`consume_demand(current)` | `ActorGraphInterpreter.scala:174,209-223,295-299,457-461,584-594` | 1. `theorem batch_size_bounds`: `size > 0` に対して `1 ≤ request_batch_size size ∧ request_batch_size size ≤ size`。<br>2. `theorem replenish_preserves_budget`: `batch_rem ≤ batch_size` かつ予算不変条件を満たすとき、`dequeue_replenish` 後も `in_flight + buf_count ≤ buf_size`。<br>3. `theorem saturating_demand_never_negative`: `n ≥ 1` かつ `d ≥ 0` のとき `d ≤ add_demand_saturating d n ≤ i64::MAX`。<br>4. `theorem consume_demand_decrements_positive`: `d > 0` に対して `consume_demand d = d - 1`（原典 `ActorGraphInterpreter.scala:458` の減算契約）。<br>5. `theorem non_positive_request_rejected`: `n < 1` に対して `validate_request n = Err(NonPositiveRequest)`。 |
| `input_buffer_config.rs` | `validate_input_buffer_sizes(initial, max)` | `ActorMaterializer.scala:259-265`、`ActorGraphInterpreter.scala:162-163` | 1. `theorem valid_buffer_is_power_of_two`: `validate_input_buffer_sizes initial max = Ok cfg` ならば `initial > 0 ∧ initial ≤ max ∧ isPowerOfTwo max`。<br>2. `theorem zero_or_exceeding_rejected`: `initial = 0 ∨ initial > max ∨ ¬isPowerOfTwo max` ならば `Err` を返す。 |
| `cancellation_strategy.rs` | `resolve_cancellation_outcome(strategy, cause)` | `GraphStage.scala:932-955` | 1. `theorem complete_strategy_never_fails`: `CompleteStage` は任意の `cause` に対して `StageOutcome.Complete` を返す。<br>2. `theorem fail_strategy_always_fails`: `FailStage` は任意の `cause` に対して `StageOutcome.Fail(cause)` を返す。<br>3. `theorem propagate_failure_distinguishes_normal_cancel`: `PropagateFailure` は `NoMoreElementsNeeded`・`StageWasCompleted` で `Complete`、その他で `Fail(cause)` を返す。 |
| `stage_shutdown.rs` | `ShutdownCounter`（`complete_connection`、`set_keep_going`、`is_completed`） | `GraphInterpreter.scala:60-61,253,825-858` | 1. `theorem not_completed_while_keep_going`: `keep_going = true` の間 `is_completed = false`。<br>2. `theorem completed_iff_zero_and_not_keep_going`: `is_completed = true ↔ active_ports = 0 ∧ keep_going = false`。<br>3. `theorem disable_keep_going_triggers_only_when_was_set`: `keep_going = false` への再解除は二重の終了予定化を起こさない（`GraphInterpreter.scala:849-856`）。 |

### 3.2 `Lean 対象外` の分類と厳格 4 類に基づく根拠

オーナー方針（厳格 4 類：①内部可変性・ロック・スレッド・並行・スケジューラ駆動、②I/O・FFI・外部環境アダプタ、③CI・スクリプト・文書・テストハーネスのみ、④薄い委譲・型配線）に従い、4 つの `.qnt` の項目のうち純粋判定へ切り出せないもののみを `Lean 対象外` とする。

| `.qnt` | `Lean` legacy-1884（Stage 1B で `fraktor-stream-kernel-domain` へ切り出し Lean 4 証明） | `Lean 対象外`（厳格 4 類根拠＋代替検証） |
|---|---|---|
| `port_protocol.qnt` | `atMostOneActivePhase`, `noPushWithoutPull`, `noPushDeliveredAfterCancel`, `pendingPushDeliveredBeforeClose`, `terminalSignalAtMostOnce`, `failedFlagRequiresOutClosed`, `pullIn`, `deliverPull`, `pushOut`, `deliverPush`, `completeOut`, `failOut`, `cancelIn`, `deliverCancel`, `deliverCompleteOrFail`, `dropStaleClosedEvent` | `idle`（④モデル終端の stutter 補助。Quint/Apalache が検証） |
| `stage_lifecycle.qnt` | `noFinalizationWhilePortsOpenOrKeepGoing`, `failStageMarksOutClosed`, `closeInPort`, `closeOutPort`, `enableKeepGoing`, `disableKeepGoing`, `completeStageAction`, `failStageAction` | `preStartAtMostOnce`, `postStopAtMostOnce`, `postStopRequiresPreStart`, `noHandlerBeforeStartOrAfterStop`, `preStartStage`, `finalizeStageAction`, `idle`（①GraphInterpreter 内のステージ寿命・可変ハンドラ表駆動の順序性質。Quint/Apalache＋Stage 1B MBT が検証） |
| `virtual_publisher.qnt` | なし（全状態遷移がスレッド境界のロック／原子的 CAS とタイマ駆動の競合解決に属するため） | `atMostOneRealSubscriber`, `noRealSubscriberAfterCancelTimeout`, `realSubscriberRequiresPublisher`, `inertAfterRealSubscription`, `userSubscribeFirst`, `userSubscribeAfterRegister`, `userSubscribeRejected`, `registerPublisherFirst`, `registerPublisherAfterSubscribe`, `timeoutCancelEmpty`, `timeoutCancelWithPublisher`, `timeoutWarn`, `idle`（①島スレッド・利用者スレッド・スケジューラタイマ間の並行競合と閉区間ロック／CAS 順序の性質。Quint/Apalache＋Stage 1B MBT が検証） |
| `boundary_demand.qnt` | `inputBufferNeverOverruns`, `inputRequestedMatchesBufferBudget`, `outputNoDeliveryWithoutDemand`, `outputDemandWithinBounds`, `outputNoDeliveryAfterCancel`, `outputNonPositiveRequestFailsAndCancels`, `inReceiveSubscribe`, `inReceiveNext`, `inDequeueToStage`, `inCompleteUpstream`, `inCancelDownstream`, `outRequestAny`, `outRequestNonPositive`, `outDeliverNext`, `outCompleteUpstream`, `outCancelDownstream` | `idle`（④モデル終端の stutter 補助。Quint/Apalache が検証） |
