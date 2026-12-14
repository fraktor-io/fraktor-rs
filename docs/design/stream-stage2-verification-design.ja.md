# stream 段 2 形式検証・MBT・Lean 4・SpecKit 設計（#1886）

[English](stream-stage2-verification-design.md) | 日本語

- 対象 Issue：#1886（親 #1842、stream 段 2A 順方向仕様鎖先行 → 段 2B 実装）
- 原典固定版：Apache Pekko `v2.0.0`（commit `9fbd2283b1cf701c90a1223bf621942c191db61f`）
- 参照計画：`docs/design/stream-port-plan.md`、`docs/design/stream-stage1-verification-design.md`、`docs/design/stream-exclusion-inquiry/bundle2-tck-rules.md`
- 範囲制約：本段 2A は `specs/requirements/`・`crates/fraktor-stream-kernel/specs/`・`quint-verify/`・`docs/design/` のみで完結させ、Classic `impl Actor` には一切触れない。

---

## 1. 順方向仕様鎖とクリーンルーム Quint 仕様の対応

`tools/requirements-trace/requirements_trace.py` の 1 領域 = 1 `.qnt` 規則に従い、段 2A では `graph_interpreter` 領域（コード `SGI`）を新設し、既存の `port_protocol`（`SPP`）と `stage_lifecycle`（`SSL`）を段 2 完全範囲へ拡張した。

### 1.1 領域とクリーンルーム Quint 仕様

| 領域（`specs/requirements/<domain>/`） | コード | クリーンルーム `.qnt` | `quint-verify/*.json` | 段 2A での位置づけ | 主な原典 `file:line` |
|---|---|---|---|---|---|
| `graph_interpreter` | `SGI` | `crates/fraktor-stream-kernel/specs/graph_interpreter.qnt` | `quint-verify/graph_interpreter.json` | 新設：`eventLimit`・`chasing`・失敗伝搬・監督・複数ステージ寿命・TCK 束 2 連動不変条件 | `GraphInterpreter.scala:241-263,341-410,454-580,646-728,752-935`、`Supervision.scala:20-99` |
| `port_protocol` | `SPP` | `crates/fraktor-stream-kernel/specs/port_protocol.qnt` | `quint-verify/port_protocol.json` | 追補：`chasedPush` / `chasedPull` スロットと終端信号による追従中止・キュー復帰（`SRS-SPP-003`・`EARS-SPP-007..008`） | `GraphInterpreter.scala:870-935`、`ChasingEventsSpec.scala:101-129`、`GraphInterpreterPortsSpec.scala:27-96` |
| `stage_lifecycle` | `SSL` | `crates/fraktor-stream-kernel/specs/stage_lifecycle.qnt` | `quint-verify/stage_lifecycle.json` | 完全化：保留 `Emitting` による `EmittingCompletion` 延期と `failStage` 即時打切り（`SRS-SSL-003`・`EARS-SSL-007..008`）＋`KeepGoingStageSpec` 全 4 ケース結線 | `GraphStage.scala:910-979,1241-1270`、`GraphStageLogicSpec.scala:193-241`、`KeepGoingStageSpec.scala:106-216` |

### 1.2 段 2 対象原典 Spec 全 11 件の対応表

| # | 原典 Spec（Pekko v2.0.0） | 静的ケース数 | 担当領域（`links.yaml`） | Stage 2B 移植先と方針 |
|---:|---|---:|---|---|
| 1 | `ChasingEventsSpec` | 3 | `graph_interpreter`（`SCN-SGI-002`）＋`port_protocol`（`SCN-SPP-004..005`） | `crates/fraktor-stream-kernel/tests/chasing_events_spec.rs` |
| 2 | `GraphInterpreterFailureModesSpec` | 9 | `graph_interpreter`（`SCN-SGI-003`, `SCN-SGI-006`） | `crates/fraktor-stream-kernel/tests/graph_interpreter_failure_modes_spec.rs` |
| 3 | `GraphInterpreterPortsSpec` | 31 | `graph_interpreter`＋`port_protocol`（`chasing = false / true` 両経路） | `crates/fraktor-stream-kernel/tests/graph_interpreter_ports_spec.rs` |
| 4 | `GraphInterpreterSpec` | 14 | `graph_interpreter`（`SCN-SGI-001`, `SCN-SGI-005`, `SCN-SGI-006`） | `crates/fraktor-stream-kernel/tests/graph_interpreter_spec.rs` |
| 5 | `GraphStageLogicSpec` | 17 | `graph_interpreter`（`SCN-SGI-005`, `GAP-SGI-002..003`）＋`stage_lifecycle`（`SCN-SSL-005`） | `crates/fraktor-stream-kernel/tests/graph_stage_logic_spec.rs` |
| 6 | `InstrumentationPointsSpec` | 1 | `graph_interpreter`（`GAP-SGI-001`） | **段 2 代替試験対象**：JVM OpenTelemetry Java Agent 向けリフレクション検査の代わりに、`GraphInterpreter::process_push` 相当の計装境界フック呼び出し（push ごとに 1 回・コンテキスト伝搬点として不変）を Rust 試験 `instrumentation_points_spec.rs` で検証する |
| 7 | `InterpreterSpec` | 24 | `graph_interpreter` | `crates/fraktor-stream-kernel/tests/interpreter_spec.rs` |
| 8 | `InterpreterStressSpec` | 5 | `graph_interpreter`（`SCN-SGI-001`） | `crates/fraktor-stream-kernel/tests/interpreter_stress_spec.rs`（`#[ignore = "..."]` を付けず、通常 CI 時間内で完走する規模＋長鎖検証に整理） |
| 9 | `InterpreterSupervisionSpec` | 9 | `graph_interpreter`（`SCN-SGI-004`） | `crates/fraktor-stream-kernel/tests/interpreter_supervision_spec.rs` |
| 10 | `KeepGoingStageSpec` | 4 | `stage_lifecycle`（`SCN-SSL-001..004, 006`） | `crates/fraktor-stream-kernel/tests/keep_going_stage_spec.rs` |
| 11 | `LifecycleInterpreterSpec` | 13 | `graph_interpreter`（`SCN-SGI-005`, `SCN-SGI-006`） | `crates/fraktor-stream-kernel/tests/lifecycle_interpreter_spec.rs` |

### 1.3 TCK 束 2（`bundle2-tck-rules.md`）連動不変条件の対応

`docs/design/stream-exclusion-inquiry/bundle2-tck-rules.md` が `graph_interpreter.qnt` へ割り当てた 6 つの不変条件をすべて同名で `graph_interpreter.qnt` に定義し、`invariant` の連言へ組み込んだ。

| TCK 束 2 規則 | `graph_interpreter.qnt` 不変条件名 | 本モデルで検査する範囲・代替検証との分担 | 対応シナリオ・EARS |
|---|---|---|---|
| `other_harness_and_processor`（上流 `onError` 即時伝搬） | `upstreamErrorPropagatesDownstream` | 上流失敗が下流失敗へ伝搬すること（実配信順は Stage 2B MBT・`GraphInterpreterFailureModesSpec`） | `SCN-SGI-003` / `EARS-SGI-006` |
| `spec202`（非同期境界ディスパッチ） | `asyncBoundaryDispatch` | 島内の追従予算が有界（`0 <= chaseCounter <= CHASE_LIMIT`）で push/pull スロットが独立に管理されること（島間の非同期ディスパッチ自体は Stage 3 `ActorGraphInterpreterSpec`・`boundary_demand.qnt` で検証） | `SCN-SGI-002` / `EARS-SGI-003` |
| `spec207`（単一島直列化） | `singleIslandSerialized` | 単一島内で同時実行ハンドラが高々 1（`concurrentHandlers <= 1`）であること | `SCN-SGI-003` / `EARS-SGI-006` |
| `spec211`（happens-before 順序保持） | `happensBeforePreserved` | ステージ寿命の順序（`preStart` 先行）と再投入終端の単一配送（`terminalDeliveredCount <= 1`）を検査。スレッド間メモリ happens-before 自体は Rust のチャネル/`Mutex` 同期と Stage 3 境界テストで保証 | `SCN-SGI-003` / `EARS-SGI-006..007` |
| `spec304`（`request` 非ブロッキング・有界実行） | `nonBlockingRequest` | キュー取り出し数が `eventLimit` 以内に収まる有界実行を検査。I/O 待機やブロッキング不在自体は `no_std` 島設計・Stage 2B 同期呼び出し試験および TCK 代替 Rust 試験で検証 | `SCN-SGI-001` / `EARS-SGI-001` |
| `spec305`（`cancel` 非ブロッキング・信号保存） | `nonBlockingCancel` | 追従中キャンセルによる終端信号のキュー復帰・非消失を検査。呼び出し非ブロッキング性自体は `no_std` 島設計・Stage 2B 同期呼び出し試験で検証 | `SCN-SGI-002` / `EARS-SGI-003` |

---

## 2. Stage 2B 向け 1:1 Rust MBT 再生設計

Stage 2B では `mbt-replays/stream-graph-interpreter.json` を新設し、既存の `mbt-replays/stream-port-protocol.json` と `mbt-replays/stream-stage-lifecycle.json` に段 2 追補分の再生テストを追加する。

### 2.1 `graph_interpreter.qnt` → `crates/fraktor-stream-kernel/tests/graph_interpreter_mbt_test.rs`

- 再生登録予定：`mbt-replays/stream-graph-interpreter.json`
- 対象 Rust 実装：`fraktor-stream-kernel-domain::{port, lifecycle, supervision}`＋`fraktor-stream-kernel::kernel::interpreter::GraphInterpreter`

| Quint `run` | 種別 | Stage 2B Rust 再生テスト関数 | 検証内容・負の対照 |
|---|---|---|---|
| `eventLimitSuspendsAndResumesFairlyTest` | 正の証人 | `graph_interpreter_runs_replay` | `execute(event_limit)` の有界打ち切り、`is_suspended()`、再実行での公平回収 |
| `chasedTerminalReenqueuesSafelyTest` | 正の証人 | `graph_interpreter_runs_replay` | chasing 中の終端信号によるスロット解除・キュー復帰・配送 |
| `handlerFailureAbortsChaseAndPropagatesTest` | 正の証人 | `graph_interpreter_runs_replay` | `report_stage_error` による `fail_stage`・chasing 中止・上流キャンセル・下流失敗伝搬 |
| `supervisionResumeRestartStopTest` | 正の証人 | `graph_interpreter_runs_replay` | `Resume` / `Restart` / `Stop` の 3 指示と状態遷移一致 |
| `orderedInitAndCascadingFinalizationTest` | 正の証人 | `graph_interpreter_runs_replay` | `init` の順序起動、カスケード終了、`is_completed()` |
| `postStopFailureIsolatedAndFinishReleasesAllTest` | 正の証人 | `graph_interpreter_runs_replay` | `post_stop` 失敗隔離と `finish()` による全ステージ・接続参照解放 |
| `bugExceedEventLimitTest` | 負の対照 | `graph_interpreter_rejects_broken_modes`（`exceed_event_limit`） | `event_limit` 超過を許す壊したループを退ける（Apalache `mutantStep` 対象） |
| `bugExceedChaseLimitTest` | 負の対照 | `graph_interpreter_rejects_broken_modes`（`exceed_chase_limit`） | `chase_limit` 超過を許す壊した追従を退ける |
| `bugLoseChasedTerminalTest` | 負の対照 | `graph_interpreter_rejects_broken_modes`（`lose_chased_terminal`） | 追従中終端でキューへ戻さない壊した遷移を退ける |
| `bugFailWithoutAbortChaseTest` | 負の対照 | `graph_interpreter_rejects_broken_modes`（`fail_without_abort_chase`） | 失敗時に追従を止めない壊した `report_stage_error` を退ける |
| `bugResumeClosesStageTest` | 負の対照 | `graph_interpreter_rejects_broken_modes`（`resume_closes_stage`） | `Resume` でポートを閉じてしまう壊した監督を退ける |
| `bugConcurrentHandlersInIslandTest` | 負の対照 | `graph_interpreter_rejects_broken_modes`（`concurrent_handlers`） | 単一島内で複数ハンドラ同時実行を許す壊した状態を退ける |
| `bugFinalizeUnstartedStageTest` | 負の対照 | `graph_interpreter_rejects_broken_modes`（`finalize_unstarted`） | 未開始ステージを `post_stop` する壊した走査を退ける |
| `bugAbortOnPostStopFailureTest` | 負の対照 | `graph_interpreter_rejects_broken_modes`（`abort_on_post_stop_failure`） | `post_stop` 失敗で後続解放を打ち切る壊した `finish` を退ける |
| `bugCompletedWhileSuspendedTest` | 負の対照 | `graph_interpreter_rejects_broken_modes`（`completed_while_suspended`） | キュー残余ありで `is_completed` を真にする壊した判定を退ける |

### 2.2 既存 MBT テストへの段 2B 追補

| 既存テスト | 追加する Quint `run` | 検証内容 |
|---|---|---|
| `port_protocol_mbt_test.rs` | `chasedPushThenCompleteReenqueuesTest`, `chasedPushThenFailReenqueuesTest`, `chasedPullThenCancelReenqueuesTest`, `bugLoseCloseOnChasedPushTest`, `bugLoseCancelOnChasedPullTest` | chasing 経路での `complete` / `fail` / `cancel` によるキュー復帰と負の対照 |
| `stage_lifecycle_mbt_test.rs` | `deferredEmitCompletesAfterFlushTest`, `failStageAbortsPendingEmitTest`, `bugCloseOutWhilePendingEmitTest`, `bugFailLeavesPendingEmitTest` | 保留 `Emitting` 中の `complete_stage` 延期（`EmittingCompletion`）と `fail_stage` 即時打切り |

---

## 3. `GraphInterpreterSpecKit` 設計（Stage 2B）

原典 `stream-testkit/src/test/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreterSpecKit.scala` に従い、ActorSystem・Materializer を起動せずに `no_std` の `fraktor-stream-kernel` 公開面だけで `GraphInterpreter` を駆動・観測する試験ハーネスを `crates/fraktor-stream-kernel/tests/support/graph_interpreter_spec_kit.rs`（および必要に応じて test-only helper module）として構成する。

### 3.1 構成要素と責務

| コンポーネント | 原典対応 | 責務・インターフェース |
|---|---|---|
| `InterpreterTestEvent` | `TestEvent` (`RequestOne`, `OnNext`, `OnComplete`, `OnError`, `Cancel`, `PreStart`, `PostStop`) | 境界プローブとステージが記録する観測イベント列挙型。`last_events()` で直前ステップ以降の集合を取り出して空にする |
| `UpstreamProbe<T>` | `UpstreamBoundaryStageLogic` / `UpstreamProbe` | 0-in 1-out の境界 `StageLogic`。`on_next(elem)`・`on_next_and_complete(elem)`・`on_complete()`・`on_error(err)` を `event_limit` 指定付きで実行し、受けた `on_pull` / `on_downstream_finish` を `InterpreterTestEvent` に記録する |
| `DownstreamProbe<T>` | `DownstreamBoundaryStageLogic` / `DownstreamProbe` | 1-in 0-out の境界 `StageLogic`。`request_one()`・`cancel(cause)` を `event_limit` 指定付きで実行し、受けた `on_push` / `on_upstream_finish` / `on_upstream_failure` を記録する |
| `InterpreterBuilder` | `TestSetup::builder(...)` | ステージと境界プローブを登録し、`(out_stage, out_port) -> (in_stage, in_port)` で接続を構築して `GraphInterpreter` を生成・`init()` する |
| `OneBoundedSetup` / `OneBoundedSetupWithDecider` | `OneBoundedSetup` / `OneBoundedSetupWithDecider` | 1-in 1-out ステージ列の前後へ `UpstreamProbe` と `DownstreamProbe` を直列接続するショートカット。`Supervision::Decider` を属性として全ステージへ配布する |
| `PortTestSetup` | `PortTestSetup(chasing: Boolean)` | 1 接続の両端（`out` / `in`）へ直接 `push` / `pull` / `grab` / `complete` / `fail` / `cancel` を発行し、`chasing = false`（`chase_limit = 0`）と `chasing = true`（`chase_limit = 16`）の両方で全 31 ケースを駆動する |
| `FailingStageSetup` | `FailingStageSetup` | `on_pull`・`on_push`・`on_upstream_finish`・`on_upstream_failure`・`on_downstream_finish`・`pre_start`・`post_stop` の各フックに意図的失敗（`Err(StreamError)` および std panic）を注入する |
| `FuzzingSeed` | `fuzzingMode: Boolean` | `GraphInterpreter::with_fuzzing_seed(seed: u64)` により `dequeue()` のランダムスワップを決定論的に再現可能にし、CI での非決定性フレークを防ぐ |

### 3.2 `GraphInterpreter` 公開面の追加（Stage 2B）

- `GraphInterpreter::execute(&mut self, event_limit: usize) -> usize`（返却値：未使用の `events_remaining`、原典 `GraphInterpreter.scala:491,579` と一致）
- `GraphInterpreter::is_suspended(&self) -> bool`（`queue_head != queue_tail`）
- `GraphInterpreter::is_completed(&self) -> bool`（`running_stages == 0 && !self.is_suspended()`）
- `GraphInterpreter::finish(&mut self)`（未終了ステージの `post_stop` 実行・失敗隔離・全ステージおよび接続スロット参照解放）
- `GraphInterpreter::to_snapshot(&self) -> RunningInterpreterSnapshot`（`<completed>` ラベル・接続状態 `ShouldPull` / `ShouldPush` / `Closed` の出力）

---

## 4. 統一失敗契約 `Result<_, StreamError>` 適用方針

Stage 1B（PR #2220）で確定した `fraktor-stream-kernel` の統一失敗契約を段 2B の全インタープリタ経路へ一貫適用する。なお、Classic `impl Actor` には一切触れない。

| 失敗発生点 | 契約・捕捉経路 | `GraphInterpreter` の振る舞い |
|---|---|---|
| `InHandler` / `OutHandler`（`on_push`, `on_pull`, `on_upstream_finish`, `on_upstream_failure`, `on_downstream_finish`） | `Result<(), StreamError>` を返す。std 環境では `ExecutionHost::catch` による panic 安全網を被せて `StreamError` へ変換する | `Err(err)` を `report_stage_error(err)` へ渡し、`LogLevels` 属性に従ってログ記録 → `active_stage.fail_stage(err)` → `chase_counter = 0` かつ `chased_push` / `chased_pull` をキューへ戻す |
| `pre_start` | `Result<(), StreamError>`＋std panic 安全網 | 失敗時はログ記録後に `logic.fail_stage(err)` を呼び、`initialized_stages` を進めて `after_stage_has_run` で終了処理を行う |
| `post_stop` | `Result<(), StreamError>`＋std panic 安全網 | 失敗時はログ記録のみ行って握り潰し、後続ステージの終了処理および `finish()` による参照解放を止めない（`GraphInterpreterFailureModesSpec`・`LifecycleInterpreterSpec`） |
| 監督対応演算子（`Map`・`Expand` 等） | 既定クロージャの panic（std）および `try_*` の `Err` を `StreamError` 化して `Supervision::Decider` へ渡す | `Directive::Resume` は要素を破棄してポートを開いたまま次要求へ進み、`Directive::Restart` は演算子状態を初期化して継続し、`Directive::Stop` は `fail_stage(err)` で上流キャンセル＋下流失敗伝搬を行う |
| プロトコル違反（二重 `pull`・未要求 `push`・未到着 `grab`） | `PortProtocolError` を返すドメイン判定（`StageContext::pull` / `push` / `grab`） | `GraphInterpreterPortsSpec` は `Err(PortProtocolError::...)` として観測し、ハンドラから `?` で返された場合は `StreamError` 経由で `report_stage_error` へ合流する |

---

## 5. `fraktor-stream-kernel-domain` Lean 4 純粋判定対象設計（Stage 2B）

Stage 1B で構築した `crates/fraktor-stream-kernel-domain`（`#![no_std]`・外部依存なし・`tools/lean/StreamDomain/`）へ、段 2 で追加される純粋ドメイン判定を切り出し、Stage 2B で Charon・Aeneas 抽出＋Lean 4 `sorry` ゼロ証明を行う。

### 5.1 Stage 2B で追加する純粋判定と定理文

| モジュール（`crates/fraktor-stream-kernel-domain/src/`） | 純粋関数・値型 | 原典 `file:line` | Lean 4 定理文（概要） |
|---|---|---|---|
| `port/port_state.rs`（拡張） | `PortChaseState`、`pull_in_chased`、`push_out_chased`、`complete_out_with_chase`、`fail_out_with_chase`、`cancel_in_with_chase` | `GraphInterpreter.scala:870-935` | 1. `theorem complete_aborts_chased_push`: `chased_push = true` の状態で `complete_out_with_chase` を呼ぶと `chased_push' = false ∧ enqueue = true`。<br>2. `theorem fail_aborts_chased_push`: `chased_push = true ∧ ¬in_closed` で `fail_out_with_chase` を呼ぶと `chased_push' = false ∧ enqueue = true ∧ out_closed' = true ∧ in_failed' = true`。<br>3. `theorem cancel_aborts_chased_pull`: `chased_pull = true ∧ ¬out_closed` で `cancel_in_with_chase` を呼ぶと `chased_pull' = false ∧ enqueue = true ∧ in_closed' = true`。 |
| `interpreter/event_budget.rs`（新設） | `EventBudget`（`consume_one`, `initial_chase_budget(chase_limit, remaining)`）、`ChaseBudget`（`try_consume`） | `GraphInterpreter.scala:241,497-503,870-882` | 1. `theorem consume_never_exceeds_limit`: `consume_one` は `remaining > 0` のときのみ成功し、`processed' ≤ limit`。<br>2. `theorem chase_budget_bounded_by_both`: `initial_chase_budget chase_limit remaining ≤ chase_limit ∧ initial_chase_budget chase_limit remaining ≤ remaining`。<br>3. `theorem fuzzing_zero_chase_never_consumes`: `chase_limit = 0` のとき `try_consume` は常に `false`。 |
| `lifecycle/emitting_state.rs`（新設） | `EmittingLifecycleState`（`on_complete_stage`, `on_flush_emit`, `on_fail_stage`） | `GraphStage.scala:910-914,957-978,1241-1247` | 1. `theorem complete_defers_while_emitting`: `pending_emit = true` のとき `on_complete_stage` は `out_closed' = false ∧ deferred_complete' = true`。<br>2. `theorem flush_closes_when_deferred`: `pending_emit = true ∧ deferred_complete = true` で `on_flush_emit` を呼ぶと `pending_emit' = false ∧ out_closed' = true`。<br>3. `theorem fail_aborts_emitting`: 任意の状態から `on_fail_stage` を呼ぶと `pending_emit' = false ∧ out_closed' = true ∧ out_failed' = true`。 |
| `supervision/supervision_outcome.rs`（新設） | `resolve_supervision_outcome(directive)` → `SupervisionOutcome::{DropAndPull, ResetAndPull, FailStage}` | `Supervision.scala:20-99` | 1. `theorem resume_keeps_stage_open`: `resolve_supervision_outcome Resume = DropAndPull`（閉鎖しない）。<br>2. `theorem restart_resets_and_keeps_open`: `resolve_supervision_outcome Restart = ResetAndPull`。<br>3. `theorem stop_fails_stage`: `resolve_supervision_outcome Stop = FailStage`。 |

### 5.2 `Lean 対象外` の分類（厳格 4 類に基づく根拠）

| 対象 | 厳格 4 類の根拠 | 代替検証 |
|---|---|---|
| `GraphInterpreter` のイベントループ・可変ハンドラ表ディスパッチ・`after_stage_has_run` カスケード走査・`finish()` 参照解放 | ① 内部可変状態・動的ディスパッチ（`Box<dyn InHandler>` / `Box<dyn OutHandler>`）およびコールバック再入順序の性質 | `graph_interpreter.qnt`（Apalache 検証＋`mutantStep`）＋Stage 2B 1:1 Rust MBT＋Pekko 11 Spec 移植 |
| `ExecutionHost::catch` による std panic 捕捉・`LogLevels` ログ出力・`FuzzingSeed` 乱数スワップ | ② 外部実行環境・I/O 境界 | Stage 2B `GraphInterpreterFailureModesSpec`・`InterpreterSupervisionSpec`・`GraphInterpreterPortsSpec` |
| 段 2A の本タスク自体（SRS・EARS・Gherkin・Quint 仕様・設計文書のみ） | ③ CI・スクリプト・文書・仕様モデルのみ（Rust 製品コード未変更） | `requirements_trace.py check --all`・`verify-snapshot`・`quint test`・Spark Apalache・`heavy-queue-remote-check --core-only` |
