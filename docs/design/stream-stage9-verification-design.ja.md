# stream 段 9 検証設計書：順方向仕様鎖・クリーンルーム Quint・MBT・Lean 4 引き継ぎ契約（#1898）

[English](./stream-stage9-verification-design.md) | 日本語

- **対象 Issue**: `#1898`（親: `#1842`、`docs/design/stream-port-plan.md` 段 9）
- **原典固定版**: Apache Pekko `v2.0.0`（commit `9fbd2283b1cf701c90a1223bf621942c191db61f`）
- **対象範囲**: 段 9A（順方向仕様鎖 6 ドメイン・クリーンルーム Quint 6 仕様・`quint-verify/*.json`・`mbt-replays/stream-*.json`）から、段 9B 以降（実装・Lean 4・MBT・Pekko Spec 移植）への引き継ぎ契約。
- **Lean 対象外（段 9A）**: 厳格 4 類 ③。段 9A は仕様・設計文書・Quint 定義だけで、製品の Rust コードを含まない。§3 の純粋な判定の Lean 4 証明は、段 9B 以降の実装 PR で `fraktor-stream-kernel-domain` への切り出しと同時に足す。

---

## 1. 6 ドメイン分割と 9 Spec（100% 割当）

| # | ドメイン名 | `domain_code` | `.qnt`（`crates/fraktor-stream-kernel/specs/`） | `mbt-replays/` | 原典 Spec | 静的ケース数 |
|---:|---|---|---|---|---|---:|
| 1 | `actor_ref_source` | `SAS` | `actor_ref_source.qnt` | `stream-actor-ref-source.json` | `ActorRefSourceSpec` | 18 |
| 2 | `actor_ref_backpressure_source` | `SAP` | `actor_ref_backpressure_source.qnt` | `stream-actor-ref-backpressure-source.json` | `ActorRefBackpressureSourceSpec` | 5 |
| 3 | `actor_ref_sink` | `SAK` | `actor_ref_sink.qnt` | `stream-actor-ref-sink.json` | `ActorRefSinkSpec`・`ActorRefBackpressureSinkSpec` | 13 |
| 4 | `ask_watch` | `SAW` | `ask_watch.qnt` | `stream-ask-watch.json` | `FlowAskSpec`・`FlowWatchSpec` | 14 |
| 5 | `stage_actor_ref` | `SSA` | `stage_actor_ref.qnt` | `stream-stage-actor-ref.json` | `StageActorRefSpec` | 11 |
| 6 | `stream_log` | `SLG` | `stream_log.qnt` | `stream-log.json` | `FlowLogSpec`・`FlowLogWithMarkerSpec` | 20 |
| — | **合計** | — | **6 `.qnt`** | **6 件（`selection_tracking_issue: 1898`）** | **9** | **81** |

- 静的ケース数は `requirements_trace.py snapshot` が原典から拾った数で、`requirements_trace.py check --all` では 6 領域とも「結べた 81、外した 0、ほかの領域 0、穴 0」になる。
- 台帳 `ledger/nodes.yaml` の `StageActorRefSpec` の `test_cases_approx` は 8 だが、原典 v2.0.0 のケースは 11 ある。台帳の数え直しは `#1846` の範囲で、本 PR は台帳に触らない。
- `FlowLogSpec`・`FlowLogWithMarkerSpec` の `debug each element` は scaladsl と javadsl の 4 ケースが同じ名前で、ケース名で結ぶ追跡では 1 行にまとまる。javadsl の除外はオーナーへの伺いの範囲（Issue `#1898` の「やらないこと」）なので、本 PR は除外を決めずに結ぶ。
- 領域の分け方は「1 つのステージ実装（またはステージの組）＝ 1 つの `.qnt`」とした。`Source.actorRef` と背圧つき版は状態（バッファか保留 1 要素か）が違うので分けた。2 つの Sink は postStop の終了の通知を共有するので 1 つにまとめた。`ask` は `watch` と `mapAsync` の合成（`Flow.scala:1517-1535`）なので 1 つにまとめた。

---

## 2. Rust 固有の異常遷移 3 観点（2026-12-10 オーナー承認）の反映

| `.qnt` | ① `pop` 後〜完了前（in-flight / deferred） | ② キュー投入後の未実行 `Drop`（stop / cancel） | ③ コールバック内の再入 |
|---|---|---|---|
| `actor_ref_source` | `popMailbox` と `handleCurrent` を分け、`current` を処理中として持つ | `stopStage` が `mailbox` と `current` を捨て、`refRegistered` を外す（`stopReleasesRefAndQueuedWork`） | push の途中（`pushInProgress`）に再入する `reentrantPull` が同じ要素を 2 回出さない。`tryPush` は push の前に取り出すので、取り出す前に push すると再入で二重に出る（`bugPushBeforeDequeue` → `bugDoublePushOnReentrantPullTest`） |
| `actor_ref_backpressure_source` | 保留中の `pending` と処理中の `current` | 取り消しで `pending` を ack なしで捨てる（`bugAckDroppedPendingOnCancel`） | ack が出ている間（`ackInFlight`）に送り手の次の tell が `reentrantTell` で再入する。保留を空にしてから ack を送るので受け付けられる。ack の後に空にすると再入した要素が Overrun で失敗する（`bugAckBeforeClearingPending` → `reentrantTell`） |
| `actor_ref_sink` | ステージアクターの `stageQueue` に積まれた ack と Terminated（遅れて届く通知） | 突然の停止で `stageQueue` と入力バッファを捨て、postStop が失敗を 1 回送る（`bugSilentAbruptStop`） | `finish()` の中の `completeStage` が postStop を同期で呼ぶので、完了の印を先に立てる（`bugCompleteStageBeforeSignalFlag`） |
| `ask_watch` | 応答待ちのスロット（`PENDING`）と、積まれた Terminated（`terminationQueued`） | 取り消しと失敗でスロットを捨て、後から届いた応答を出さない（`lateReply`・`bugEmitLateReplyAfterCancel`） | 応答のコールバックが先頭の未完了を追い越して出さない（`bugEmitCompletedReplyOutOfOrder`）。Resume で失敗を読み飛ばした後の繰り返しは同じコールバックの中で続ける。`continuing` の間は、ステージのハンドラに当たる遷移（`reply`・`requestDemand`・`upstreamPush`・`upstreamFinish`・`handleTermination`・`cancelDownstream`）を選ばせない。外から届く終了通知の投入（`targetTerminates`）は選べるが、その処理（`handleTermination`）は繰り返しが終わるまで待つ |
| `stage_actor_ref` | ドレインが取り出した `current` と、IDLE へ戻るときの確かめ直し（`bugIdleWithoutRecheck`） | ステージの停止でキューと `current` を捨て、停止後の tell を dead letters に回す（`bugHandleQueuedAfterStop`） | ハンドラの中の `getStageActor` は同じ ref を返し（`bugNewRefOnReentrantGetStageActor`）、自分への tell は入れ子で処理しない（`bugSynchronousSelfTell`） |
| `stream_log` | 上流へ引いた要素は `onPush` まで記録しない | 取り消しで引いていた要素を記録せず、停止後は何も記録しない（`bugRecordAfterCancel`） | `onUpstreamFinish` の中の完了が `onDownstreamFinish` に再入して 2 回記録しない（`bugReentrantDownstreamFinishRecord`） |

---

## 3. 既存資産の再利用と重複排除

1. **`FunctionRef` の再利用**: `Source.actorRef` と `StageActor` の原典は `ActorCell.addFunctionRef` で登録した FunctionRef をステージの ActorRef にする（`ActorRefSource.scala:73-88`、`GraphStage.scala:255-271`）。fraktor には `fraktor-actor-kernel` の `kernel::actor::FunctionRef` があるので、stream 側で同じ役割の型を作らない。
2. **ask の再利用**: `Flow.ask` の応答待ちは `pattern.ask`（`AskSupport.scala:615-625`）の Future に当たる。fraktor の `fraktor-actor-kernel` の `kernel::pattern::AskFuture` は応答の `Message` を変換せずに返し（`ask_future.rs:85-91`）、`StatusAskFuture` は応答を `StatusReply` としてだけ読み、それ以外を `StatusAskError::UnexpectedReply` にする（`status_ask_future.rs:22-26`）。どちらも classic の `Status.Success` と `Status.Failure` を取り出さない。そこで `Flow.ask` の実装は `AskFuture` の応答を受け、`Status.Success` の中身の取り出しと `Status.Failure` の失敗への変換を自分で行う（`AskSupport.scala:622-623`。§4 の `ask_reply` の判定）。ask のタイムアウトと遅れて届く応答は `crates/fraktor-actor/specs/ask_pipe_timeout.qnt` が受け持つので、`ask_watch.qnt` は応答を `PENDING`・成功・失敗・タイムアウト・型違いの 5 値に抽象化した。
3. **DeathWatch の再利用**: `watch` の Terminated の配送は actor 側の `crates/fraktor-actor/specs/death_watch.qnt` が受け持つ。段 9 の各 `.qnt` は、ステージアクターに届いた後の扱い（監視中だけ渡す、1 回だけ渡す、停止させる）だけを書いた。
4. **mapAsync の再利用**: 段 6 の `async_callback_map.qnt` が `MapAsync` の並列度と順序を受け持つ。`ask_watch.qnt` は parallelism 2 の 2 枠に絞り、ask に固有の部分（Stop の監督での即時の失敗、型の確かめ、`ask()` への名前の付け替え）を書いた。

---

## 4. `fraktor-stream-kernel-domain` と Lean 4（`sorry 0`）の引き継ぎ対象

段 9B 以降の実装 PR は、次の純粋な判定を `fraktor-stream-kernel-domain` に切り出し、同じ PR で Lean 4 の定理を証明する（追跡 `#1898`）。Issue `#1898` の本文は「Lean にかける判定（なし）」としているが、2026-12-08 のオーナーの方針（純粋な判定・値オブジェクト・状態遷移規則は Lean 4 にかける）に合わせ、本設計では次の 9 モジュールを Lean の対象として提案する。

| モジュール（案） | 翻訳元 `.qnt` の判定 | 定理（案） |
|---|---|---|
| `actor_ref_overflow` | `actor_ref_source.qnt` の `onElement`・`onOverflow`・`tryPush` | 判定後のバッファ長は `maxBuffer` 以下。バッファが満杯で要素が届いたとき、`Fail` と `Backpressure` はステージを失敗させ、新しい要素をバッファにも出力にも加えず、既存の要素も捨てない。`completing` の間は新しい要素を入れない。`maxBuffer = 0` は入れない |
| `completion_matcher` | `actor_ref_source.qnt`・`actor_ref_backpressure_source.qnt` の `onMessage` | failureMatcher に合うメッセージは完了にならない。Draining はバッファ（保留）が空になるまで完了しない |
| `ack_gate` | `actor_ref_backpressure_source.qnt` の `onMessage`・`tryPush` | 保留があるときの要素は Overrun の失敗になる。ack の数は放出の数と等しい |
| `backpressure_sink_buffer` | `actor_ref_sink.qnt` の `isValidInputBuffer`・`onPush`・`onAck`・`onUpstreamFinish` | 入力バッファは 1 以上。送信数は ack の数以下。満杯のときの ack は引き直す。完了はバッファが空のときだけ |
| `terminal_signal` | `actor_ref_sink.qnt` の `stopStage`・`finish` | 完了・失敗・突然の停止のどの経路でも終了の通知はちょうど 1 回 |
| `ask_reply` | `ask_watch.qnt` の `isFailureReply`・`causeOf`・`pushHeadOnce` | `Status.Success` は中身、`Status.Failure` は失敗、型違いは ClassCastException に分類する。Stop は飛ばさない。先頭が未完了なら出さない |
| `watched_terminated_name` | `ask_watch.qnt` の `handleTermination` | ask の中の Watch の失敗は `ask()` の名前になる |
| `log_levels` | `stream_log.qnt` の `isEnabled`・`levelFor`・`failureForm`・`DEFAULT_LOG_LEVELS` | Off は記録しない。Error の水準だけが原因の例外を添える。extract は要素の記録が有効なときだけ評価する |
| `stage_actor_dispatch` | `stage_actor_ref.qnt` の `enqueue`・`drainHandle`・`handle` | `STOPPED` は抜けない。キューが空でなければ IDLE にしない。Terminated は監視中のときだけ渡して監視を外す |

### 厳格 4 類による `Lean 対象外`

| 対象 | 類 | 代わりの検証 |
|---|---|---|
| FunctionRef の登録と外し、ActorCell への取り付け | ①（並行・アクターの実行時） | `actor_ref_source.qnt`・`stage_actor_ref.qnt` の停止の不変条件と、段 9B の MBT と Rust 試験 |
| `LazyDispatch` の MPSC キューと IDLE・SCHEDULED の CAS の選出 | ①（並行） | `stage_actor_ref.qnt` の `idleOnlyWithEmptyQueue` と MBT。CAS の判定規則だけは `stage_actor_dispatch` として Lean にかける |
| DeathWatch の配送、ask のタイムアウトのスケジュール | ①（スケジューラ・並行） | `death_watch.qnt`・`ask_pipe_timeout.qnt`（actor 側）と `ask_watch.qnt` |
| `LoggingAdapter` への出力と記録の文言、ロガー名の文字列 | ②（I/O・外部環境） | `stream_log.qnt` の記録の型と段 9B の Rust 試験（`GAP-SLG-002`） |
| ActorRef のパス名、監督者の起動の競合、StageActor の親とインタプリタの位置 | ①・②（実行時の配線） | 段 9B の Rust 試験（`GAP-SAS-002`・`GAP-SSA-002`） |

---

## 5. 段階 PR の引き継ぎ順（段 9A → 段 9B 以降）

各実装 PR は、`docs/design/stream-port-plan.md` §4.6 の規約に従い、その PR で足した MBT の再生が CI に選ばれるようになったら、同じ PR で対応する `mbt-replays/stream-*.json` の `selection_tracking_issue` を外す。負の対照の run（`negative_control_runs`）は、同じ PR で Rust の負の対照（壊した版を再生が退ける）に結ぶ。

1. **段 9A（本設計の対象）**: 6 ドメインの仕様鎖（`specs/requirements/<domain>/`）・6 `.qnt`・6 `quint-verify/*.json`・6 `mbt-replays/stream-*.json`（`selection_tracking_issue: 1898`）。製品コードなし。
2. **段 9B**: StageActor の基盤（`getStageActor`・`become`・watch・LazyDispatch）と `SSA`、`domain::stage_actor_dispatch` の Lean 4 証明、`SSA` の MBT 再生と負の対照、`mbt-replays/stream-stage-actor-ref.json` の `selection_tracking_issue` の解除。
3. **段 9C（9B の後）**: `Source.actorRef` と背圧つき版（`SAS`・`SAP`）、`domain::actor_ref_overflow`・`completion_matcher`・`ack_gate` の Lean 4 証明、MBT 再生と負の対照、2 件の `selection_tracking_issue` の解除。
4. **段 9D（9B の後、9C と並列可）**: `Sink.actorRef` と背圧つき版（`SAK`）、`domain::backpressure_sink_buffer`・`terminal_signal` の Lean 4 証明、MBT 再生と負の対照、`selection_tracking_issue` の解除。
5. **段 9E（9B の後、並列可）**: `watch` と `ask`（`SAW`）、`domain::ask_reply`・`watched_terminated_name` の Lean 4 証明、MBT 再生と負の対照、`selection_tracking_issue` の解除。
6. **段 9F（並列可）**: `log` と `logWithMarker`（`SLG`）、`domain::log_levels` の Lean 4 証明、MBT 再生と負の対照、`selection_tracking_issue` の解除、残る `selection_tracking_issue` がゼロであることと `#1898` の完了の確認。

---

## 6. 段 9A の検証実測記録（Apalache 48 秒上限・負の対照ミュータント）

全 6 仕様について、Spark の入口 `heavy-queue-quint-verify` で `quint verify --max-steps=6 --invariant=invariant` と `--step=mutantStep`、`check_pr.sh` の Phase 2 が使う `--max-steps=8` を実測した（PR #2388 のレビュー指摘を反映した版、quint 0.35.0）。秒数は Apalache の報告で、壁時計には Spark のコンテナの準備の約 15 秒が加わる。`quint test` の数は正の run と負の対照の run の合計で、負の対照の run はどれも対応する不変条件と `invariant` が破れることを確かめる。CI と同じ `quint run --invariant=invariant --max-steps=20 --max-samples=10000` も 6 仕様とも違反なしだった。

| `.qnt` 仕様 | `quint test` | Apalache `[ok]`（`max_steps=6`） | Apalache ミュータント（`--step=mutantStep`） | `max_steps=8`（`full_max_steps`） | 破れる不変条件（`quint test` の負の対照の run で確認）・反例のステップ（Apalache） |
|---|---:|---|---|---|---|
| `actor_ref_source.qnt` | 21 passing | `[ok]` 10.35s | `[violation]` 5.09s | `[ok]` 45.72s | `bugEnqueueBeyondMaxBuffer` → State 1 で `bufferWithinMaxBuffer` |
| `actor_ref_backpressure_source.qnt` | 14 passing | `[ok]` 6.92s | `[violation]` 4.83s | `[ok]` 20.41s | `bugAckWithoutPush` → State 4 で `ackExactlyOncePerEmittedElement` |
| `actor_ref_sink.qnt` | 18 passing | `[ok]` 8.67s | `[violation]` 5.07s | `[ok]` 21.89s | `bugCompleteStageBeforeSignalFlag` → State 1 で `atMostOneTerminalSignal` |
| `ask_watch.qnt` | 19 passing | `[ok]` 32.34s（再測 35.84s） | `[violation]` 7.76s | 対象外（`full_max_steps: 6`） | `bugExceedParallelism` → State 3 で `inFlightWithinParallelism` |
| `stage_actor_ref.qnt` | 21 passing | `[ok]` 7.52s | `[violation]` 6.20s | `[ok]` 10.44s | `bugPoisonPillStopsStage` → State 1 で `poisonPillAndKillNeverStopStage` |
| `stream_log.qnt` | 16 passing | `[ok]` 8.03s | `[violation]` 4.96s | `[ok]` 14.88s | `bugReentrantDownstreamFinishRecord` → State 1 で `atMostOneTerminationRecord` |

- `ask_watch.qnt` は、最初の版（応答待ちをレコードのリストで持ち、`pushNextIfPossible` の繰り返しを 1 遷移の中で 2 回入れ子に展開した形）が Apalache で 300 秒を超えた。応答待ちを固定 2 枠の値で持ち、繰り返しの続きを `pushReady` の遷移に分けた。レビュー指摘で `continuing`（繰り返しの間は外の遷移を選ばせない）を足した後は 52 秒になったので、上限の定数（`MAX_ELEM`・`MAX_REQUESTED` を 3、`MAX_LATE` を 1）と、失敗した応答の番号の集合を「成功でない応答を放出したか」の真偽値に替えて 32〜36 秒に収めた。
- `ask_watch` は最初の版で `--max-steps=8` が 138.6s と `full_timeout_sec: 90` を超えたので、`quint-verify/ask_watch.json` の `full_max_steps` を 6 にしている。

---

## 7. 段 9B の実装記録（StageActor 基盤・`Source.actorRef` 2 種・`Sink.actorRef` 2 種）

§5 の 9B〜9D をまとめた縦切りとして、`SSA`・`SAS`・`SAP`・`SAK` の 4 ドメインを実装した（2026-12-11 のコーディネーター判断。`ask_watch`（`SAW`）と `stream_log`（`SLG`）は後段に残し、本段は `Refs #1898`）。

### 7.1 構成

| 層 | 置き場 | 中身 |
|---|---|---|
| actor-kernel | `fraktor-actor-kernel` の `WeakActorSystem` | `try_add_function_ref`・`remove_function_ref`・`function_ref_watch`・`function_ref_unwatch`・`function_ref_is_watching` の 5 つ。どれも親の参照が属する系の executor へ渡す（Pekko がステージのスレッドから `cell.addFunctionRef` と `functionRef.watch` を呼ぶのに合わせる。`GraphStage.scala:255-306`、`ActorRefSource.scala:73-88`）。登録は、親が終了を始めた後・どちらかの系が無い・親が生きたセルでないときに `None` を返す（7.3 節） |
| domain | `fraktor-stream-kernel-domain::actor_interop` | `StageActorDispatch`（IDLE・SCHEDULED・STOPPED の選出）、`TerminatedRouting`、`ActorRefMessageClass`・`CompletionStrategyKind`・`DrainingCompletion`（§4 の `completion_matcher`）、`ActorRefElementDecision`（`actor_ref_overflow`）、`AckGate`（`ack_gate`）、`BackpressureSinkBuffer`（`backpressure_sink_buffer`）、`TerminalSignal`（`terminal_signal`）。Lean は `tools/lean/StreamStage9` |
| kernel の基盤 | `kernel::stage`（`AsyncCallback<T>`・`StageAsync`・`AsyncInputQueue`）と `kernel::stage_actor`（`StreamSupervisor`・`StageActor`・`StageActorReceive`） | `getAsyncCallback`、`getStageActor`（`LazyDispatch`）、`getEagerStageActor`。ステージアクターは `StreamSupervisor`（`/system/StreamSupervisor-N` のアクター）のセルの FunctionRef |
| 演算子 | `kernel::actor_interop` | `ActorRefSource`・`ActorRefBackpressureSource`・`ActorRefSink`・`ActorRefBackpressureSink` |

### 7.2 ホスト駆動の制約

fraktor の `GraphInterpreter` はアクターに載っていない（段 6B-1 のタイマーと同じ）。ステージアクターと非同期コールバックの入力は `GraphInterpreter` の `AsyncInputQueue` に積まれ、ホストが `run_async_inputs` で流す。eager の tell は `AsyncCallback<StageActorInput>` を呼び、開始前の tell は `beforePreStart` で FIFO に移る。lazy の tell は最初の 1 通がドレインを選出し、同じ FIFO にドレイン入力を積む。lazy のドレインは、設定された件数まで一つのイベント予算を共有する。保留中のポートイベントは次の tell の前に処理し、残りの配送はインタプリタが待機状態になってから FIFO 末尾に積む（`GraphStage.scala:222-249,394-475`）。試験の probe は actor system（`run_until_idle`）とインタプリタを駆動する。FunctionRef の関数は送り手のスレッドで走り、キューに積んで選出するだけで、ステージの状態には触れない。

- 停止したステージ宛ての入力は、ステージの終了時に `AsyncInputQueue::discard_stage` でロックの外で捨てる（Rust 固有の異常遷移 ②）。
- ステージの終了（`afterPostStop`）で、非同期コールバックを閉じて feedback の結果を保存し、ステージアクターの FunctionRef を外してから、キューの未処理のメッセージと振る舞いを捨てる。`stage_actor_lifecycle_test.rs` は `Drop` からの再入の tell と、`Drop` が panic する場合の登録解除と feedback を確かめる。
- `StageActorRefSpec` の 2 件（run non-eager stage actor messages・keep eagerly materialized stage actors attached）は `stageActorParent == supervisor` を確かめる。インタプリタがアクターでないので `interpreter != supervisor` の照合には相手が無い（`GAP-SSA-002` に残す）。

### 7.3 MBT（案 B）と Spec 移植

| `.qnt` | 再生（正） | 負の対照（変異 `.qnt` の fixture） | 退ける段と欄 |
|---|---|---|---|
| `stage_actor_ref.qnt`（14 run） | `stage_actor_ref_mbt_test.rs` | `deliver_unwatched_terminated`（監視していない相手の Terminated を振る舞いへ渡す） | `unwatchedTargetTerminatedIsDroppedTest` step 6 `replies` |
| `actor_ref_source.qnt`（13 run） | `actor_ref_source_mbt_test.rs` | `keep_head_after_push`（取り出さずに先頭を push） | `sequentialPullsPushEachElementOnceTest` step 8 `emitted`。実測 `[1, 2]` と変異の期待 `[1, 1]` |
| `actor_ref_backpressure_source.qnt`（10 run） | `graph_interpreter_test.rs` | `push_without_ack`（push して ack しない）、`ack_before_push`（2件目だけ ack を先に送る） | `emitAndAckEachElementTest` step 5 `acks`、`reentrantTellAfterAckIsAcceptedTest` step 6 `dispatchOrder` |
| `actor_ref_sink.qnt`（11 run） | `actor_ref_sink_mbt_test.rs` | `other_counts_as_ack`（ack でないメッセージを ack とみなす）、`require_same_ack_type`（異型でも値が一致する数値 ACK と、指定した利用者型の ACK を捨てる） | `otherMessagesIgnoredTest` step 4 `pulled`、`numericAcknowledgementComparesTheValueAcrossTypesTest` step 8 `sentData`、`selectedAckTypeMatchesConfiguredValueTest` step 11 `sentData` |

`crates/fraktor-stream-kernel/tests/` の直接移植は `ActorRefSourceSpec` 18/18、`ActorRefBackpressureSourceSpec` 5/5、`ActorRefSinkSpec` 3/3、`ActorRefBackpressureSinkSpec` 9/10、`StageActorRefSpec` 9/11。オーナー承認の 3 件は `ledger/nodes.yaml` の `tests_not_counted` に記録した。代替試験は入力バッファが 0 の属性を生成時に拒否することと、eager・lazy の両方で StageActor の親が StreamSupervisor になることを確かめる。
