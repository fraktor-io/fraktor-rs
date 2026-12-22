# `#1658` `LoggingFSM`（ローリングイベントログ・`debug.fsm` 出力）設計メモ

[English](./issue-1658-logging-fsm.md) | 日本語

- 対象 issue：[#1658](https://github.com/fraktor-io/fraktor-rs/issues/1658)（FSM の `LoggingFSM` を移植し `FSMActorSpec` の 2 件を通す）
- 作成系統・モデル：`antigravity / gemini-4-neon-medium`（設計）、`claude / claude-opus-5-5`（実装と、実装に合わせた本メモの改訂）
- 原典参照：Apache Pekko `v2.0.0`（commit `879512455865e4a81433c8c96fd11c2b95c5bd7d`）
  - `actor/src/main/scala/org/apache/pekko/actor/FSM.scala:171, 596-617, 733, 963-1026`
  - `actor-tests/src/test/scala/org/apache/pekko/actor/FSMActorSpec.scala:263-313, 315-333`
- 対象既存実装：
  - `crates/fraktor-actor-kernel/src/kernel/actor/fsm.rs`
  - `crates/fraktor-actor-kernel/src/kernel/actor/fsm_view.rs`
  - `crates/fraktor-actor-kernel/src/kernel/actor/actor_system/configuration/debug_settings.rs`
  - `crates/fraktor-actor-kernel/src/kernel/actor/actor_context.rs`
  - `crates/fraktor-actor-kernel/src/kernel/executor/executor_value.rs:3140`（`publish_debug`）

---

## 1. 原典 Pekko `v2.0.0` の仕様（`file:line`）

| 機能 | 原典の場所と行 | 原典の振る舞い |
| :--- | :--- | :--- |
| `FSM.LogEntry[S, D]` | `FSM.scala:171` | `final case class LogEntry[S, D](stateName: S, stateData: D, event: Any)` |
| `LoggingFSM.logDepth` | `FSM.scala:967` | 既定 `0`。`logDepth > 0` のとき固定長リングバッファへ直近 `logDepth` 件を記録する |
| `LoggingFSM.debugEvent` | `FSM.scala:733, 969` | 既定 `FSM` は `false`、`LoggingFSM` は `context.system.settings.FsmDebugEvent`（`pekko.actor.debug.fsm`）を読む |
| `processEvent` 前後ログ＋記録 | `FSM.scala:986-1009` | (1) `debugEvent` なら `processing Event(<event>,<stateData>) from <srcstr> in state <stateName>`（`srcstr` は `String`（状態タイムアウトの `"state timeout"`、`FSM.scala:820`）/ `"timer " + name` / `ActorRef.toString` / `"unknown"`）を `log.debug`。(2) `logDepth > 0` なら**状態関数を呼ぶ前**に `(stateName, stateData, event)` をリングバッファへ記録。(3) `super.processEvent` 実行後、`debugEvent && oldState != newState` なら `transition <oldState> -> <newState>` を `log.debug` |
| `startTimer` の debug ログ | `FSM.scala:596-598` | `debugEvent` なら `setting [repeating ]timer '<name>'/<timeout>: <msg>` を `log.debug` |
| `cancelTimer` の debug ログ | `FSM.scala:611-613` | `debugEvent` なら `canceling timer '<name>'` を `log.debug` |
| `getLog` | `FSM.scala:1016-1024` | 最古から最新の順（oldest-first）で `IndexedSeq[LogEntry[S, D]]` を返す。アクター再起動でリセットされる（L1014） |

---

## 2. Rust での API の形（実装どおり）

Scala の `trait LoggingFSM[S, D] extends FSM[S, D]` は stackable trait だが、fraktor の `Fsm<S, D>` はビルダー型の具象構造体なので、別の構造体を作らず `Fsm<S, D>` にオプトインの API を足す。既定（呼ばない利用者）の振る舞いは変わらない（原典の `FSM` の `debugEvent` は `false`、`FSM.scala:733`）。

| 原典 | Rust | 置き場 |
| :--- | :--- | :--- |
| `pekko.actor.debug.fsm`（`Settings.FsmDebugEvent`） | `DebugSettings::with_fsm` / `fsm` | `debug_settings.rs` |
| `new Actor with LoggingFSM[S, D]` | `Fsm::enable_logging_fsm()` | `fsm_logging.rs` |
| `override def logDepth = n` ＋ `getLog` | `Fsm::with_log_depth(n) -> FsmLogReader<S, D>`、`FsmLogReader::get_log()` / `log_depth()` | `fsm_logging.rs`・`fsm_log_reader.rs` |
| `FSM.LogEntry(stateName, stateData, event)` | `FsmLogEntry<S, D>`（`state_name`・`state_data`・`event`） | `fsm_log_entry.rs` |
| 状態データの `toString` | `Fsm::with_data_display()`（`D: Display`。無ければ型名。`with_state_display` と同じ形） | `fsm_logging.rs` |
| `FSM.Shutdown` などの `toString` | `impl Display for FsmStopReason`（`Normal`・`Shutdown`・`Failure(<cause>)`） | `fsm_stop_reason.rs` |
| `StateTimeout` の `toString` | `impl Display for StateTimeout`。状態タイムアウトの事象は `Message::with_display(StateTimeout)` で作る | `state_timeout.rs`・`fsm.rs` |
| `EventFilter.debug()` | `EventFilter::debug()` | testkit |

- 設計の当初案の `enable_logging` は、原典の対応が分かるよう `enable_logging_fsm` にした。
- `getLog` は原典では状態関数から自分自身に対して呼ぶ。Rust の状態関数は閉包なので、`with_log_depth` が返す `FsmLogReader` を閉包が持って読む。`D: Clone` は記録で値を写すためで、`with_log_depth` だけが要求する。
- 再起動では `Props` の工場が新しい `Fsm` と新しいログを作るので、原典の「再起動でログは失われる」（`FSM.scala:1014`）と同じになる。

## 3. 振る舞いの置き場

- **`debugEvent` を読む時点**：原典は生成時に `val` で読む。Rust は文脈が最初に手に入る `pre_start` と `initialize_before_install` の頭（初回の遷移より前）で `enable_logging_fsm && debug_settings().fsm()` を読む（`Fsm::resolve_debug_event`）。
- **`processEvent` の前後**：`receive` の3つの入口（通常の受信、名前付きタイマー、状態タイムアウト）と test-support のタイマー印の経路で、`offer_event` / `process_event` を `before_processing` / `after_processing` で挟む。前で `processing` の行を出し、ローリングログへ `(状態, データ, 事象)` を記録する（状態関数を呼ぶ前、`FSM.scala:996-1000`）。後で状態名が変わったときだけ `transition <old> -> <new>` を出す。Rust の再提示（同じ事象を入った状態へもう一度渡す既存の仕組み）は1回の配達の中なので、記録も行も1回だけ。
- **タイマーの行**：`setting [repeating ]timer '<name>'/<delay>: <msg>` は `FsmView` の `start_*` の頭（遅延の検査より前。原典も `schedule` が投げる前に出す、`FSM.scala:596-598`）で、`canceling timer '<name>'` は `FsmTimerState::cancel` で、`FsmTimerState::debug_lines` に呼んだ順に積み、`flush_timer_ops_result` の頭で出す。状態関数の後・遷移の前に出るので、行の順は原典と同じ（processing → setting → transition）。`terminate` のタイマー停止は `FsmTimerState::cancel` を通らないので行を出さない（原典の `terminate` も `cancelTimer` を呼ばない）。`TestFSMRef` からの開始・停止も同じ口を通る。
- **遅延の文字**：`FiniteDuration.toString`（`<長さ> <単位>`、長さが1でなければ複数形）。Rust の `Duration` は単位を持たないので、`Duration.fromNanos` と同じく割り切れる最大の単位を選ぶ（`1.5.seconds` は `1500 milliseconds`、零は `0 days`）。`fsm_view.rs` の `finite_duration_text`。
- **出す口**：原典は `log.debug`（ログレベルが DEBUG のときだけ出す）。`ActorContext::log_debug` が事象ストリームのログレベルを見てから `Executor::publish_debug`（ストリームと sink の両方、アクターのクラス付き）へ渡す。`EventFilter` の数えは sink で行うので、ストリームだけに出す `LoggingReceive` の口は使わない。

## 4. ロック

- `FsmLogReader` は `Arc<LockCell<VecDeque<Arc<FsmLogEntry<S, D>>>>>` を持つ。ロックの中では `Arc` の出し入れだけをし、`S`・`D` の `clone` はロックの外（`get_log`）、満杯で押し出した項目の `drop` もロックの外で行う（`lock-callback`、CLAUDE.md の「ロック保持中に外部オブジェクトを drop しない」）。押し出した項目の `Drop` が同じロックを取っても戻ることを `fsm_log_reader_test.rs` で確かめる。最後のハンドルを落とすとログが解放されること（`Weak::upgrade().is_none()`）も同じファイルで確かめる。
- タイマーの行の文字は利用者の `Display` を呼ぶので、`FsmTimerState` のロックの外で作ってから積む。

## 5. 試験

- `crates/fraktor-actor/tests/fsm_actor_spec.rs`：原典の2件（`#[ignore]` なし）。原典の `LoggingFSM[Int, Null]` のデータは、`null` と表示する試験内の型 `Null` にした。
- `crates/fraktor-actor/tests/fsm_logging_test.rs`：負の対照（素の `Fsm` は `debug.fsm` が on でも出さない、`LoggingFSM` は `debug.fsm` が off なら出さない、ログレベルが INFO なら出さない）と、繰り返しタイマーの行・状態タイムアウトの `from state timeout`。
- `fsm_view_test.rs`（遅延の文字）、`fsm_log_reader_test.rs`（順・上限・深さ0・解放・押し出しの drop）。

## 6. MBT

対象外とする。ローリングログと debug の行は観測の口で、状態遷移・タイマー・終了の判断（`fsm_transition.qnt` などが表すもの）を何も変えない。ログは有限の FIFO で、順と上限は単体試験が全分岐を見る。
