# ゴール G0issue199：actor の TimerSpec の移植

## 目的

Pekko v2.0.0 の `actor-tests/src/test/scala/org/apache/pekko/actor/TimerSpec.scala` を Rust へ移植し、台帳の対象ノードを green にする。

このファイルには4つの Spec がある。`AbstractTimerSpec` の9件を、`TimerSpec`（`Timers` を混ぜた `Target`）と `FsmTimerSpec`（`FSM` の `FsmTarget`）が1回ずつ走らせる。ほかに `TimersAndSupervisionSpec` の1件と `TimersAndStashSpec` の3件がある。走るケースは 9 × 2 ＋ 1 ＋ 3 ＝ 22件である。

`Timers` の側の13件は #600 で移植済みだった。`FsmTimerSpec` の9件は FSM のタイマの仕様の書き直し（#471）を待って保留していた（11/26 オーナー決定）。#471 は 2026-12-01 に閉じたので、この issue で9件を移す。

## 対象ノード

| id | Rust の統合テスト | 原典のケース数 |
|:---|:---|---:|
| `actor-tests/src/test/scala/org/apache/pekko/actor/TimerSpec.scala` | `crates/fraktor-actor/tests/timer_spec.rs` | 22 |

除くケースは無い。

## 原典の各ケースと fraktor の対応

「契約」は、利用者が `ActorContext::timers()` または `Fsm` から観測できる公開の振る舞いである。22件はすべて公開の契約を確かめる。実装の詳細だけを確かめるケースは無い。

| # | 原典の Spec とケース | Rust のテスト | 確かめる契約 | 移植 |
|---:|:---|:---|:---|:---|
| 1 | TimerSpec「schedule non-repeated ticks」 | `timers_schedule_non_repeated_ticks` | 単発のタイマは1回だけ届き、停止の後は非活性 | #600 |
| 2 | TimerSpec「schedule repeated ticks」 | `timers_schedule_repeated_ticks` | 固定遅延の繰り返し | #600 |
| 3 | TimerSpec「replace timer」 | `timers_replace_timer` | 同じ名前で張り直すと、mailbox にある古い世代の印は捨てられる | #600 |
| 4 | TimerSpec「cancel timer」 | `timers_cancel_timer` | 取り消したタイマは届かない | #600 |
| 5 | TimerSpec「cancel timers when restarted」 | `timers_cancel_timers_when_restarted` | `preRestart` の時点でタイマは非活性 | #600 |
| 6 | TimerSpec「discard timers from old incarnation after restart, alt 1」 | `timers_discard_timers_from_old_incarnation_after_restart_alt_1` | 古い個体の印は再起動の後に捨てられ、新しい個体が張り直す | #600 |
| 7 | TimerSpec「discard timers from old incarnation after restart, alt 2」 | `timers_discard_timers_from_old_incarnation_after_restart_alt_2` | 同上（状態を変えた後でも新しい個体は最初から始める） | #600 |
| 8 | TimerSpec「cancel timers when stopped」 | `timers_cancel_timers_when_stopped` | `postStop` の時点でタイマは非活性 | #600 |
| 9 | TimerSpec「handle AutoReceivedMessages automatically」 | `timers_handle_auto_received_messages_automatically` | タイマが運ぶ `PoisonPill` はそのまま自動受信で処理される | #600 |
| 10 | FsmTimerSpec「schedule non-repeated ticks」 | `fsm_timers_schedule_non_repeated_ticks` | 1 と同じ（FSM の名前付きタイマ） | この issue |
| 11 | FsmTimerSpec「schedule repeated ticks」 | `fsm_timers_schedule_repeated_ticks` | 2 と同じ | この issue |
| 12 | FsmTimerSpec「replace timer」 | `fsm_timers_replace_timer` | 3 と同じ（FSM の世代の照合） | この issue |
| 13 | FsmTimerSpec「cancel timer」 | `fsm_timers_cancel_timer` | 4 と同じ | この issue |
| 14 | FsmTimerSpec「cancel timers when restarted」 | `fsm_timers_cancel_timers_when_restarted` | 5 と同じ（`terminate` がタイマを終える） | この issue |
| 15 | FsmTimerSpec「discard timers from old incarnation after restart, alt 1」 | `fsm_timers_discard_timers_from_old_incarnation_after_restart_alt_1` | 6 と同じ（FSM の個体の照合） | この issue |
| 16 | FsmTimerSpec「discard timers from old incarnation after restart, alt 2」 | `fsm_timers_discard_timers_from_old_incarnation_after_restart_alt_2` | 7 と同じ | この issue |
| 17 | FsmTimerSpec「cancel timers when stopped」 | `fsm_timers_cancel_timers_when_stopped` | 8 と同じ | この issue |
| 18 | FsmTimerSpec「handle AutoReceivedMessages automatically」 | `fsm_timers_handle_auto_received_messages_automatically` | 9 と同じ（原典 `FSM.scala:142-145` は `AutoReceivedMessage` を包まずに送る） | この issue |
| 19 | TimersAndSupervisionSpec「pass the unwrapped timer message to preRestart for non-stash actors」 | `timers_combined_with_supervision_pass_unwrapped_timer_message_to_pre_restart` | `preRestart` には包みを外したタイマのメッセージが渡る | #600 |
| 20 | TimersAndStashSpec「work」 | `timers_combined_with_stashing_work` | stash したタイマのメッセージを `unstashAll` で戻せる | #600 |
| 21 | TimersAndStashSpec「work with UnboundedStash (#3258)」 | `timers_combined_with_stashing_work_with_unbounded_stash` | 20 と同じ（mailbox の定義を名指し） | #600 |
| 22 | TimersAndStashSpec「work with UnrestrictedStash (#3258)」 | `timers_combined_with_stashing_work_with_unrestricted_stash` | 20 と同じ（`unbounded-deque-based` の mailbox） | #600 |

原典の外の補助テストは3件ある。台帳の `tests_not_counted` に載せた。

- `timers_not_influence_receive_timeout_message_does_not_reset_receive_timeout`（#600）
- `timers_discard_timers_from_failed_pre_start_after_initialization_restart`（#600）
- `fsm_timers_is_timer_active_follows_the_live_table_outside_state_functions`（#1208）。1〜18 の `isTimerActive` はどれも `false` を確かめるので、常に `false` を返す誤りを退けるために、開始・取り消し・張り直し・単発の受理で値が変わることを確かめる。

## 移植の忠実さの判断

- `AbstractTimerSpec` の9件は、ケースの本体を1つの関数にし、`Target::props` と `FsmTarget::props` を渡して2回ずつ走らせる。原典の抽象メソッド `target(...)` を関数ポインタ `TargetFactory` で写した。
- `SlowThenBump` と `SlowThenThrow` は、`TestLatch` でアクターを止めているあいだに次のティックを mailbox へ入れる。移植は仮想時刻でその順序を作る。`Bump` か `Throw` を先に積み、時計を次のティックの先へ進めて古い印を後ろに積ませ、その後で mailbox を回す。`ActorSystem::run_until_idle` は、mailbox を回す前に期限の来たタイマを撃つので、この順序になる。
- `FsmTarget` は、`Fsm` を包むアクターにした。原典の `FSM` のサブクラスが上書きする `preRestart`・`postStop` を、包むアクターの `pre_restart`・`post_stop_with_context` で書く。`super.preRestart` は `Fsm` の `pre_restart`（既定の実装が `Fsm` の `post_stop_with_context` を呼び、`terminate` がタイマを終える）、`super.postStop` は `Fsm` の `post_stop_with_context` に当たる。
- 原典の `FsmTarget` は、コンストラクタの中で `initialize()` より前に名前付きタイマ "T" を張る。fraktor の `Fsm` は状態関数と遷移ハンドラの外でタイマを張れないので、`initialize()` が起こす最初の遷移 `TheState -> TheState`（原典 `FSM.scala:690-701` も同じ通知を出す）を聞く `on_transition_with_view` のハンドラから張る。`FsmTarget` の状態関数は `stay()` と `stop()` しか返さないので、このハンドラが走るのは個体ごとに最初の遷移の1回だけである。利用者から見た振る舞い（最初のメッセージより前にタイマが張られ、再起動のたびに新しい個体で張り直される）は原典と同じである。`initialize()` を呼ばない機械では張れないというずれは残るので、#1209 で追い、`docs/pekko-differences.md` に一時的なずれとして載せた。
- Pekko v2.0.0 の TimerSpec.scala（TimerSpec・FsmTimerSpec ほか）の22件は、`initialize()` への依存も `pre_start` からの数え始めも観測しない。したがって #1209 のずれはこのノードに入らず、台帳の TimerSpec は green とする（オーナー判断 2026-12-05）。#1209 は開いたまま追う。

## 公開の口の追加（#1208）

原典の `FSM.isTimerActive`（`FSM.scala:625`）は FSM のどのメソッドからも呼べるが、fraktor の `Fsm` はタイマの表を状態関数に貸す `FsmView` からしか読めなかった。`Fsm::is_timer_active(&self, name: &str) -> bool` を足し、包むアクターの `pre_restart`・`post_stop_with_context` から読めるようにした。読むだけで状態を変えないので、MBT の対象外（#877 の C 区分）である。

## 検証

Rust のローカルビルドを止めている期間なので、Rust の結果はブランチの CI（`gh workflow run ci.yml --ref <ブランチ> -f jobs=check`）で確かめた。結果は PR 本文の「検証」に書く。
