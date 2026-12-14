# #1213 test actor を mailbox を持つアクターにする

[English](./issue-1213-test-actor-mailbox.md) | 日本語

[#1213](https://github.com/fraktor-io/fraktor-rs/issues/1213) の見積もりと決定を記録する。`docs/pekko-differences.md` の一時的なずれ2行（停止での dead letters と `Terminated` の順、`Kill` での `Error` のログ）は、どちらも test actor が function ref だったことから来ていた。

## 決定

作り替える。`TestKitBase` の test actor は、原典 `TestKit.scala:117-150・188-198` どおり、`/system` の下に `system_actor_of` で起こす mailbox を持つアクター（`TestActor`）にした。function ref（`WeakActorSystem::function_ref`）と、#1191・#1192 で testkit が肩代わりしていた処理は消した。

| 観測 | 原典 Pekko v2.0.0 | 作り替えの後 |
| --- | --- | --- |
| `PoisonPill`・`Kill`・`Identify` | `ActorCell.autoReceiveMessage`（`ActorCell.scala:587-599`）が扱う | kernel のセルが扱う。testkit は何もしない |
| `Kill` | `ActorKilledException` を `/system` の既定の decider が `Stop` にし、`logFailure`（`FaultHandling.scala:404-422`）が `Error`（`Kill`）を出す | kernel の監督が同じく止め、`Error` を出す（行184） |
| 停止 | `finishTerminate`（`dungeon/FaultHandling.scala:247-269`）が `postStop` を走らせてから watcher に知らせる。`TestActor.postStop` が受信キューを dead letters に送る | `Actor::post_stop_with_context` が受信キューを dead letters に送り、そのあと kernel が watcher に知らせる（行183） |
| `SetIgnore`・`SetAutoPilot` | test actor へのメッセージ。mailbox の順で効く | 同じくメッセージ（`set_ignore.rs`・`set_auto_pilot.rs`）。testkit の自前の mailbox（保留の列と処理中の旗）は消した |
| ignore と AutoPilot の持ち主 | `TestActor` のフィールド。再起動で新しいインスタンスになり、消える | `TestActor` のフィールド。受信キュー（`TestActorQueue`）だけを再起動の外に置く |
| 子の監督 | `DelegatingSupervisorStrategy`。`TestKit` が停止の戦略を登録する | `Actor::supervisor_strategy` が停止の戦略を返す。`register_supervisor_strategy` の呼び出しは消した |
| 起動 | `awaitCond(isStarted, 3.seconds.dilated, 10.millis)` | `TestKitBase::new` が `pre_start` の印を、dilated の3秒まで系を駆動して待つ |

## 見積もりの結果（配送の時期）

原典の test actor は `CallingThreadDispatcher` で動くので、`tell` が戻る前にメッセージが受信キューに入る。fraktor の kernel の `DispatcherKind::CallingThread` は、ふつうの `tell` を送り手のスレッドで処理しない（`receive_directly` と子の停止の系メッセージだけ）。そのため test actor へのメッセージは、系を駆動したときに受信キューに入る。

- 待つメソッドはどれも `receive_one`・`expect_no_message` を通り、系を駆動する。駆動せずに受信キューを読む口は、この2つの `take_next` のほかに無い。
- 時間の残りが0の待ち（`expect_msg_within(Duration::ZERO, ..)`・`expect_no_message(Duration::ZERO)`）は、原典では送り済みのメッセージを見つける。時間が切れた待ちは、報告の前に系を `settle` する。test actor の受信キューにメッセージが入るか、系が空になるか、1024通を届けるまで駆動する。上限は、送り続けるアクターが待ちを期限の先へ延ばさないため（`expect_msg_times_out_while_an_actor_keeps_sending` などが見る、移植の性質）。
- 再起動：AutoPilot や ignore の filter が panic すると、原典と同じく `/system` の既定の監督が test actor を再起動する。既定の `preRestart` が `postStop` を走らせて受信キューを dead letters に送り、新しいインスタンスは AutoPilot も filter も持たない（`a_failing_pilot_restarts_the_probe_without_its_pilot_and_filter`）。
- AutoPilot は、送り手のスレッドではなく、系を駆動するスレッドの `receive` の中で動く。原典と同じく、走っている間に届いたメッセージは mailbox で待ち、順に AutoPilot に渡る（`messages_from_other_threads_during_a_pilot_run_are_piloted_in_order`）。
- 別のスレッドからの `tell` は、ほかのアクターへの `tell` と同じく kernel の境界を通る。#1191・#1257 の試験（系を別のスレッドが駆動している間の `PoisonPill`・`Identify`・`Kill`）はそのまま通る。
- `receive_timeout_clock_test::await_envelope_returns_when_hand_driven_clock_never_advances` を含む `fraktor-actor`・`fraktor-testkit-typed` の試験は、作り替えの後もそのまま通る。

## 残ること

- 送ったメッセージが `tell` の中で受信キューに入る、原典の calling-thread の配送そのものは持たない。時間が切れた待ちの `settle` で、観測できる振る舞い（送り済みのメッセージを見つける）を合わせている。kernel が `DispatcherKind::CallingThread` のふつうの配送を送り手のスレッドで行うようになったら（TestFsmRef の同期の配送、[#259](https://github.com/fraktor-io/fraktor-rs/issues/259)）、test actor もその dispatcher に載せ、`settle` を消す。
- 上の差は `docs/pekko-differences.md` に一時的なずれとして載せ、戻す道筋を #259 にした。

## 合わせて直したところ

- `crates/fraktor-actor/tests/death_watch_spec.rs` の `only_notify_when_watching` は、test actor が function ref だったので、受け手を監視しない中継のアクターにしていた。原典どおり test actor へ直接送る形に戻した。
- kernel の `WeakActorSystem::register_supervisor_strategy`（test-support、doc(hidden)）は、function ref の test actor に子の戦略を記録するための口で、呼び元が無くなったので消した。

## 検証

- `tests/test_actor_cell_semantics_test.rs`：行183・184 の観測（Neon の RED）。
- `specs/test_actor_auto_receive.qnt` に `lettersBeforeTerminated`（watcher に `Terminated` が届いた時点の dead letters の数）と `killErrors`（target の path からの `Error`（`Kill`）の数）を足した。`tests/test_actor_auto_receive_mbt_test.rs` が本物の probe で再生する。負の対照は作り替えの前を表す2つの変異で、どちらも再生が退ける。
  - `terminated_first`：watcher に知らせてから受信キューを dead letters に送る。`sendKill`・`stopTarget` の段で退ける。
  - `kill_is_silent`：`Kill` で止まるが `Error` を出さない。`sendKill`・`sendKillFromAnotherThread` の段で退ける。
- Quint の側では `bugTerminatedFirstTest` が、作り替えの前の停止で `queueBeforeTerminated` と `invariant` が破れることを示す。
