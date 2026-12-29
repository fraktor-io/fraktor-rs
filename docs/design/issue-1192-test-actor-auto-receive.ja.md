# #1192 test actor の Kill・Identify の自動受信と、停止時の dead letters

[English](./issue-1192-test-actor-auto-receive.md) | 日本語

[#1192](https://github.com/fraktor-io/fraktor-rs/issues/1192) の直し方を記録する。#1166（`docs/design/issue-1166-test-probe-poison-pill.md`）の続きで、`PoisonPill` のほかに原典の `TestActor` が持つ振る舞いを戻す。

## 原典と現行の照合

| 観測 | Pekko v2.0.0（`9fbd2283b1cf701c90a1223bf621942c191db61f`） | fraktor-rs `main`（`89827d88e`） |
| --- | --- | --- |
| `Identify` | `ActorCell.autoReceiveMessage` が `sender() ! ActorIdentity(messageId, Some(self))` を返す（`ActorCell.scala:587-599`）。`TestActor.receive` に渡らない | function ref のハンドラーが `TestActor::receive` に渡し、受信キューに積む。送り手に答えは返らない |
| `Kill` | `ActorKilledException` を投げる。親の `/system` の既定の decider が `Stop` にする（`FaultHandling.scala:218-220`、`ActorRefProvider.scala:539`） | 受信キューに積む。test actor は止まらない |
| 停止 | `TestActor.postStop` が受信キューの各要素を `DeadLetter(m.msg, m.sender, self)` として `deadLetters` に送る。キューからは取り除かない（`TestKit.scala:144-149`） | 何もしない |

## 直し方

`crates/actor-testkit/bundle/src/test_kit/test_kit_base.rs` の `spawn_function_ref` と、`TestActor` だけを変える。kernel の `function_ref` は変えない。原典の `FunctionRef` は自動受信を持たず、止まるときに何も送らないので、kernel の振る舞いは原典どおりである。試験専用の口も足さない。#1191 の形（自分の ref を `WeakActorRef` で持ち、`PoisonPill` で `stop_through_guardian` を呼ぶ）の上に載せる。

- ハンドラーは `PoisonPill`・`Kill`・`Identify` を `TestActor` に渡さない。`Kill` は `PoisonPill` と同じく、系のガーディアンに止める要求を送る。そのあとに届いたメッセージは、#1191 と同じく dead letters に送る。`Identify` には、自分の ref を名乗る `ActorIdentity` を、自分の ref から送り手へ返す。どれも送り手のスレッドで系の permit を取らないので、系を別のスレッドが駆動している間に送っても失敗しない。
- 停止時の受信キューの dead letters 送りは、既存の公開の口 `WeakActorSystem::on_termination` で受ける。止まったのが自分の ref なら、`TestActor::post_stop` がキューの写しを `DeadLetter` にして dead letters へ送る。何で止まっても同じ道を通る（`PoisonPill`、`Kill`、`ActorSystem::stop`、系の終了）。callback は `TestActor` を弱参照で持つので、probe を捨てたあとまで受信キューを残さない。
- `post_stop` は止まったことを `TestActor` に残す。止まったときに AutoPilot が処理していたメッセージは、あとで受信キューに入るときに dead letters にも送る。原典では `receive` が戻ってから `postStop` が走り、そのメッセージはキューにある。処理を待っていたメッセージは、AutoPilot に渡さず dead letters に送る。原典では、止まったアクターの mailbox の残りが dead letters に送られる。`receive_while` が取り出して戻したメッセージは、取り出したのが停止の前のときだけ、戻すときに dead letters に送る。停止の後に取り出したものは、`post_stop` か受信キューへの追加の時点で送り済みなので、二度は送らない（`src/test_kit/actor_test.rs`）。

## 検証

`crates/actor-testkit/bundle/specs/interface/test_actor_auto_receive_contract.qnt` は原典だけから書いた最小の仕様である。`tests/test_actor_auto_receive_mbt_test.rs` が、その run を本物の 2 つの probe で再生する。観測する側の probe が、送り、watch し、dead letters を購読する。負の対照は修正前の振る舞いの 3 つの変異で、どれも再生が退ける。止まったときに処理していたメッセージは、`src/test_kit/test_probe_test.rs` の `a_message_in_hand_when_the_probe_stops_goes_to_dead_letters` で確かめる。系を別のスレッドが駆動している間に送った `Identify`・`Kill` は、同じファイルの `an_identify_from_another_thread_while_the_system_runs_is_answered` と `a_kill_from_another_thread_while_the_system_runs_stops_the_probe` で確かめる。どの試験も、#1192 の最初の形（自分の ref をパスで引き直し、処理中のメッセージを受信キューに残す）では落ちる。

- `identify_is_a_message`：`Identify` が受信キューに入り、答えが返らない。最初の `sendIdentify` の段で退ける。
- `kill_is_a_message`：`Kill` が受信キューに入り、target が動き続ける。`sendKill` の段で退ける。
- `queue_is_kept`：止まった target が受信キューを dead letters に送らない。止める段で退ける。

[#1257](https://github.com/fraktor-io/fraktor-rs/issues/1257) で、上の 2 点（別のスレッドからの `Identify`・`Kill`、止まるときに処理中のメッセージ）も同じ仕様の run にした。`identifyFromAnotherThreadIsAnsweredTest` と `killFromAnotherThreadStopsTheWatchedTargetTest` は、中継のアクターが `receive` の中で起こしたスレッドから送り、系を駆動するスレッドが系を持ったままにする。`messageInHandGoesToDeadLettersTest` は、AutoPilot が target にもう 1 通送ってから target を止め、処理中のメッセージと後ろのメッセージの 2 通が dead letters に届くことを見る。負の対照は #1192 の最初の形を表す 2 つの変異で、どちらも再生が退ける。

- `sender_enters_the_system`：送り手のスレッドが系に入って失敗し、答えも停止も起きない。`sendIdentifyFromAnotherThread`・`sendKillFromAnotherThread` の段で退ける。
- `in_hand_is_kept`：処理中のメッセージと後ろのメッセージが dead letters に届かない。`stopWithAMessageInHand` の段で退ける。

## 残る差

ここに書いていた2つの差（停止で `Terminated` が dead letters より先に届くこと、`Kill` で `Error` のログが出ないこと）は、[#1213](https://github.com/fraktor-io/fraktor-rs/issues/1213) で test actor を mailbox を持つアクターにして戻した（`docs/design/issue-1213-test-actor-mailbox.md`）。上の「直し方」の function ref の形は #1213 で置き換えた。
