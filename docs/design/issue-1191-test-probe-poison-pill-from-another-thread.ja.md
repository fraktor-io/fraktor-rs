# #1191 別のスレッドから TestProbe に送った PoisonPill

[English](./issue-1191-test-probe-poison-pill-from-another-thread.md) | 日本語

[#1191](https://github.com/fraktor-io/fraktor-rs/issues/1191) の直し方を記録する。前提は #1166（[設計](issue-1166-test-probe-poison-pill.ja.md)）で、probe の ref に届いた `PoisonPill` を testkit が止める処理に変えた。

## 原典と現行の照合

| 観測 | Pekko v2.0.0 | fraktor-rs `main`（`89827d88e`） |
| --- | --- | --- |
| `PoisonPill` が処理される場所 | `testActor` の mailbox。送り手は積むだけで、止める処理は mailbox を動かすスレッドで `ActorCell.autoReceiveMessage` が行う（`ActorCell.scala:587-599`） | probe の ref は function ref で、ハンドラーは送り手のスレッドでその場に動く。ハンドラーが `WeakActorSystem::resolve_actor_ref` と `WeakActorSystem::stop` を呼び、どちらも `Executor::lend` で系の permit を取る |
| 系を別のスレッドが駆動しているとき | 送り手は何も待たず、`testActor` は次に mailbox が動くときに止まる | 送り手の `lend` が `try_lock` に失敗して `already borrowed: re-entrant or concurrent use` で panic し、probe は止まらない |
| 系の `stop` | `ActorSystem.stop` は、`/user` と `/system` の子ならガーディアンに `StopChild(actor)` を tell して戻る（`ActorSystem.scala:970-979`）。どのスレッドからでも呼べる | `WeakActorSystem::stop` は permit を取る。`/system/<name>` の function ref はその場で止める |

## 既存の口では足りなかった

最初に、kernel に口を足さない案を試した。probe ごとに止める役の mailbox アクターを `/system` に作り、ハンドラーはそこへ tell するだけにする。系を駆動するスレッドで、そのアクターが probe を止める。

この案は、ブランチの CI（[run 47491832159](https://github.com/fraktor-io/fraktor-rs/actions/runs/47491832159)）で `receive_timeout_clock_test::await_envelope_returns_when_hand_driven_clock_never_advances` を落とした。`TestKit` や `TestProbe` を作るたびに、そのアクターの起動を待つ仕事が系に残り、作った直後の系が idle でなくなるためである。`ActorSelection` も使えない。送り手のスレッドでパスを引き、function ref のハンドラーをその場で呼ぶからである。

そのため、kernel に次の 2 つの口を足す。

## kernel に足す口

### `WeakActorSystem::stop_through_guardian`

`ActorSystem.stop` の `/user` と `/system` の枝（`ActorSystem.scala:975-976`）の写しである。ガーディアンへ `StopChild(target)` を送って戻り、系の permit を取らない。ガーディアンは次に系が動くときに、自分のキューの順で `target` を止める。止まった `target` を watch している側には `Terminated` が届く。ほかの対象に原典は `actor.stop()` を直接呼ぶが、それには permit が要るので、この口は何も送らずに `false` を返す。

実装は `Executor::tell_guardian_to_stop` で、作ったときに決まって変わらないガーディアンと dead letters の ref だけを読み、ガーディアンの境界へ積む。止まったガーディアンに届いた `StopChild` は、#634 の経路どおり `DeadLetter` になる。系のガーディアンが終了フックを待つ間、アクターへの `StopChild` は扱わない。これは原典と、既存の `WeakActorSystem::stop` と同じである（#634）。ただし、対象が `/system` の function ref なら、その間も止める。既存の `WeakActorSystem::stop` は function ref をどの段階でもその場で止め、#1191 の前は終了フックを待つ間の `PoisonPill` でも probe が止まっていた。原典の `TestActor` も、その間に自分の mailbox で止まる。止めないと、probe の `Terminated` を待ってから `TerminationHookDone` を返すフックが答えられず、終了が進まない。

既存の `WeakActorSystem::stop` は変えない。

### `ActorRef::downgrade` と `WeakActorRef`

原典に対応する口はない。Pekko の `ActorRef` は GC に任されるので、関数が自分の入った ref を持っても困らない。fraktor-rs の `ActorRef` は、メッセージの行き先（mailbox や境界）を所有する。ref の行き先が所有するもの、たとえば function ref のハンドラーが、その ref を強参照で持つと循環になり、解放されない。`WeakActorRef` は行き先を弱参照で持ち、`upgrade` で ref に戻す。`upgrade` は、同じアクターへの `ActorRef` がどこかに残っている間だけ成功する。アクターが動いているかどうかは表さない。

## 直し方

`crates/actor-testkit/bundle/src/test_kit/test_kit_base.rs` の `spawn_function_ref` では、次のようにする。

- ハンドラーは自分の ref を `WeakActorRef` で持つ。
- 最初の `PoisonPill` では、`stop_through_guardian` で系のガーディアンに止める要求を送るだけにする。送り手のスレッドでは permit を取らない。
- 最初の `PoisonPill` のあとに届いたメッセージは、受信キューに入れず、probe を宛先とする `DeadLetter` として dead letters に送る。原典で mailbox の中の `PoisonPill` より後ろにあったメッセージが、止まったあとで dead letters に回るのと同じ結果になる。そのあいだに届いた `DeadLetter` と `SuppressedDeadLetter` は捨てる。止まった function ref の境界と同じ扱いで、dead letters を購読した probe が自分の dead letter を受け取り続けないためである。

止まる時期は、送り手のスレッドでその場に止めていた #1166 から、次に系を駆動したときに変わる。`TestProbe` と `TestKit` の待つメソッドはどれも系を駆動するので、`expect_terminated` などで待つ試験の結果は変わらない。

## 検証

- `crates/actor-testkit/bundle/specs/interface/test_probe_poison_pill_contract.qnt` に、別のスレッドから送る段 `sendPoisonPillFromAnotherThread` と、送り手が失敗したかを表す `senderFailed` を足した。原典では送り手は失敗せず、この段は `sendPoisonPill` と同じように probe を止める。run は `poisonPillFromAnotherThreadStopsTheWatchedProbeTest` である。
- `tests/test_probe_poison_pill_mbt_test.rs` の再生では、中継のアクターが自分の `receive` の中で新しいスレッドを起こし、そこから `PoisonPill` を送って join する。系を駆動するスレッドが送りのあいだずっと permit を持つので、時間の競り合いに頼らずに場面を作れる。
- 負の対照は、修正前の振る舞いを表す変異 `sender_enters_the_system` である。送り手が系に入って失敗し、probe は動いたままになる。再生は `sendPoisonPillFromAnotherThread` の段でこれを退ける。#1166 の変異 `pill_is_a_message` は、もとの 2 つの run だけで使う。仕様の中でも、#1190 にならい、修正前の振る舞いを `sendPoisonPillFromAnotherThreadBugSenderFails` として持つ（`step` には入れない）。run `bugSenderEntersTheSystemTest` は、`senderNeverFails` と `stoppedByTheFirstPill` が破れて `invariant` が成り立たないことを `quint test` で示す。
- `PoisonPill` と次の駆動のあいだに送ったメッセージは、`test_probe_test.rs` の `a_message_sent_after_the_poison_pill_goes_to_dead_letters` で確かめる。dead letters を購読した probe でそのあいだに送っても戻ることは、`a_probe_that_subscribes_to_dead_letters_does_not_receive_its_own_after_the_poison_pill` で確かめる。
- `stop_through_guardian` は `system_reentry_test.rs` で確かめる。別のスレッドから呼んでも拒まれず、アクターは止まる。ガーディアンの子でない対象には何も送らない。終了フックを待つ間に function ref は止まり、アクターは待ち続けることは、`system_termination_test.rs` の `stop_through_guardian_stops_a_function_reference_while_waiting_for_a_hook` で確かめる。

## 残る差

- 別のスレッドで AutoPilot の実行が保留されている間に `PoisonPill` が届くと、保留されたメッセージが受信キューに入るより先に probe が止まり、watcher に `Terminated` が届くことがある。#1166 の設計の「残る差」の 1 つ目である。
- 根は、probe が mailbox を持たない function ref であることにある。原典どおり `TestActor` を mailbox を持つアクターにする件は、[#1213](https://github.com/fraktor-io/fraktor-rs/issues/1213) で追う。
