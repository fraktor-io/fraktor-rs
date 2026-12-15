# stash からあふれた `Terminated` の再登録

[English](./issue-1118-unstashed-terminated.md) | 日本語

Pekko v2.0.0 は、有界 mailbox の先頭への挿入があふれると通知を dead letters に送る。挿入処理から戻ると、stash は `terminatedQueuedFor(ref, None)` で同じ監視対象を再登録する。`receivedTerminated` は登録を消費してから通知を `receive` に渡す。 [`Mailbox.scala:642-650`](https://github.com/apache/pekko/blob/v2.0.0/actor/src/main/scala/org/apache/pekko/dispatch/Mailbox.scala#L642-L650)、[`Stash.scala:270-276`](https://github.com/apache/pekko/blob/v2.0.0/actor/src/main/scala/org/apache/pekko/actor/Stash.scala#L270-L276)、[`DeathWatch.scala:82-94`](https://github.com/apache/pekko/blob/v2.0.0/actor/src/main/scala/org/apache/pekko/actor/dungeon/DeathWatch.scala#L82-L94)、[`DeathWatch.scala:118-120`](https://github.com/apache/pekko/blob/v2.0.0/actor/src/main/scala/org/apache/pekko/actor/dungeon/DeathWatch.scala#L118-L120)

`unstash_envelopes` は、容量の事前判定と `Mailbox::send_first` の両方であふれた通知を dead letters に送る。開いている有界 deque では、あふれた通知を `DeathWatch::retain_rejected` で登録し、`DeathWatch::queue_terminated` は実際に mailbox に入った通知を数える。受信時は `prepare_terminated_message` が登録を消費する。

`bounded_stash.qnt` では stash と mailbox の容量を各3、監視対象を1件、送り直しを最大2回とする。生きている受信側への再配送をモデル化し、事前の容量判定後に空きが埋まる経路は購読者が再入する Rust 試験で扱う。

| モデル | Rust |
|---|---|
| `stashTerminated`、`stashed` | 監視対象を停止し、届いた通知を `ActorContext::try_stash` で保持する |
| `unstashAll`、`dead`、`termination.registered` | `ActorContext::unstash_all` が登録と dead letters への配送を行う |
| `resendTerminated`、`resentReceives` | 空いた mailbox に保持した通知を送り、`prepare_terminated_message` を通って `Actor::receive` に届いた回数を数える |
