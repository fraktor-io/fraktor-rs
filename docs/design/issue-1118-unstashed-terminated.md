# Re-registering `Terminated` overflowed from stash

English | [日本語](./issue-1118-unstashed-terminated.ja.md)

In Pekko v2.0.0, when prepending to a bounded mailbox overflows, the notification is sent to dead letters. After the prepend returns, stash re-registers the same watched actor with `terminatedQueuedFor(ref, None)`. `receivedTerminated` consumes that registration before passing the notification to `receive`. [`Mailbox.scala:642-650`](https://github.com/apache/pekko/blob/v2.0.0/actor/src/main/scala/org/apache/pekko/dispatch/Mailbox.scala#L642-L650), [`Stash.scala:270-276`](https://github.com/apache/pekko/blob/v2.0.0/actor/src/main/scala/org/apache/pekko/actor/Stash.scala#L270-L276), [`DeathWatch.scala:82-94`](https://github.com/apache/pekko/blob/v2.0.0/actor/src/main/scala/org/apache/pekko/actor/dungeon/DeathWatch.scala#L82-L94), [`DeathWatch.scala:118-120`](https://github.com/apache/pekko/blob/v2.0.0/actor/src/main/scala/org/apache/pekko/actor/dungeon/DeathWatch.scala#L118-L120)

`unstash_envelopes` sends notifications to dead letters when either the capacity pre-check or `Mailbox::send_first` overflows. On an open bounded deque, overflowed notifications are registered via `DeathWatch::retain_rejected`, while `DeathWatch::queue_terminated` counts only notifications that entered the mailbox. On delivery, `prepare_terminated_message` consumes the registration.

`bounded_stash.qnt` sets both stash and mailbox capacities to 3, with 1 watched target and up to 2 redeliveries. It models redelivery to a live receiver. The path where free space fills up after the capacity pre-check is covered by a Rust test with a re-entrant subscriber.

| Model | Rust |
|---|---|
| `stashTerminated`, `stashed` | Stop the watched actor and hold the received notification with `ActorContext::try_stash` |
| `unstashAll`, `dead`, `termination.registered` | `ActorContext::unstash_all` performs registration and dead-letter delivery |
| `resendTerminated`, `resentReceives` | Send the retained notification into a freed mailbox and count deliveries that reach `Actor::receive` through `prepare_terminated_message` |
