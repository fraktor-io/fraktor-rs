# #1192 Auto-receive of Kill and Identify on test actor and dead letters on stop

English | [日本語](./issue-1192-test-actor-auto-receive.ja.md)

This document records the fix for [#1192](https://github.com/fraktor-io/fraktor-rs/issues/1192). Following #1166 (`docs/design/issue-1166-test-probe-poison-pill.md`), it restores the remaining upstream `TestActor` behaviors beyond `PoisonPill`.

## Upstream vs. current behavior

| Observation | Pekko v2.0.0 (`9fbd2283b1cf701c90a1223bf621942c191db61f`) | fraktor-rs `main` (`89827d88e`) |
| --- | --- | --- |
| `Identify` | `ActorCell.autoReceiveMessage` replies `sender() ! ActorIdentity(messageId, Some(self))` (`ActorCell.scala:587-599`). It never reaches `TestActor.receive`. | The function ref handler passes it to `TestActor::receive` and enqueues it in the receive queue. The sender receives no reply. |
| `Kill` | Throws `ActorKilledException`. The parent `/system` default decider chooses `Stop` (`FaultHandling.scala:218-220`, `ActorRefProvider.scala:539`). | Enqueued in the receive queue. The test actor does not stop. |
| Stop | `TestActor.postStop` sends each item in the receive queue as `DeadLetter(m.msg, m.sender, self)` to `deadLetters` without removing it from the queue (`TestKit.scala:144-149`). | Does nothing. |

## Fix

Only `spawn_function_ref` in `crates/actor-testkit/bundle/src/test_kit/test_kit_base.rs` and `TestActor` are changed. Kernel `function_ref` stays unchanged because upstream `FunctionRef` has no auto-receive and emits nothing on stop. No test-only entry points are added. The implementation builds on #1191 (holding the self ref as `WeakActorRef` and calling `stop_through_guardian` on `PoisonPill`).

- The handler intercepts `PoisonPill`, `Kill`, and `Identify` before passing messages to `TestActor`. Like `PoisonPill`, `Kill` asks the system guardian to stop the probe, and subsequent messages go to dead letters as in #1191. For `Identify`, the handler replies to the sender with `ActorIdentity` naming its own ref, sent from its own ref. None of these acquire the system permit on the sender thread, so sending while another thread drives the system succeeds.
- Sending the receive queue to dead letters on stop hooks into the existing public `WeakActorSystem::on_termination`. When the terminated ref matches its own ref, `TestActor::post_stop` sends a snapshot of the queue as `DeadLetter` messages to dead letters. Every stop cause (`PoisonPill`, `Kill`, `ActorSystem::stop`, system shutdown) follows the same path. The callback holds a weak reference to `TestActor` so the receive queue is not kept alive after the probe is dropped.
- `post_stop` records the stopped state on `TestActor`. A message currently being processed by an AutoPilot when the probe stops is also sent to dead letters when it later enters the receive queue; upstream runs `postStop` after `receive` returns, when that message is in the queue. Messages waiting to be processed skip AutoPilot and go directly to dead letters, matching upstream where remaining mailbox messages go to dead letters on stop. A message popped and put back by `receive_while` goes to dead letters on put-back only if it was popped before stop; messages popped after stop were already sent during `post_stop` or enqueue and are not sent twice (`src/test_kit/actor_test.rs`).

## Verification

`crates/actor-testkit/bundle/specs/interface/test_actor_auto_receive_contract.qnt` is a minimal spec written solely from upstream behavior. `tests/test_actor_auto_receive_mbt_test.rs` replays its runs with two real probes, where the observer probe sends messages, watches the target, and subscribes to dead letters. Three negative-control mutants represent pre-fix behavior, and replay rejects all three. In-hand message handling on stop is tested by `a_message_in_hand_when_the_probe_stops_goes_to_dead_letters` in `src/test_kit/test_probe_test.rs`. Sending `Identify` and `Kill` while another thread drives the system is tested by `an_identify_from_another_thread_while_the_system_runs_is_answered` and `a_kill_from_another_thread_while_the_system_runs_stops_the_probe` in the same file. All of these tests fail against the initial #1192 draft (which resolved its own ref by path and left in-hand messages in the queue).

- `identify_is_a_message`. `Identify` enters the receive queue and produces no reply. Rejected at the first `sendIdentify` step.
- `kill_is_a_message`. `Kill` enters the receive queue and the target keeps running. Rejected at `sendKill`.
- `queue_is_kept`. A stopped target does not send its receive queue to dead letters. Rejected at the stop step.

In [#1257](https://github.com/fraktor-io/fraktor-rs/issues/1257), cross-thread `Identify`/`Kill` and in-hand messages on stop were also added as runs in the same spec. `identifyFromAnotherThreadIsAnsweredTest` and `killFromAnotherThreadStopsTheWatchedTargetTest` send from a thread spawned inside a relay actor's `receive` while the driving thread holds the system. `messageInHandGoesToDeadLettersTest` has an AutoPilot send another message to the target and then stop it, verifying that both the in-hand message and the queued message reach dead letters. Two negative-control mutants model the initial #1192 draft and are rejected by replay.

- `sender_enters_the_system`. The sender thread enters the system and fails, so neither reply nor stop happens. Rejected at `sendIdentifyFromAnotherThread` and `sendKillFromAnotherThread`.
- `in_hand_is_kept`. Neither the in-hand message nor the following message reaches dead letters. Rejected at `stopWithAMessageInHand`.

## Remaining differences

The two differences formerly listed here (`Terminated` arriving before dead letters on stop, and `Kill` not emitting an `Error` log) were resolved in [#1213](https://github.com/fraktor-io/fraktor-rs/issues/1213) by making the test actor a real mailbox-backed actor (`docs/design/issue-1213-test-actor-mailbox.md`). That change replaced the function-ref design described above.
