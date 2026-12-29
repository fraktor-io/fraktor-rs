# #1191 PoisonPill sent to TestProbe from another thread

English | [日本語](./issue-1191-test-probe-poison-pill-from-another-thread.ja.md)

This document records the fix for [#1191](https://github.com/fraktor-io/fraktor-rs/issues/1191). It builds on #1166 ([design](issue-1166-test-probe-poison-pill.md)), which changed testkit so that a `PoisonPill` delivered to a probe ref stops the probe.

## Upstream vs. current behavior

| Observation | Pekko v2.0.0 | fraktor-rs `main` (`89827d88e`) |
| --- | --- | --- |
| Where `PoisonPill` is handled | In the `testActor` mailbox. The sender only enqueues it, and `ActorCell.autoReceiveMessage` stops the actor on the thread driving the mailbox (`ActorCell.scala:587-599`). | The probe ref is a function ref whose handler runs inline on the sender thread. The handler calls `WeakActorSystem::resolve_actor_ref` and `WeakActorSystem::stop`, both of which acquire the system permit via `Executor::lend`. |
| When another thread is driving the system | The sender does not wait, and `testActor` stops the next time its mailbox runs. | The sender's `lend` fails `try_lock` and panics with `already borrowed: re-entrant or concurrent use`, leaving the probe running. |
| System `stop` | For children of `/user` and `/system`, `ActorSystem.stop` tells `StopChild(actor)` to the guardian and returns (`ActorSystem.scala:970-979`). Callable from any thread. | `WeakActorSystem::stop` acquires the permit. A function ref under `/system/<name>` stops inline. |

## Why existing entry points were not enough

We first tried an approach that added no new kernel entry points. Each probe spawned a dedicated stopper mailbox actor under `/system`, and the handler only sent a tell to that actor so the system-driving thread would stop the probe.

That approach failed `receive_timeout_clock_test::await_envelope_returns_when_hand_driven_clock_never_advances` in branch CI ([run 47491832159](https://github.com/fraktor-io/fraktor-rs/actions/runs/47491832159)). Every `TestKit` or `TestProbe` creation left pending startup work for that actor in the system, so a newly created system was no longer idle. `ActorSelection` cannot be used either, because it resolves the path on the sender thread and invokes the function ref handler inline.

We therefore add two entry points to the kernel.

## Kernel additions

### `WeakActorSystem::stop_through_guardian`

This mirrors the `/user` and `/system` branches of `ActorSystem.stop` (`ActorSystem.scala:975-976`). It sends `StopChild(target)` to the guardian and returns without acquiring the system permit. The guardian stops `target` in queue order on the next system drive, and watchers of `target` receive `Terminated`. For other targets, upstream calls `actor.stop()` directly, which requires the permit, so this method sends nothing and returns `false`.

The implementation is `Executor::tell_guardian_to_stop`. It reads only the immutable guardian and dead-letter refs fixed at construction time and enqueues onto the guardian boundary. A `StopChild` sent to a stopped guardian becomes a `DeadLetter` through the #634 path. While the system guardian is waiting for termination hooks, it does not process `StopChild` for actors, matching upstream and existing `WeakActorSystem::stop` (#634). However, if the target is a `/system` function ref, it still stops during that phase. Existing `WeakActorSystem::stop` stops function refs inline in any phase, and before #1191 a `PoisonPill` sent while waiting for termination hooks stopped the probe. Upstream `TestActor` also stops in its own mailbox during that phase. Without stopping it, a hook that waits for a probe's `Terminated` before sending `TerminationHookDone` can never reply, stalling termination.

Existing `WeakActorSystem::stop` stays unchanged.

### `ActorRef::downgrade` and `WeakActorRef`

There is no upstream equivalent. Pekko relies on GC for `ActorRef`, so a function holding its own ref causes no leak. In fraktor-rs, `ActorRef` owns its message target (mailbox or boundary). If something owned by that target, such as a function ref handler, holds a strong `ActorRef` to itself, it forms a reference cycle and never frees. `WeakActorRef` holds a weak reference to the target and converts back via `upgrade`. `upgrade` succeeds only while at least one strong `ActorRef` to the same actor still exists; it does not indicate whether the actor is alive.

## Fix

In `spawn_function_ref` (`crates/actor-testkit/bundle/src/test_kit/test_kit_base.rs`), we make the following changes.

- The handler holds its own ref as a `WeakActorRef`.
- On the first `PoisonPill`, the handler only asks the system guardian to stop the probe via `stop_through_guardian`, acquiring no permit on the sender thread.
- Messages arriving after the first `PoisonPill` do not enter the receive queue. Instead, they go to dead letters as `DeadLetter` addressed to the probe. This matches upstream, where messages behind `PoisonPill` in the mailbox go to dead letters after the actor stops. `DeadLetter` and `SuppressedDeadLetter` arriving in that window are dropped, matching a stopped function ref boundary so a probe subscribed to dead letters does not keep receiving its own dead letters.

Stop timing shifts from inline on the sender thread (#1166) to the next system drive. All waiting methods on `TestProbe` and `TestKit` drive the system, so tests waiting on `expect_terminated` or similar keep the same results.

## Verification

- Added `sendPoisonPillFromAnotherThread` and `senderFailed` to `crates/actor-testkit/bundle/specs/interface/test_probe_poison_pill_contract.qnt`. Upstream senders never fail, and this step stops the probe the same way `sendPoisonPill` does. The run is `poisonPillFromAnotherThreadStopsTheWatchedProbeTest`.
- In `tests/test_probe_poison_pill_mbt_test.rs`, a relay actor spawns a new thread inside its `receive`, sends `PoisonPill` from that thread, and joins it. Because the driving thread holds the permit throughout the send, the scenario triggers deterministically without relying on timing races.
- The negative control is the mutant `sender_enters_the_system`, representing the pre-fix behavior where the sender enters the system, fails, and leaves the probe running. Replay rejects it at `sendPoisonPillFromAnotherThread`. The #1166 mutant `pill_is_a_message` applies only to the original two runs. Following #1190, the spec also keeps the pre-fix action `sendPoisonPillFromAnotherThreadBugSenderFails` (excluded from `step`). The run `bugSenderEntersTheSystemTest` proves under `quint test` that `senderNeverFails`, `stoppedByTheFirstPill`, and `invariant` fail.
- Messages sent between `PoisonPill` and the next drive are verified by `a_message_sent_after_the_poison_pill_goes_to_dead_letters` in `test_probe_test.rs`. Avoiding self-delivery when subscribed to dead letters is verified by `a_probe_that_subscribes_to_dead_letters_does_not_receive_its_own_after_the_poison_pill`.
- `stop_through_guardian` is verified in `system_reentry_test.rs`: calling it from another thread succeeds and stops the actor, and non-guardian children receive nothing. Stopping a function ref while waiting for a termination hook while actors keep waiting is verified by `stop_through_guardian_stops_a_function_reference_while_waiting_for_a_hook` in `system_termination_test.rs`.

## Remaining differences

- If `PoisonPill` arrives while an AutoPilot execution is pending on another thread, the probe can stop and deliver `Terminated` to watchers before the pending message enters the receive queue. This is the first item in the remaining differences of the #1166 design.
- The root cause is that probes are mailboxless function refs. Making `TestActor` a real actor with a mailbox as in upstream is tracked in [#1213](https://github.com/fraktor-io/fraktor-rs/issues/1213).
