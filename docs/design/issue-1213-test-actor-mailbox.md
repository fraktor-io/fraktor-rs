# #1213 Make test actor a mailbox-backed actor

English | [日本語](./issue-1213-test-actor-mailbox.ja.md)

This document records the evaluation and decision for [#1213](https://github.com/fraktor-io/fraktor-rs/issues/1213). Two temporary difference rows in `docs/pekko-differences.md` (the ordering of dead letters vs. `Terminated` on stop, and missing `Error` logs on `Kill`) both stemmed from the test actor being a function ref.

## Decision

Replace the implementation. As in upstream `TestKit.scala:117-150, 188-198`, the `TestKitBase` test actor is now a real mailbox-backed actor (`TestActor`) spawned under `/system` via `system_actor_of`. The function ref (`WeakActorSystem::function_ref`) and the workaround logic added in #1191 and #1192 were removed.

| Observation | Upstream Pekko v2.0.0 | After replacement |
| --- | --- | --- |
| `PoisonPill`, `Kill`, `Identify` | Handled by `ActorCell.autoReceiveMessage` (`ActorCell.scala:587-599`). | Handled by the kernel cell. testkit does nothing. |
| `Kill` | `/system` default decider turns `ActorKilledException` into `Stop`, and `logFailure` (`FaultHandling.scala:404-422`) emits `Error` (`Kill`). | Kernel supervision stops the actor and emits `Error` (row 184). |
| Stop | `finishTerminate` (`dungeon/FaultHandling.scala:247-269`) runs `postStop` before notifying watchers. `TestActor.postStop` sends the receive queue to dead letters. | `Actor::post_stop_with_context` sends the receive queue to dead letters before the kernel notifies watchers (row 183). |
| `SetIgnore`, `SetAutoPilot` | Messages to the test actor, applied in mailbox order. | Also messages (`set_ignore.rs`, `set_auto_pilot.rs`). The custom mailbox in testkit (pending queue and in-hand flag) was removed. |
| Owner of ignore and AutoPilot | Fields on `TestActor`; cleared on restart when a new instance is created. | Fields on `TestActor`. Only the receive queue (`TestActorQueue`) lives outside restart. |
| Child supervision | `DelegatingSupervisorStrategy`; `TestKit` registers a stopping strategy. | `Actor::supervisor_strategy` returns the stopping strategy. Calls to `register_supervisor_strategy` were removed. |
| Startup | `awaitCond(isStarted, 3.seconds.dilated, 10.millis)`. | `TestKitBase::new` drives the system for up to 3 dilated seconds waiting for the `pre_start` flag. |

## Evaluation results (delivery timing)

Upstream's test actor runs on `CallingThreadDispatcher`, so messages enter the receive queue before `tell` returns. In fraktor's kernel, `DispatcherKind::CallingThread` does not execute ordinary `tell` calls on the sender thread (only `receive_directly` and child-stop system messages). Messages to the test actor therefore enter the receive queue when the system is driven.

- Every waiting method goes through `receive_one` or `expect_no_message` and drives the system. No other entry point reads the receive queue without driving except `take_next` on those two paths.
- Zero-remaining-time waits (`expect_msg_within(Duration::ZERO, ..)` and `expect_no_message(Duration::ZERO)`) observe already-sent messages in upstream. When a wait expires, it calls `settle` before reporting, driving the system until a message enters the test actor's receive queue, the system becomes idle, or 1024 messages are delivered. The cap prevents an actor that sends continuously from extending a wait past its deadline (a ported property checked by `expect_msg_times_out_while_an_actor_keeps_sending` and similar tests).
- Restart. If an AutoPilot or ignore filter panics, the `/system` default supervisor restarts the test actor as in upstream. Default `preRestart` runs `postStop` to send the receive queue to dead letters, and the new instance starts without the AutoPilot or filter (`a_failing_pilot_restarts_the_probe_without_its_pilot_and_filter`).
- AutoPilot runs inside `receive` on the driving thread rather than the sender thread. Messages arriving while it runs wait in the mailbox and reach AutoPilot in order (`messages_from_other_threads_during_a_pilot_run_are_piloted_in_order`).
- `tell` from another thread goes through the kernel boundary like any other actor. The #1191 and #1257 tests (`PoisonPill`, `Identify`, and `Kill` while another thread drives the system) continue to pass unchanged.
- `fraktor-actor` and `fraktor-testkit-typed` tests, including `receive_timeout_clock_test::await_envelope_returns_when_hand_driven_clock_never_advances`, continue to pass after the replacement.

## What remains

- True calling-thread delivery (enqueuing into the receive queue inside `tell`) is not yet present; `settle` on expired waits matches the observable behavior of finding already-sent messages. Once the kernel supports synchronous delivery for ordinary messages on `DispatcherKind::CallingThread` (synchronous `TestFsmRef` delivery, [#259](https://github.com/fraktor-io/fraktor-rs/issues/259)), the test actor will move to that dispatcher and `settle` will be removed.
- This difference is recorded as a temporary divergence in `docs/pekko-differences.md`, tracked by #259.

## Additional cleanups

- `only_notify_when_watching` in `crates/fraktor-actor/tests/death_watch_spec.rs` previously used a relay actor because the test actor was a function ref; it now sends directly to the test actor as in upstream.
- Kernel `WeakActorSystem::register_supervisor_strategy` (`test-support`, `doc(hidden)`) existed only to record child strategies for the function-ref test actor and was deleted once all callers were gone.

## Verification

- `tests/test_actor_cell_semantics_test.rs`: observations for rows 183 and 184 (Neon RED).
- Added `lettersBeforeTerminated` (number of dead letters present when the watcher receives `Terminated`) and `killErrors` (count of `Error` (`Kill`) logs from the target path) to `specs/test_actor_auto_receive.qnt`. `tests/test_actor_auto_receive_mbt_test.rs` replays against real probes. Two negative-control mutants represent pre-replacement behavior and are rejected by replay.
  - `terminated_first`. Notifies watchers before sending the receive queue to dead letters. Rejected at `sendKill` and `stopTarget`.
  - `kill_is_silent`. Stops on `Kill` without emitting `Error`. Rejected at `sendKill` and `sendKillFromAnotherThread`.
- On the Quint side, `bugTerminatedFirstTest` shows that pre-replacement termination violates `queueBeforeTerminated` and `invariant`.
