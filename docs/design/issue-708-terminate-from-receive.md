# #708: Defer `ActorSystem::terminate` called from `receive` until the outer run ends

English | [日本語](./issue-708-terminate-from-receive.ja.md)

The inspected code is HEAD `76dedd45` of #702 (branch `j5ik2o/issue-392-std-reentry`), and line numbers below refer to that commit. Upstream is Apache Pekko v2.0.0 (`9fbd2283`). #702 merged into `main` (`37a7d86d`), and #393 also merged into `main` (`d89b284f`). The implementation was rebased onto `main` `d89b284f`. Because it was written while local Rust builds were paused, the RED test, implementation, and MBT were not compiled locally and verification is delegated to CI.

## Upstream behavior

- `terminate()` (`ActorSystem.scala:1120-1135`) sets `terminating`, calls `finalTerminate()`, and returns `whenTerminated`. Even with coordinated shutdown enabled, it ends at `finalTerminate()`.
- `finalTerminate()` (`ActorSystem.scala:1143-1148`) stops the dead-letter listener and calls `guardian.stop()`. Stopping `/user` proceeds asynchronously as a `Terminate` system message.
- As a result, calling `terminate()` from an actor's `receive` lets that receive run to completion. That actor's `postStop` runs later when `Terminate` is processed after `receive` returns. `whenTerminated` completes once after `/user`, `/system`, and root finish stopping in order (`ActorRefProvider.scala:464-468`).

## Current fraktor behavior (#702 HEAD)

1. `ActorSystem::terminate` (`actor_system_value.rs:848`) calls `terminate_system()` via `Executor::lend`. When the receiving thread already holds the execution permit for the same system, permit reuse from #688 allows the call (`Executor::lend`, `executor_value.rs:7859-7863`).
2. `terminate_system()` (`executor_value.rs:6321`) ignores `in_run_depth` and terminates the system immediately.
3. `drive_branch()` (`executor_value.rs:6481-6502`) cannot stop the currently receiving actor because its cell is checked out of its mailbox. It exits after four idle iterations.
4. `stop_all()` closes mailboxes and drops the queued `Terminate`. The termination future completes mid-receive.
5. When `receive` returns, `release_cell()` only drops the cell. The actor's `post_stop` never runs.

This path is reached when the caller shares `ActorSystem` behind an external mutex and drives the system through `WeakActorSystem`. On `main`, the same call panicked with `already borrowed`, so this is not a regression.

## Root cause

Explicit termination is not deferred when called from a nested run. Termination triggered from inside the system (when `/user` finishes stopping via `reserve_termination` in `stop_user_guardian`, `executor_value.rs:2961`) already uses a reservation. That reservation is consumed either in `settle_after_run` at the end of the outermost run (`executor_value.rs:5962-5980`) or at the next permit entry (`with_permit`, `executor_value.rs:7889-7899`) when `in_run_depth == 0` and no queued work remains. Explicit termination bypasses this mechanism.

## Minimal design

Check the following conditions in order at the entry of `terminate_system()`:

1. If the system is already terminated, do nothing (unchanged).
2. If `terminating_system` is set, do nothing (unchanged; covers calls from `post_stop` during shutdown).
3. **New.** If `in_run_depth > 0`, set `termination_reserved` and return. Do not set `terminating_system`.
4. Otherwise, terminate the system immediately as before.

Perform check 3 inside the `inner` lock in the same closure as check 2. This produces the following behavior:

- `terminate()` called from `receive` only reserves termination and returns a pending future.
- After `receive` returns and the cell returns to its mailbox, `settle_after_run` on the outermost run consumes the reservation and calls `terminate_system()` with `in_run_depth == 0`. `drive_branch()` stops the calling actor normally, so `post_stop` runs once and the future completes once afterward.
- Placing the check in `terminate_system()` instead of `ActorSystem::terminate` keeps all entry points (`settle_after_run`, `with_permit` entry, and post-unwind termination from #393) under one rule. All other entry points call it at `in_run_depth == 0`, so their behavior is unchanged.

Public APIs do not change. On `no_std` systems, re-entry from inside `receive` is still rejected (#689), so this path is not reached.

### Rejected alternatives

- **Call `stop_user_guardian()` immediately.** Closer in shape to upstream `guardian.stop()`, but it would duplicate `terminate_system()` logic for stopping dead-letter listeners and `TerminationOrder::SystemFirst`. Rejected to avoid two entry paths.
- **Check depth only in `ActorSystem::terminate`.** Every entry point would need its own check, and post-unwind termination from #393 calls `terminate_system()` directly. Rejected.

## Remaining difference from upstream (verify before adding to the list)

The reservation is not consumed until queued work (`manual`) is empty. Upstream processes `/user` shutdown as a system message ahead of normal messages (`dispatch/Mailbox.scala:265`, `287-290`), so actors process fewer remaining messages than in fraktor. An actor that keeps sending messages to itself prevents the reservation from ever being consumed. This property belongs to the existing reservation mechanism and is not new to #708. Check whether it is already listed in the differences list; if not, open a separate issue.

## Relation to #393

- The #393 `off` path catches the panic at the outermost call, reacquires `with_permit`, and calls `terminate_system()`. By then unwinding has reset `in_run_depth` to `0`, so check 3 does not trigger.
- #393 treats a delivery panic while `termination_reserved` is set as a delivery during shutdown and does not fire immediately (the third of four temporary divergences). After #708, a panic in the same run after calling `terminate()` from `receive` also falls into this case. Upstream still sends fatal failures after `terminate()` to the uncaught handler. This is recorded in the post-#708 form in #737 (opened by #393) and in the third row of the differences list.

## RED test

`terminate_from_receive_runs_the_callers_post_stop_before_the_end` in `crates/actor/bundle/tests/system_reentry_test.rs`. It shares the system via `Arc<Mutex<Option<ActorSystem>>>` and drives it through `WeakActorSystem`. In `receive`, the actor calls `terminate()` on the shared system and records whether the returned future is already completed. It also records `post_stop`.

- Expected: log order is `["receive returns, terminated false", "post_stop"]`, after which the future completes and wakes the waker once.
- Predicted failure on current behavior: log is `["receive returns, terminated true"]` (future completes mid-receive and `post_stop` never runs). Measure after builds resume.

## Checks after builds resume

1. Confirm the RED test fails for the predicted reason without getting stuck in `drive_branch` idle loops or panicking.
2. Confirm the RED test passes after applying the design, and that `system_reentry_test`, `when_terminated_test`, and `actor_system_value` unit tests continue to pass.
3. Confirm calling `terminate()` from `TestActorRef::receive_directly` (which holds `InRunGuard`) is also deferred and consumed by `settle_after_run`.
4. Confirm calling `terminate()` from `post_stop` during shutdown (check 2) leaves no stale reservation. `drive_branch` clears `termination_reserved` on each pass, so none should remain.
5. Check whether the property in "Remaining difference from upstream" is already in the differences list.

## MBT

- Spec: `crates/actor/kernel/specs/interface/terminate_from_receive_contract.qnt`. No existing `.qnt` spec covered calling `terminate()` from `receive` (`system_termination.qnt` models shutdown ordering without mid-receive calls). Wrote this spec solely from upstream `ActorSystem.scala:1120-1148`, `dispatch/Mailbox.scala:287-290`, and `ActorRefProvider.scala:464-468`. Invariants: `terminate()` does not return completed inside `receive`, `postStop` runs once after `receive` returns, and completion happens once after `postStop`.
- Replay: `crates/actor/bundle/tests/terminate_from_receive_replay_test.rs`. Reads the pinned fixture `crates/actor/bundle/tests/terminate_from_receive_traces.json` (regenerated by `scripts/terminate_from_receive_traces.py`, drift checked with `--check`). Verifies that each trace state's `log` matches the prefix of the observed sequence.
- Negative control (to be measured after builds resume): On the pre-fix behavior, observations should be `["receive", "terminate:completed", "receiveReturns"]` and fail at the third trace state (`terminate:pending`).
