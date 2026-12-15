# #707: Dropped notices and premature completion when stopping the system from a termination callback

English | [日本語](./issue-707-termination-callback-end.ja.md)

Status: Design, RED tests, production fix, and MBT are in place. None of the Rust code has been compiled or run locally (written while local Rust builds were paused for capacity). Rust verification runs in PR CI. Spec-level checks (`quint test`, `quint run`, and negative controls) were measured locally.

- Code inspected: HEAD `76dedd452` of #702 (branch `j5ik2o/issue-392-std-reentry`). Line numbers below refer to `crates/fraktor-actor/src/kernel/executor/executor_value.rs` at that commit.
- Branch: `j5ik2o/707-red-on-702` was rebased onto `main` after #637 (#736, `16cc57f3`). Line numbers above are from `76dedd452` and differ from current `main`.
- Upstream: Apache Pekko v2.0.0 (`9fbd2283b1cf701c90a1223bf621942c191db61f`)
- Extracted from #702 review comments: [4785648240](https://github.com/fraktor-io/fraktor-rs/pull/702#discussion_r4785648240), [4785873289](https://github.com/fraktor-io/fraktor-rs/pull/702#discussion_r4785873289), and [4785873279](https://github.com/fraktor-io/fraktor-rs/pull/702#discussion_r4785873279)

## Upstream contracts

- `whenTerminated` completes once after all `registerOnTermination` callbacks finish. `TerminationCallbacks` chains each callback behind the previous `Promise` and completes `terminationFuture` after the last callback finishes (`actor/ActorSystem.scala:1335-1363`).
- `WeakActorSystem::on_termination` in fraktor corresponds to termination notices that `ActorClassificationUnsubscriber` receives from watched refs upstream. Its rustdoc promises that the callback runs for every stopped actor (`on_termination` in `kernel/actor_system/weak_actor_system.rs`). Upstream delivers the notice when `sendTerminated` on the stopped ref sends `DeathWatchNotification` to the watcher. Even if the system terminates afterward, no path cancels an accepted notice.

## Root cause

1. Termination callbacks run inside `drive_termination_callbacks` (`:5366-5396`). When a ref is stopped directly, callbacks run inside a permit lend outside any actor run, so `in_run_depth` remains `0`.
2. When a callback stops another ref `B`, `B`'s notice is pushed onto `termination_callback_queue` (`:5356-5364`). Because `driving_termination_callbacks` is set, the outer driver processes it later.
3. Next, the callback stops `/user` and calls `run_until_idle`. When the last top-level actor stops, termination is reserved (`reserve_termination`, `:2961`).
4. At the end of the nested `run_task`, `settle_after_run` (`:5962-5980`) checks only `termination_reserved && in_run_depth == 0 && manual.is_empty()` (`:5969`). Because callback driving is not in that condition, it consumes the reservation, enters `terminate_system`, and reaches `stop_all`. Finalizing `/system` shutdown hooks (`maybe_finish_system_guardian`, `:3435-3446`) also checks only `in_run_depth == 0` (`:3440`).
5. `stop_all` drains and drops `termination_callbacks` and `termination_callback_queue` (`:6594-6595`). `B`'s notice disappears here.
6. At the end of `stop_all`, if no system termination callbacks are registered, it calls `complete_termination` (`:6613-6616`). `ReservationTracker::arm_completion` (`kernel/dispatch/reservation_tracker.rs:80-91`) publishes completion immediately and wakes the `Waker` when mailbox reservations are `0`. Because callback driving holds no reservation, the future completes while the outer callback is still on the stack.

#702 uses `in_run_depth` for nested runs inside `receive`, deferring reservation consumption and `/system` finalization until the outer run ends. Callback driving lacks the same guard. On `main`, calling `weak.stop` inside a callback panics with `already borrowed`, so this path is unreachable there. It was opened by #702 and is not a regression.

## Minimal design

**Count an active termination callback driver like an outer run.**

1. Add `!s.driving_termination_callbacks` to the reservation consumption check in `settle_after_run` (`:5969`) and to `maybe_finish_system_guardian` (`:3440`). Nested runs inside a callback no longer finalize normal termination.
2. At the end of `drive_termination_callbacks`, if this call owned the queue driver and `in_run_depth == 0`, call `settle_after_run`. Once the queue drains and the driving flag clears, this consumes any pending reservation and finalizes `/system`. Drivers running inside an actor run (`in_run_depth > 0`) do nothing and let that run's `settle_after_run` handle it.
3. Leave the queue-clearing code in `stop_all` (`:6594-6595`) unchanged. With steps 1 and 2, normal termination reaches `stop_all` only outside callback driving, so the queue is already empty when cleared.

**Unchanged behavior**

- **Fatal cleanup.** In a system without a catcher, if a callback unwinds, `TerminationCallbackDriver::drop` (`:7953-7959`) clears the flag, and `stop_all` at the next permit entry (`:7887`) drops the queue. This keeps the current contract of not re-running user code after a fatal unwind (the "do not re-run user code after fatal unwind" row in the differences list).
- **Completion publishing (`ReservationTracker`).** Because steps 1 and 2 prevent `stop_all` from running inside callback driving, `arm_completion` does not need driver state. We do not adopt review 4785873279's proposal (adding driver state to completion checks). Deferring termination finalization prevents both dropped notices and premature completion in one place.
- **Reservation consumption at permit entry (`with_permit`, `:7889-7899`).** Nested lends bypass permit entry via `holds_permit`, so this path does not run while driving callbacks.

## Rejected alternatives

- **Have `stop_all` leave the queue for the driver** (review 4785648240 and 4785873289). Callbacks would run after `stop_all`, executing user code in a system whose root is closed and whose tables are empty. That requires new semantics for callbacks calling into a closed system, and completion publishing would still have to be delayed separately.
- **Add driver state to `arm_completion`** (review 4785873279). Prevents premature completion, but queued notices are still dropped.

## RED tests (`crates/fraktor-actor/tests/system_reentry_test.rs`, uncompiled)

The shared setup is `end_the_system_from_a_termination_callback`:

1. Place one top-level actor in the system and create function references `first` and `second`.
2. Poll the termination future once and register a `Waker` that counts wake calls.
3. Have `first`'s callback stop `second`, stop `/user`, and call `run_until_idle`.
4. From outside, call `system.stop(&first)` followed by `run_until_idle`.

| Test | Expected | Predicted on `76dedd45` (unmeasured) |
| --- | --- | --- |
| `ending_the_system_from_a_termination_callback_keeps_the_notices_it_queued` | `second`'s notice runs once | `0` times (`stop_all` drops it) |
| `an_end_started_from_a_termination_callback_completes_after_the_callback_returns` | Future is pending with `0` wakes when `first` returns; still pending during `second`'s notice; completes at the end with `1` wake | Already completed with `1` wake when `first` returns; no entry for `second` |

Controls are two tests from #702: `a_termination_callback_may_stop_another_function_reference` (callback does not stop the system) and `termination_started_from_receive_completes_once_after_the_receive_returns` (stopping the system from `receive`).

## Checks after builds resume

1. Confirm both RED tests fail on `76dedd45` for the predicted reasons. In particular, check whether one `run_until_idle` progresses from stopping `/user` all the way to `stop_all`. If not, re-read the stop path for actors under `/user` and adjust the test setup.
2. Confirm `TerminationFuture` is `Send` so `EndFromCallback` can be sent over `mpsc`.
3. Confirm the `settle_after_run` call in design step 2 does not start a second termination when driving inside `terminate_system` (while `terminating_system` is set). Reading the code, `settle_after_run` checks `!s.terminating_system`, so this should not happen.
4. Check whether we can add a RED test that triggers `/system` hook finalization (`maybe_finish_system_guardian`) from inside a callback, processing the last hook's completion from the callback rather than from a hook actor's `receive`.
5. Check whether upstream has an ordering where a `Terminated` message in a watcher's mailbox goes to dead letters because the watcher itself stops. Because fraktor callbacks have no mailbox, align with the rustdoc contract that accepted notices are delivered once.

## Changes included

**Production fix** (`executor_value.rs`)

- Added `!s.driving_termination_callbacks` to reservation consumption in `settle_after_run` and to `maybe_finish_system_guardian`.
- At the end of `drive_termination_callbacks`, call `settle_after_run` when `in_run_depth == 0`. Read the depth under the same lock that checks for an empty queue so no extra lock is taken. This finalizes termination reserved inside a callback only after all queued notices finish running.
- Documented in `WeakActorSystem::on_termination` rustdoc that termination started by a callback completes after the callback returns.

**Spec:** `crates/fraktor-actor/specs/termination_callback_end.qnt` (new)

- Inputs: `stop_first` (stopping `first` from outside enters its callback), `stop_second`, `stop_user`, `run` (drives the system inside the callback and reserves termination), `return` (callback returns, runs queued notices, then finalizes reserved termination), and `drive` (external drive).
- Four invariants: `completedOnlyAfterTheCallbacks` (the future does not complete while a callback runs), `everyAcceptedNoticeRuns` (every ref stopped before termination runs its callback), `noticesRunOnce`, and `wokenOnce`.
- System termination also stops refs that have not stopped yet (here `second`), and their callbacks run before termination completes. The first CI run observed `["first", "second"]` at `return` when replaying the no-sibling-stop run, so this was added to the spec.
- Buggy variant `nestedRunBugEnds` lets a nested run inside a callback finalize termination. The run `bugEndsInsideTheCallbackTest` shows that it violates two invariants.
- Registered in `quint-verify.json`.

**MBT:** `crates/fraktor-actor/tests/termination_callback_end_replay_test.rs` (new)

- Fixture: `crates/fraktor-actor/tests/termination_callback_end_traces.json`. Generated and checked by `scripts/termination_callback_end_traces.py` (`--check`). Uses seed `0x707` and stores the four non-bug runs (`endFromACallbackTest`, `endFromACallbackWithoutASiblingTest`, `endOnTheNextDriveTest`, and `noEndTest`).
- `first`'s callback pops in-callback inputs from the script in order, runs them, and compares against the spec state on the spot (callbacks run, future completion, and wake count). `return` and `drive` are checked outside. State before the callback returns is checked step by step.
- Has no `#[ignore]`, so it runs in the CI check job.

**Negative controls**

- Spec (measured): Replacing `nestedRun` with `nestedRunBugEnds` in `step` caused `quint run --invariant=invariant` (20 steps, 10,000 runs) to find a violation. Checking `completedOnlyAfterTheCallbacks` or `everyAcceptedNoticeRuns` alone also found violations. Apalache (`quint verify --max-steps=6`, matching Quint Verify Gate) also found a violation. The fixed spec has zero violations in simulation and in Apalache at 5, 6, and 8 steps (also zero violations at 5 and 6 steps on Quint 0.35.0 and Apalache 0.62.4).
- `drive` in the spec is enabled whenever outside a callback (a no-op if nothing is pending). Without this, Apalache reports a deadlock at step 6 once termination finishes.
- Rust (to be measured after builds resume): Reverting the production fix above (removing `!s.driving_termination_callbacks` from `settle_after_run` and `maybe_finish_system_guardian`, and removing `settle_after_run` at the end of the driver) and running `cargo test -p fraktor-actor --test termination_callback_end_replay_test` should fail `end_from_a_callback` and `end_from_a_callback_without_a_sibling` at the `run` check (`run: the end completed`). `no_end` and `end_on_the_next_drive` should pass both before and after the fix (controls). Both RED tests in `system_reentry_test` should also fail.

**Note on `beginStop` in `function_ref.qnt`:** Quint 0.32 parsed `failed' = failed and not(escaped)` as `(failed' = failed) and not(escaped)`. We added parentheses partway through this PR, but #812 on `main` upgraded to Quint 0.35 and split it into two conditions keeping the 0.32 reading. The mismatch with intent is tracked in #819, so it was removed from this PR.

## Relation to #637

#637 landed on `main` in #736 (`16cc57f3`). Termination finalization sits at the end of #637's driver (after `driver.armed = false`). Because #637 keeps driving even when a callback panics, execution always reaches this tail. When a system without a catcher unwinds, execution does not reach the tail and fatal cleanup handles it (see "Unchanged behavior" above). Because #637 carries the failure value out to the exit of `with_permit`, re-throwing happens after system termination callbacks and completion publishing.

#578 removed that re-throw: a caught callback panic is now reported at once as an `Error` from `org.apache.pekko.dispatch.Dispatcher`, as Pekko's `reportFailure` reports a throwing termination callback (`AbstractDispatcher.scala:220-224`), and never reaches the caller.
