# Adding Execution Regions and System Reentrancy to `system_termination.qnt` (#1288)

English | [日本語](./issue-1288-system-termination-reentry.ja.md)

This work continues #1265. It applies the pattern from #1265 (splitting execution regions, external calls, and reentrancy into separate actions, and placing the pre-fix behavior as a bug action excluded from `step`; see `docs/design/issue-1265-qnt-lock-reentry-panic.md`) to `crates/fraktor-actor/specs/system_termination.qnt`. Production code is unchanged.

## Target bugs

The target bugs are #688 (reentering the system from the same thread while receiving under `std`) and #708 (deferring `terminate()` called inside `receive` until the end of the outer run; see `docs/design/issue-708-terminate-from-receive.md`). Before #708, calling `terminate()` inside `receive` stopped the system immediately, skipped `postStop` on the calling actor, and completed the termination future mid-receive. Issue #689 (`no_std` reentrancy) allows reentrancy in the same region under `no_std` and shares the behavioral shape of #688.

`terminate_from_receive.qnt` (#708) is a small spec covering only `receive` and `terminate()`. It does not model shutdown ordering, termination callbacks, or callback registration. This PR adds execution regions and reentrancy to `system_termination.qnt`, which models those behaviors, so shutdown ordering and callback reentrancy are verified in a single spec. `terminate_from_receive.qnt` and its replay remain unchanged.

## Upstream correspondence

- `terminate()` sets `terminating` and calls `finalTerminate()`, which only stops the user guardian (`ActorSystem.scala:1120-1148`). The stop directive arrives at the calling actor as a `Terminate` system message and is processed after the current receive finishes (`dispatch/Mailbox.scala:287-290`). As a result, termination triggered inside `receive` runs after `receive` returns.
- `registerOnTermination` delegates to `TerminationCallbacks.add`. Once the root guardian finishes stopping, `ref` becomes `null`, and subsequent `add` calls fail with `RejectedExecutionException` (`ActorSystem.scala:1335-1363`). Because callbacks run after the root guardian stops, registering a callback from inside a callback is rejected.

In fraktor, `receive` executes while the system driver holds an execution permit, and calls made inside `receive` reuse that permit (#688). Calling `terminate()` inside `receive` only records a reservation in `terminate_system` (`termination_reserved`), and `settle_after_run` at the end of the outermost run consumes that reservation (#708). System termination callbacks run after the permit is released (`run_system_termination_callbacks` in `with_permit`), and registration is closed beforehand (`close_and_take`).

## Added state and actions

State variables: `region` (which user-code call is currently running: `"none"`, `"receive"`, or `"callbacks"`) and `reserved` (a reservation left by `terminate()` inside `receive`).

| Step | Action | In `step` |
|---|---|---|
| Driver dispatches a receive on the leaf actor (region start) | `drive` | Yes |
| `terminate()` inside `receive` (reserves and returns) | `reenterTerminate` | Yes |
| `terminate()` inside `receive` starts shutdown immediately (pre-fix) | `reenterTerminateBugAtOnce` | No |
| `registerOnTermination` inside `receive` or callbacks | `reenterRegister(c)` | Yes |
| Registration inside a callback is accepted (broken variant) | `reenterRegisterBugAccepted(c)` | No |
| `receive` returns (region end) | `release` | Yes |
| Driver consumes the reservation and starts shutdown | `settleReserved` | Yes |
| Callbacks return (callback region end) | `callbacksReturn` | Yes |

`runCallbacks` opens the callback region. `completeWhenTerminated` is enabled only outside any region. External inputs (`request`, `registerCallback`) are also enabled only outside any region. Registration logic is shared in `register(c)`, with `registerCallback(c)` called outside a region and `reenterRegister(c)` called inside a region. Action names `drive` and `release` match the #1265 design.

## Invariants

The following conditions were added to `invariant`:

- `endAfterTheReceive`: Shutdown does not start while inside the receive region. In any run that records a receive, shutdown records (`postStop`, each actor's termination, and `whenTerminated`) appear after `receiveReturns`.
- `registrationClosedInCallbacks`: Once callbacks start, every accepted callback has run. Accepting a registration inside a callback violates this invariant.
- Valid `region` values, the `callbacks` region occurs only after callbacks have run, and `reserved` is set only before shutdown begins.

Because the existing `invariant` uses `0.to(i - 1)`, `quint verify` (Apalache) rejects it. The receive-region portion was extracted into `receiveReentryInvariant` and registered in `quint-verify/system_termination.json` (`max_steps` 6, full 8). Locally, 8 steps passed with no violations (about 36 seconds), while a copy with `reenterTerminate` switched to the pre-fix behavior failed at step 2.

Reaching `runCallbacks` for the callback region takes 13 steps. Running `quint verify` on `registrationClosedInCallbacks` at 14 steps did not finish within 15 minutes locally. That invariant is therefore omitted from `quint verify` and checked via the `registerFromACallbackTest` run (`quint test`) and CI simulation (`quint run --invariant=invariant`). A copy that accepts registration inside a callback violated the invariant immediately across 3 local runs of 10,000 traces at 20 steps.

## Runs

- `terminateFromReceiveTest`: Registers one callback, then inside the leaf actor's receive registers another callback and calls `terminate()`. Shutdown proceeds after `receive` returns, callbacks run in reverse order, and registration inside the last callback is rejected.
- `terminateAtOnceInTheReceiveTest`: Uses `reenterTerminateBugAtOnce` to show that shutdown starts inside `receive` and `postStop` is recorded before `receiveReturns`, asserted with `expect(not(endAfterTheReceive) and not(invariant))`.
- `registerFromACallbackTest`: Uses `reenterRegisterBugAccepted` to show that accepting registration inside a callback fails, asserted with `expect(not(registrationClosedInCallbacks) and not(invariant))`.

`callbacksReturn` was added after `runCallbacks` in existing runs.

## Replay and negative controls

Replay lives in `crates/fraktor-actor/tests/system_termination_mbt_test.rs`.

- `drive` sends one message to the leaf actor and drives the system through `WeakActorSystem`. The leaf actor's receive invokes `reenterRegister` and `reenterTerminate` in the order they appear between `drive` and `release` in the run (`terminate()` obtains and calls the shared `ActorSystem`). Any `reenterRegister` between `runCallbacks` and `callbacksReturn` is invoked by the first registered callback (which runs last). Steps inside the region and shutdown steps are driven by the system itself, so state is compared before inputs and at the end of the run.
- Negative control `terminate_at_once_in_the_receive`: Replaces `reenterTerminate` with the pre-fix action and moves `release` after shutdown. The mutant expects `postStop` before `receiveReturns`, while the implementation records `postStop` after `receiveReturns`, so the replay rejects it on log mismatch at the end of the run.
- Negative control `register_from_a_callback`: Accepts registration inside a callback. The implementation rejects it and records `refused:cbC`, so the replay rejects the mutant.

In the pre-fix implementation (before #708), `terminate()` inside `receive` stopped the system immediately without running `postStop` on the leaf actor, causing the positive replay to fail at the end of the run due to log mismatch. Because this PR does not change production code, the negative-control mutants cover the pre-fix check.
