# Add driving-Future drop termination and same-worker wait to tokio_tick_shutdown.qnt (#1279)

English | [日本語](./issue-1279-tokio-tick-shutdown-drop.ja.md)

This continues #1265 by applying its action style (splitting lock sections, external calls, re-entry, and panics into standalone actions, and placing pre-fix behavior in bug actions excluded from `step`) to `crates/actor/adaptor-tokio/specs/interface/tokio_tick_shutdown_contract.qnt`.

## Target bug

The issue and the #1265 table cite #1150, which is the `Recreate` bug. The bug on this path is #1142 (detaching termination from the runtime worker when the driving Future is cancelled, fixed in #1152). This document and spec target #1142.

In #1142, cancelling an idle `ActorSystem::drive_async` Future caused the Future's `drop` to drop the system, running shutdown and termination callbacks inline on the same worker. When a callback waited for a reply from another task on the same current-thread runtime, that task could not run because the worker was occupied, deadlocking the worker.

## Upstream correspondence

In Pekko v2.0.0, `terminate()` starts shutdown and returns immediately (`ActorSystem.scala:1120-1134`). Termination callbacks are chained with `andThen` by `TerminationCallbacks` and run on the system's dispatcher (`ExecutionContext`) (`ActorSystem.scala:1335-1363`), never on the thread that called `terminate()`. `handOffTermination` corresponds to this hand-off.

There is no upstream counterpart to dropping a driving Future on a Tokio worker, because Pekko runs on dispatcher threads without a user-cancellable driving Future. Because fraktor drives the system on the user's runtime, dropping the Future is a termination entry point. The spec models that entry point as `cancelIdleDrive` and separates where termination runs into the next step.

## Added actions

Names follow the #1265 design (`docs/design/issue-1265-qnt-lock-reentry-panic.md`, #1297) and `repeating_message_scheduler.qnt` (#1280). Bug actions use `<verb>Bug<whatHappens>` and stay out of `step`.

| Step | Action | Phase transition | In `step` |
|---|---|---|---|
| Cancel (drop) the driving Future | `cancelIdleDrive` | `ActorIdle` -> `Dropped` | Yes |
| Hand termination off to another execution context | `handOffTermination` | `Dropped` -> `CallbackRunning` (`callbackOnWorker: false`) | Yes |
| Drop runs termination inline (pre-fix) | `dropBugTerminatesInline` | `Dropped` -> `CallbackRunning` (`callbackOnWorker: true`) | No |
| Callback waits for a reply from another task on the same runtime | `awaitReply` | `CallbackRunning` -> `AwaitingReply` | Yes |
| Reply task sends the reply | `replyToCallback` | `AwaitingReply` -> `CallbackReplied` (only when the worker is free) | Yes |
| Callback finishes | `finishCallback` | `CallbackReplied` -> `Finished` | Yes |

The `InlineDrop` mode and `initInlineDrop` were removed; pre-fix behavior is now expressed by the bug action instead of a mode.

## Invariant

`cancellationKeepsWorkerFree`: while a callback is waiting for a reply (`AwaitingReply`), the callback is not on the worker. Because the reply task runs on the worker, keeping this invariant allows `replyToCallback` and `finishCallback` to progress and complete shutdown. The name matches the `bug-1142` entry in `ledger/mbt-targets.json`.

## Runs

- `abortIdleDriveTest`: executes `cancelIdleDrive`, `handOffTermination`, `awaitReply`, `replyToCallback`, and `finishCallback`, ending in `Finished`.
- `inlineDropBlocksReplyTest`: executes `cancelIdleDrive`, `dropBugTerminatesInline`, and `awaitReply`, asserting `expect(not(cancellationKeepsWorkerFree) and not(invariant))`.

Added this spec to `quint-verify.json` (previously not covered by `quint verify`). Because `abortIdleDriveTest` has 7 states, `max_steps` is set to 8. On a copy with `dropBugTerminatesInline` added to `step`, `quint verify` reports an `invariant` violation at state 4 (local).

## Replay and negative controls

Replay is `replay_idle_abort` in `crates/actor/bundle/tests/port_contract/tick_shutdown_replay.rs`.

- `cancelIdleDrive` only calls `driver.abort()`. On a current-thread runtime, the Future is not dropped until the test task yields.
- `handOffTermination` and `dropBugTerminatesInline` receive the thread on which the callback starts and compare whether it is the worker against `callbackOnWorker`, returning a mismatch if they differ.
- `awaitReply` verifies that the callback has not yet completed (it is waiting for the reply).
- `replyToCallback` replies from another task on the same runtime, and `finishCallback` verifies that the callback ends with `Ok`.

The negative control replays `inlineDropBlocksReplyTest` (which contains the bug action) from the same fixture and verifies that the implementation rejects it at `dropBugTerminatesInline` by observing `callbackOnWorker: false`. Although #1265 uses mutant fixtures (`Mutant`) for negative controls, this spec keeps its existing negative controls (`returnsBeforeJoinTest`, `losesWakeTest`, `inlineDropBlocksReplyTest`) as runs in the same fixture because the ledger's `bug-1142` entry points to that run and fixture key; moving to a mutant fixture would change the key and break the recorded CI evidence.

Pre-fix check: changing `DrivenSystem`'s `drop` from `detached_drop(system)` back to dropping the system inline caused positive replay to fail at `handOffTermination` (observing the callback on the worker) and negative control to fail at `awaitReply` because the callback could not finish waiting for its reply on the worker (verified locally).
