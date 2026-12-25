# Add assertion failure and unwind during system message processing to actor_termination.qnt (#1278)

English | [日本語](./issue-1278-actor-termination-assert-unwind.ja.md)

This continues #1265 by applying its action style (splitting lock sections, external calls, re-entry, and panics into standalone actions, and placing pre-fix behavior in bug actions excluded from `step`) to `crates/actor/kernel/specs/impl/actor_termination_impl.qnt`.

## Target bug

The issue and the #1265 table cite #1142, but #1142 is the driving-Future cancellation bug (as noted in the #1279 design doc). The bug on this path is #1150 (`Recreate` delivered to an unsuspended child, fixed in PR #1173). This document and spec target #1150, and the #1265 table was updated accordingly.

In #1150, child `c1` skipped `Suspend` due to a stale `Failed` envelope and then received `Recreate` when parent `p` restarted. In debug builds, `debug_assert!` in `fault_recreate` panicked and `FatalOnUnwind` aborted the process. In release builds, the check was absent and `c1` kept restarting while unsuspended. In both cases, `c1`'s failure never reached its parent.

## Upstream correspondence

In Pekko v2.0.0, `faultRecreate` places `assert(mailbox.isSuspended, ...)` after `preRestart` and `clearActorFields` (`dungeon/FaultHandling.scala:113`). The `AssertionError` is thrown inside `systemInvoke`, is `NonFatal`, and routes to `handleInvokeFailure(Nil, e)` (`ActorCell.scala:542-543`). `handleInvokeFailure` suspends the actor and its children and sends `Failed` to the parent (`dungeon/FaultHandling.scala:215-234`).

Previously, the spec wired this assertion failure directly into `failActorWith` inside `restartActor`, merging the throw and catch into one `runSysWith` step, and modeled the pre-fix release behavior with a `RecreateUnsuspended` mode.

## Added actions

| Step | Action | State | In `step` |
|---|---|---|---|
| Assertion throws after `preRestart` and `clearActorFields` | `runSysWith` (unsuspended branch of `restartActor`) | Records the actor name in `w.unwinding` and adds the incarnation to `w.g.thrown` | Yes |
| `systemInvoke` catch runs `handleInvokeFailure` | `unwind(n, rd)` | Runs `failActorWith(..., NonExceptionFailure, ...)` and clears `w.unwinding` | Yes (sole enabled action while `w.unwinding` is non-empty) |
| Missing check continues the second half of restart (pre-fix release) | `assertBugGoesOnRestarting(n)` | Waits for child stop or runs `finishRecreate` | No |
| Panic terminates the process (pre-fix debug) | `unwindBugEndsTheProcess(n)` | Clears `w.unwinding` without notifying anyone | No |

Names follow the #1265 design (`unwind`) and the #1279 bug-action naming convention (`<verb>Bug<whatHappens>`). The `RecreateUnsuspended` mode was removed; pre-fix behavior is now expressed by bug actions instead of modes.

The unwinding state lives in `World.unwinding` rather than `Phase` or `Wait` so existing fixture files (which serialize `Phase`) do not change. While unwinding, `runSysWith` and `receive` are disabled and `settled` is `false`.

`rd` is the guardian decision when the unwinding actor is top-level. Replay queues the guardian decision in the script at the `unwind` step for top-level actors.

## Invariant

`sysFailureReachesTheSupervisor`: any incarnation whose system message processing threw holds a failure (`failed` non-empty or `FailedFatally`) once unwinding finishes and until a parent decision (`Recreate`, `Resume` with cause, `Terminate`, or `SupervisorStop`) arrives. It applies to open, non-unwinding incarnations in `w.g.thrown`, excluding two cases.

- Incarnations removed from `w.g.thrown` by `handleSys` when handling `Recreate`, `Resume` with cause, `Terminate`, or `SupervisorStop`. External `stop` (`Terminate`) also removes it, so an actor waiting for children to stop is not checked (`handleTerminate` records itself in `failed`).
- Closed incarnations, where `finishTerminate` clears `failed`. This invariant checks only that the actor holds failure state (`failed` and `fatal`), not that `Failed` was sent to the parent; a mutant that keeps `failed` while dropping `tellFailure` is not caught by this invariant alone.

Sending `Failed` is checked in two other places.

- Spec: `failActorWith` called by `unwind` records the perpetrator and calls `tellFailure`. `aStaleFailedEnvelopeSkipsSuspendAndRecreatesUnsuspendedTest` asserts via `expect` that after `unwind`, `p`'s system message queue is `[Failed({ ref: c1, kind: NonExceptionFailure })]`.
- Rust replay: compares post-decision state (restart counts of `p` and `c1`).

## Runs

- `aStaleFailedEnvelopeSkipsSuspendAndRecreatesUnsuspendedTest`, `aNonExceptionFailureEscalatesByDefaultTest`, and `resumeSiblingsWakesASiblingThatWaitsForItsDecisionTest`: added `unwind` after the throwing `sysStep`. The first run checks both immediately after the throw (`w.unwinding == "c1"`, no `Failed` on `p` yet) and after unwinding.
- `assertBugGoesOnRestartingTest` (replacing `recreateUnsuspendedRestartsTheSkippedChildTest`) and `unwindBugEndsTheProcessTest`: take the bug action after throwing and assert `expect(not(sysFailureReachesTheSupervisor) and not(invariant))`.

All 102 `quint test` runs pass. `quint run --invariant=invariant` reports zero violations across 10,000 traces at 20 steps and 20,000 traces at 40 steps (8 of the 20,000 traces entered unwinding locally). Copies that substitute either bug action for `unwind` in `step` both find violations in 50,000 traces at 40 steps, breaking `sysFailureReachesTheSupervisor` (local).

This spec was not added to `quint-verify.json` (it was not there previously; CI runs `quint test` and `quint run` in `scripts/quint-check-specs.sh`). Local `quint verify` (quint 0.35.0) failed in Apalache in two ways.

- As-is: loading runs failed with `Input was not a valid representation of the QuintIR`.
- Copy without runs (`--max-steps=3`): failed with `Expected a constant integer expression. Found: Cardinality(...)` due to non-constant set sizes such as child sets.

Running `quint verify` would require rewriting the spec for Apalache, and reaching the violation takes 19 steps. Both are outside the scope of this issue, so we rely on:

- Runs asserting `expect(not(invariant))`.
- `quint run` on copies with each bug action placed in `step`.
- Rust negative controls.

## Replay and negative controls

Replay lives in `crates/actor/kernel/src/kernel/executor/stage4a/actor_termination_mbt_test.rs`. In Rust, the assertion failure and its unwind run within a single `fault_recreate` call (one mailbox run). Replay treats `unwind` and the two bug actions as internal system work without driving anything, comparing only at settled points (before the next input and at the end).

Negative controls replay the two bug-action runs as mutant fixtures (`actor_termination_assert_bug_goes_on_restarting_traces.json` and `actor_termination_unwind_bug_ends_the_process_traces.json`, with no spec edits). Both diverge from the implementation at the bug-action step (state 19) on `c1` (the mutant is neither stopped nor failed) and on the subsequent escalation to `p`, the guardian, and notifications.

Pre-fix check: removing the suspension check (`if !mailbox.is_suspended()`) in `fault_recreate` (release shape) caused positive replay to fail at the end of `aStaleFailedEnvelopeSkipsSuspendAndRecreatesUnsuspendedTest` and negative control to fail by matching `assertBugGoesOnRestartingTest` (local). The debug shape (`debug_assert!`) aborts the test process, matching the #1150 reproducer.

## Out of scope

Panics in `preRestart` are already modeled as `preOk` (#336); Pekko logs `PreRestartException` and continues restarting (`dungeon/FaultHandling.scala:104-114`), so it is not an actor failure under this invariant. Panics in `postStop` are caught and published by `finishTerminate` before continuing (`dungeon/FaultHandling.scala:247-276`), and likewise do not reach supervision. The `faultCreate` assertion (`:158`) is omitted per the #1150 design.
