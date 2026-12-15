# Design: #1150 Recreate delivered to an unsuspended child

English | [日本語](./issue-1150-unsuspended-recreate.ja.md)

This document describes the fix for [Issue #1150](https://github.com/fraktor-io/fraktor-rs/issues/1150). The upstream reference is Pekko v2.0.0.

## Upstream flow and fraktor mapping

| Upstream | fraktor (after fix) |
|:---|:---|
| `dungeon/FaultHandling.scala:93-96` (`faultCreate` when no instance exists) | `!cell.is_created()` branch in `fault_recreate` (unchanged) |
| `:115-117` (`faultResume` when not `isNormal`) | `is_waiting` branch (unchanged) |
| `:102-111` (`preRestart`, publishing `PreRestartException` on failure) | `pre_restart` and publishing its failure (unchanged) |
| `:110`, `ActorCell.scala:737-740` (`clearActorFields` clears `currentMessage` and `behaviorStack`, keeping `actor`) | `set_failed_message(None)` and `restore_stack(old_stack)` (unchanged) |
| `:113` (`assert(mailbox.isSuspended, ...)`) | Place the suspension check here. Remove the `debug_assert!` at the top of the function |
| `ActorCell.scala:542-543` (`systemInvoke` routes a `NonFatal` `AssertionError` to `handleInvokeFailure(Nil, e)`) | Pass a `Failure` with `FailureKind::NonException` to `handle_invoke_failure`. Do not proceed to `finish_recreate` |
| `dungeon/FaultHandling.scala:215-234` (suspends self, perpetrator is self because `currentMessage` is null, suspends all children, sends `Failed` to parent) | `handle_invoke_failure`. Because the failed message was just cleared, perpetrator is self |
| `actor/FaultHandling.scala:218-223, 308, 371` (`AssertionError` is not an `Exception`, so `defaultDecider` has no matching branch and escalates) | Add `FailureKind::NonException` and make the default decision `Escalate`. `stopping_strategy` (`case _: Exception => Stop`) and `all_for_one` (`List(classOf[Exception])`) also return `Escalate` |

When the parent chooses `Restart`, the next `Recreate` arrives. Because `c1` still holds its instance (`clearActorFields` does not clear `actor`), it does not turn into `faultCreate`. The old instance's `preRestart` runs again, and because `c1` is now suspended, the check passes and execution proceeds to `finish_recreate`. The statement in the issue body that the next `Recreate` turns into `faultCreate` was incorrect and was corrected in a comment on #1150.

## Identical behavior in debug and release builds

Implement the check as a plain `if !mailbox.is_suspended()` without `cfg`. In both builds, it proceeds to the parent's supervision decision as a failure of `c1` itself. In a system without a catcher (`without_failure_catcher` in test-support), it calls `panic!` just like the `postRestart` failure path, because any failure propagates to the caller when no catcher exists.

Format the failure message like upstream's `assert`: `assertion failed: mailbox must be suspended during restart, status=<status word>`. The status word is fraktor's mailbox status value, whose bit layout differs from upstream as documented in `mailbox_status.rs`.

## Out of scope

Do not port `assert(mailbox.isSuspended)` in `faultCreate` (`dungeon/FaultHandling.scala:158`). The previous `debug_assert!` sat at the start of `fault_recreate` and also covered the no-instance branch. In the specification (`actor_termination.qnt`), the invariant `recreateWhileSuspended` forbids `faultCreate` from running on an unsuspended actor, and Quint's random exploration cannot violate it. If a reachable path is found later, handle it in a separate issue.

## Specification and replay

Update `aStaleFailedEnvelopeSkipsSuspendAndRecreatesUnsuspendedTest` in `actor_termination.qnt` so that `c1` fails and restarts under `p`'s decision, matching upstream. Split the invariant into two parts.

- `recreateWhileSuspended`: The second half of restart and `faultCreate` always run on a suspended actor with no exceptions.
- `recreateReachesASuspendedActor`: `Recreate` reaches an unsuspended actor only when a stale `Failed` envelope skips `Suspend` (#482).

Add the broken mode `RecreateUnsuspended` for the pre-fix release behavior. Add the Rust replay and negative control by extending the replay run from #881 past state 14.

In #1278, the `RecreateUnsuspended` mode was replaced with a bug action excluded from `step` (`assertBugGoesOnRestarting`), and the assertion failure was separated into an `unwind` action (`docs/design/issue-1278-actor-termination-assert-unwind.md`).
