// SPDX-License-Identifier: Apache-2.0
// spec-kind: impl
//
// #2193 (PR 1 of #2191): dual-path failure convergence for ActorError and
// std catch_unwind panics across std (hasCatcher) and no_std (noCatcher).
//
// Original Pekko v2.0.0 references:
// - ActorCell.scala:569-585 (aroundReceive catches any Throwable and routes
//   to handleInvokeFailure after finally).
// - ActorCell.scala:594-605 (preStart failure wraps in ActorInitializationException).
// - dungeon/FaultHandling.scala:215-233 (handleInvokeFailure forwards Failed(self, t, uid)).
// - dungeon/FaultHandling.scala:278-302 (finishRecreate wraps failure in PostRestartException).
//
// - typed/internal/adapter/ActorAdapter.scala:158-159 (the adapter throws the
//   exception below an UnstashException again).
// - typed/internal/Supervision.scala:148-151 (a supervisor of another class does
//   not catch an exception, which goes on as it was thrown).
//
// Rust port model:
// - A hook invocation can succeed (`Ok(())`), fail with a typed `ActorError`
//   (`Err(ActorError)`), or panic (caught when `hasCatcher`).
// - Both `Err(ActorError)` and a caught panic converge to the same supervision
//   funnel (`HookOutcome::Failed`), overridden by `DeathPact` when a `Terminated`
//   message was left unhandled during the failed delivery.
// - Under `noCatcher` (`no_std`), `Err(ActorError)` MUST still enter supervision
//   and preserve its concrete `TypeId` (`ErrorCause::Shared`).
//
// - A typed actor catches every panic, and returns one that it did not handle as
//   an `Err` that holds the payload. With a catcher it goes on as the panic it
//   was, so the catcher describes a payload of a listed type. Without a catcher
//   it stays an error, whose text nobody knows.
//
// Negative controls (broken modes):
// - "noCatcherDropsActorError" : drops `Err(ActorError)` when `hasCatcher == false`.
// - "actorErrorLosesTypeId"    : erases concrete error type when bridging to `FailureCause`.
// - "returnedPanicStaysAnError" : takes a returned panic for an error also with a catcher.
module actor_error_supervision {
  var mode: str
  var hasCatcher: bool
  var lastAction: str
  var lastRaisedTag: str
  var lastDeathPact: bool
  var lastResolution: str
  var lastCauseType: str
  var lastMessagePresent: bool
  var errorFailureCount: int
  var panicFailureCount: int
  var supervisionEntries: int

  pure def resolveOutcome(caughtPanic: bool, returnedError: bool, hasDeathPact: bool): str =
    if (caughtPanic) {
      if (hasDeathPact) "deathPact" else "panic"
    } else if (returnedError) {
      if (hasDeathPact) "deathPact" else "actorError"
    } else {
      "completed"
    }

  action initWith(m: str): bool = all {
    mode' = m,
    hasCatcher' = true,
    lastAction' = "idle",
    lastRaisedTag' = "none",
    lastDeathPact' = false,
    lastResolution' = "completed",
    lastCauseType' = "none",
    lastMessagePresent' = false,
    errorFailureCount' = 0,
    panicFailureCount' = 0,
    supervisionEntries' = 0,
  }

  action init = initWith("fixed")

  action initNoCatcherDropsActorError = initWith("noCatcherDropsActorError")

  action initActorErrorLosesTypeId = initWith("actorErrorLosesTypeId")

  action initReturnedPanicStaysAnError = initWith("returnedPanicStaysAnError")

  action toggleCatcher = all {
    mode' = mode,
    hasCatcher' = not(hasCatcher),
    lastAction' = "idle",
    lastRaisedTag' = "none",
    lastDeathPact' = false,
    lastResolution' = "completed",
    lastCauseType' = "none",
    lastMessagePresent' = false,
    errorFailureCount' = errorFailureCount,
    panicFailureCount' = panicFailureCount,
    supervisionEntries' = supervisionEntries,
  }

  action succeed(spuriousDeathPact: bool): bool =
    val res = resolveOutcome(false, false, spuriousDeathPact)
    all {
      mode' = mode,
      hasCatcher' = hasCatcher,
      lastAction' = "succeed",
      lastRaisedTag' = "none",
      lastDeathPact' = spuriousDeathPact,
      lastResolution' = res,
      lastCauseType' = "none",
      lastMessagePresent' = false,
      errorFailureCount' = errorFailureCount,
      panicFailureCount' = panicFailureCount,
      supervisionEntries' = supervisionEntries,
    }

  action failByError(tag: str, hasDeathPact: bool): bool =
    val dropped = mode == "noCatcherDropsActorError" and not(hasCatcher)
    val res = if (dropped) "completed" else resolveOutcome(false, true, hasDeathPact)
    val causeType =
      if (dropped or mode == "actorErrorLosesTypeId") "none"
      else tag
    all {
      tag == "domainA" or tag == "domainB",
      mode' = mode,
      hasCatcher' = hasCatcher,
      lastAction' = "failByError",
      lastRaisedTag' = tag,
      lastDeathPact' = hasDeathPact,
      lastResolution' = res,
      lastCauseType' = causeType,
      lastMessagePresent' = not(dropped),
      errorFailureCount' = errorFailureCount + 1,
      panicFailureCount' = panicFailureCount,
      supervisionEntries' = if (res != "completed") supervisionEntries + 1 else supervisionEntries,
    }

  action failByPanic(hasDeathPact: bool): bool =
    val res = resolveOutcome(true, false, hasDeathPact)
    all {
      hasCatcher,
      mode' = mode,
      hasCatcher' = hasCatcher,
      lastAction' = "failByPanic",
      lastRaisedTag' = "panic",
      lastDeathPact' = hasDeathPact,
      lastResolution' = res,
      lastCauseType' = "panic",
      lastMessagePresent' = true,
      errorFailureCount' = errorFailureCount,
      panicFailureCount' = panicFailureCount + 1,
      supervisionEntries' = supervisionEntries + 1,
    }

  action failByPanicOverError(tag: str, hasDeathPact: bool): bool =
    val res = resolveOutcome(true, true, hasDeathPact)
    all {
      hasCatcher,
      tag == "domainA" or tag == "domainB",
      mode' = mode,
      hasCatcher' = hasCatcher,
      lastAction' = "failByPanicOverError",
      lastRaisedTag' = "panic",
      lastDeathPact' = hasDeathPact,
      lastResolution' = res,
      lastCauseType' = "panic",
      lastMessagePresent' = true,
      errorFailureCount' = errorFailureCount,
      panicFailureCount' = panicFailureCount + 1,
      supervisionEntries' = supervisionEntries + 1,
    }

  // The hook returns a panic that it caught. The system lists the type of the
  // payload "listedPanic" with its text.
  action failByReturnedPanic(tag: str, hasDeathPact: bool): bool =
    val goesOn = hasCatcher and mode != "returnedPanicStaysAnError"
    val res = resolveOutcome(goesOn, not(goesOn), hasDeathPact)
    all {
      tag == "listedPanic" or tag == "unlistedPanic",
      mode' = mode,
      hasCatcher' = hasCatcher,
      lastAction' = "failByReturnedPanic",
      lastRaisedTag' = tag,
      lastDeathPact' = hasDeathPact,
      lastResolution' = res,
      lastCauseType' = tag,
      lastMessagePresent' = (goesOn and tag == "listedPanic"),
      errorFailureCount' = errorFailureCount,
      panicFailureCount' = panicFailureCount + 1,
      supervisionEntries' = supervisionEntries + 1,
    }

  action succeedStep = {
    nondet dp = Set(false, true).oneOf()
    succeed(dp)
  }

  action failByErrorStep = {
    nondet tag = Set("domainA", "domainB").oneOf()
    nondet dp = Set(false, true).oneOf()
    failByError(tag, dp)
  }

  action failByPanicStep = {
    nondet dp = Set(false, true).oneOf()
    failByPanic(dp)
  }

  action failByPanicOverErrorStep = {
    nondet tag = Set("domainA", "domainB").oneOf()
    nondet dp = Set(false, true).oneOf()
    failByPanicOverError(tag, dp)
  }

  action failByReturnedPanicStep = {
    nondet tag = Set("listedPanic", "unlistedPanic").oneOf()
    nondet dp = Set(false, true).oneOf()
    failByReturnedPanic(tag, dp)
  }

  action step = any {
    toggleCatcher,
    succeedStep,
    failByErrorStep,
    failByPanicStep,
    failByPanicOverErrorStep,
    failByReturnedPanicStep,
  }

  // Every failure (Err(ActorError) or caught panic) converges into supervision,
  // regardless of whether a panic catcher is installed (`std` vs `no_std`).
  val errorAndPanicConvergeIdentically: bool = all {
    errorFailureCount + panicFailureCount == supervisionEntries,
    (lastAction == "succeed") implies (lastResolution == "completed"),
    (lastAction == "failByError") implies all {
      lastResolution != "completed",
      lastMessagePresent,
      lastCauseType == lastRaisedTag,
      if (lastDeathPact) lastResolution == "deathPact"
      else lastResolution == "actorError",
    },
    (lastAction == "failByPanic" or lastAction == "failByPanicOverError") implies all {
      lastResolution != "completed",
      lastMessagePresent,
      lastCauseType == "panic",
      if (lastDeathPact) lastResolution == "deathPact"
      else lastResolution == "panic",
    },
    (lastAction == "failByReturnedPanic") implies all {
      lastCauseType == lastRaisedTag,
      lastMessagePresent == (hasCatcher and lastRaisedTag == "listedPanic"),
      if (lastDeathPact) lastResolution == "deathPact"
      else lastResolution == (if (hasCatcher) "panic" else "actorError"),
    },
  }

  val invariant: bool = errorAndPanicConvergeIdentically

  run fixedConvergesTest =
    init
      .then(succeed(false))
      .then(succeed(true))
      .then(failByError("domainA", false))
      .then(failByPanic(false))
      .then(failByPanicOverError("domainB", false))
      .then(toggleCatcher)
      .then(failByError("domainB", false))
      .then(failByError("domainA", true))
      .expect(invariant and supervisionEntries == 5 and errorFailureCount == 3 and panicFailureCount == 2)

  run aReturnedPanicGoesOnAsAPanicTest =
    init
      .then(failByReturnedPanic("listedPanic", false))
      .expect(invariant and lastResolution == "panic" and lastMessagePresent)
      .then(failByReturnedPanic("unlistedPanic", false))
      .expect(invariant and lastResolution == "panic" and not(lastMessagePresent))

  run aReturnedPanicWithoutACatcherIsAnErrorTest =
    init
      .then(toggleCatcher)
      .then(failByReturnedPanic("listedPanic", false))
      .expect(invariant and lastResolution == "actorError" and not(lastMessagePresent))

  run returnedPanicStaysAnErrorViolatesTest =
    initReturnedPanicStaysAnError
      .then(failByReturnedPanic("listedPanic", false))
      .expect(not(invariant))

  run noCatcherDropsActorErrorViolatesTest =
    initNoCatcherDropsActorError
      .then(toggleCatcher)
      .then(failByError("domainA", false))
      .expect(not(invariant))

  run actorErrorLosesTypeIdViolatesTest =
    initActorErrorLosesTypeId
      .then(failByError("domainA", false))
      .expect(not(invariant))
}
