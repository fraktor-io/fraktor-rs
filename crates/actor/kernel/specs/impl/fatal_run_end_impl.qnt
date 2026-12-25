// SPDX-License-Identifier: Apache-2.0
// spec-kind: impl
//
// Copyright (c) 2026 fraktor-rs contributors
//
// Model of the order in which a mailbox run ends when a fatal error leaves it,
// on the three paths that run an actor (#2639), with a call of another thread
// between any two steps (#2612). Pekko v2.0.0:
// - actor/src/main/scala/org/apache/pekko/dispatch/Mailbox.scala:262-272
//   (the `finally` of `run` gives the mailbox back first, and schedules it again)
// - actor/src/main/scala/org/apache/pekko/dispatch/Mailbox.scala:305-319
//   (`/user` takes a `Failed` that waits before the `Terminate`)
// - actor/src/main/scala/org/apache/pekko/actor/ActorSystem.scala:875-898,1120-1135,1335-1363
//   (the handler of the thread ends the system after that. Every actor runs
//   `postStop`, and the termination callbacks run once, whoever else calls)
// - testkit/src/main/scala/org/apache/pekko/testkit/CallingThreadDispatcher.scala:279-338
//   (`runQueue` passes the error on to the sender, and ends no system: #2658)
//
// The mailboxes and the request of the end are no part of what a user sees. What
// the user sees is the contract `fatal_run_end_boundary.qnt`: the hooks run once.
module fatal_run_end_impl {
  import fatal_run_end_rules as contract from "../boundary/fatal_run_end_boundary"

  // A caller that drives the system, a ticket of a pool, or a sender in a run of
  // the system whose send runs an actor of the calling-thread dispatcher.
  type Path = CallerDrive | PoolTicket | SenderThread

  type RunEnd = {
    path: Path,
    // The mailboxes that the thread runs: the one of `/user`, or the one of the
    // sender and, inside its run, the one of the actor it sends to.
    mailboxesHeld: int,
    // Whether somebody has asked for the end of the system.
    endRequested: bool,
    // Whether the thread is out of its run, and has asked for the end itself.
    runOver: bool,
    // Whether the call that ran the actor has got the error.
    returned: bool,
    secondChildDecided: bool,
    otherCalled: bool,
    postStops: int,
    callbacksRan: int,
    systemClosed: bool,
  }

  var runEnd: RunEnd
  // What a user has seen of the end.
  var seen: contract::Contract

  pure def started(path: Path, mailboxes: int): RunEnd = {
    path: path,
    mailboxesHeld: mailboxes,
    endRequested: false,
    runOver: false,
    returned: false,
    secondChildDecided: false,
    otherCalled: false,
    postStops: 0,
    callbacksRan: 0,
    systemClosed: false,
  }

  // The system ends. `/user` takes the failure that waits before its `Terminate`.
  pure def ended(r: RunEnd): RunEnd =
    if (r.systemClosed) r
    else {
      ...r,
      endRequested: true,
      secondChildDecided: r.path != SenderThread,
      postStops: r.postStops + 1,
      callbacksRan: r.callbacksRan + 1,
      systemClosed: true,
    }

  // What a user sees when the system ends in `runEnd`: an end that comes second shows nothing.
  val seenAfterEnd = if (runEnd.systemClosed) seen else contract::ends(seen)

  // The strategy of `/user` raises the fatal error, while a second child has failed.
  action startOnCallerDrive: bool = all {
    runEnd' = started(CallerDrive, 1),
    seen' = contract::fresh,
  }
  action startOnPoolTicket: bool = all {
    runEnd' = started(PoolTicket, 1),
    seen' = contract::fresh,
  }
  // The actor that the sender runs raises it.
  action startOnSenderThread: bool = all {
    runEnd' = started(SenderThread, 2),
    seen' = contract::fresh,
  }

  action init = any {
    startOnCallerDrive,
    startOnPoolTicket,
    startOnSenderThread,
  }

  // The inner run ends first.
  action releaseMailbox: bool = all {
    runEnd.mailboxesHeld > 0,
    runEnd' = { ...runEnd, mailboxesHeld: runEnd.mailboxesHeld - 1 },
    seen' = seen,
  }

  // The thread is out of every run, and its error asks for the end.
  action requestEnd: bool = all {
    runEnd.mailboxesHeld == 0,
    not(runEnd.endRequested),
    runEnd' = { ...runEnd, endRequested: true, runOver: true },
    seen' = seen,
  }

  // The call that ran the actor gets the error, and the system runs what is left.
  action returnError: bool = all {
    runEnd.endRequested,
    not(runEnd.returned),
    runEnd' = { ...ended(runEnd), returned: true },
    seen' = seenAfterEnd,
  }

  // Another thread runs the next turn of `/user`.
  action otherDecidesSecondChild: bool = all {
    runEnd.path != SenderThread,
    runEnd.mailboxesHeld == 0,
    not(runEnd.endRequested),
    not(runEnd.secondChildDecided),
    runEnd' = { ...runEnd, secondChildDecided: true },
    seen' = seen,
  }

  // Another thread makes a call into the system, which changes nothing.
  action otherCallsSystem: bool = all {
    not(runEnd.returned),
    not(runEnd.otherCalled),
    runEnd' = { ...runEnd, otherCalled: true },
    seen' = seen,
  }

  // Another thread asks for the end before the error does.
  action otherRequestsEnd: bool = all {
    runEnd.mailboxesHeld == 0,
    not(runEnd.endRequested),
    runEnd' = { ...runEnd, endRequested: true },
    seen' = seen,
  }

  // Another thread ends the system before the caller gets the error.
  // `terminate()` waits for no caller. It waits for a run that is not over.
  action otherEndsSystem: bool = all {
    runEnd.runOver,
    not(runEnd.systemClosed),
    runEnd' = ended(runEnd),
    seen' = seenAfterEnd,
  }

  action stayClosed: bool = all {
    runEnd.returned,
    runEnd' = runEnd,
    seen' = seen,
  }

  action step = any {
    releaseMailbox,
    requestEnd,
    returnError,
    otherDecidesSecondChild,
    otherCallsSystem,
    otherRequestsEnd,
    otherEndsSystem,
    stayClosed,
  }

  // The broken versions of the negative controls.

  // The order of #2639 the other way round.
  action mutantRequestsBeforeRelease: bool = all {
    runEnd.mailboxesHeld > 0,
    not(runEnd.endRequested),
    runEnd' = { ...runEnd, endRequested: true },
    seen' = seen,
  }

  // The run of the actor that the sender runs ends the system by itself (#2658).
  action mutantInnerRunEndsSystem: bool = all {
    runEnd.mailboxesHeld == 2,
    runEnd' = { ...runEnd, mailboxesHeld: 1, endRequested: true },
    seen' = seen,
  }

  // The end passes over the failure that waits (#2611).
  action mutantEndSkipsFailure: bool = all {
    runEnd.path != SenderThread,
    runEnd.endRequested,
    not(runEnd.returned),
    not(runEnd.systemClosed),
    not(runEnd.secondChildDecided),
    runEnd' = { ...ended(runEnd), returned: true, secondChildDecided: false },
    seen' = seenAfterEnd,
  }

  // A call of another thread closes the system without the hooks (#2612). It does
  // not tell the contract: `quint run` would stop at the broken contract, before
  // the replay can refuse the step. `everyEndRunsHooksOnce` names it here.
  action mutantOtherCallCloses: bool = all {
    runEnd.runOver,
    not(runEnd.returned),
    not(runEnd.systemClosed),
    runEnd' = { ...runEnd, otherCalled: true, systemClosed: true },
    seen' = seen,
  }

  // The error is lost, and the system stays open.
  action mutantErrorEndsNothing: bool = all {
    runEnd.endRequested,
    not(runEnd.returned),
    not(runEnd.systemClosed),
    runEnd' = { ...runEnd, returned: true },
    seen' = seen,
  }

  // The steps of the negative controls.
  action stepMutantRequestsBeforeRelease = any { step, mutantRequestsBeforeRelease }
  action stepMutantInnerRunEndsSystem = any { step, mutantInnerRunEndsSystem }
  action stepMutantEndSkipsFailure = any { step, mutantEndSkipsFailure }
  action stepMutantOtherCallCloses = any { step, mutantOtherCallCloses }
  action stepMutantErrorEndsNothing = any { step, mutantErrorEndsNothing }

  invariant contractKept = contract::contractHolds(seen)
  val mailboxesBackBeforeTheRequest = runEnd.endRequested implies runEnd.mailboxesHeld == 0
  val everyEndRunsHooksOnce = runEnd.systemClosed iff (runEnd.postStops == 1 and runEnd.callbacksRan == 1)
  val errorEndsTheSystem = runEnd.returned implies runEnd.systemClosed

  // `Failed` comes before `Terminate` in the system messages of `/user`.
  val waitingFailureIsDecided = runEnd.systemClosed and runEnd.path != SenderThread implies runEnd.secondChildDecided

  val invariant = all {
    contractKept,
    mailboxesBackBeforeTheRequest,
    everyEndRunsHooksOnce,
    errorEndsTheSystem,
    waitingFailureIsDecided,
  }

  run otherThreadActsBetweenStepsTest =
    startOnCallerDrive
      .then(releaseMailbox).then(otherDecidesSecondChild).expect(runEnd.secondChildDecided and invariant)
      .then(requestEnd).then(otherCallsSystem).expect(not(runEnd.systemClosed) and invariant)
      .then(returnError).expect(runEnd.systemClosed and invariant)

  run otherThreadEndsBeforeTheReturnTest =
    startOnSenderThread
      .then(releaseMailbox).expect(runEnd.mailboxesHeld == 1 and not(runEnd.endRequested) and invariant)
      .then(releaseMailbox).then(requestEnd)
      .then(otherEndsSystem).expect(runEnd.systemClosed and not(runEnd.returned) and invariant)
      .then(returnError).expect(runEnd.postStops == 1 and runEnd.callbacksRan == 1 and invariant)

  run failureWaitsForTheEndTest =
    startOnPoolTicket
      .then(releaseMailbox).then(otherRequestsEnd)
      .expect(runEnd.endRequested and not(runEnd.secondChildDecided) and invariant)
      .then(returnError).expect(runEnd.secondChildDecided and runEnd.systemClosed and invariant)

  run mutantRequestsBeforeReleaseTest =
    startOnCallerDrive.then(mutantRequestsBeforeRelease).expect(not(mailboxesBackBeforeTheRequest))
  run mutantRequestsBeforeReleaseOnPoolTest =
    startOnPoolTicket.then(mutantRequestsBeforeRelease).expect(not(mailboxesBackBeforeTheRequest))
  run mutantInnerRunEndsSystemTest =
    startOnSenderThread.then(mutantInnerRunEndsSystem).expect(not(mailboxesBackBeforeTheRequest))
  run mutantEndSkipsFailureTest =
    startOnCallerDrive
      .then(releaseMailbox).then(requestEnd)
      .then(mutantEndSkipsFailure).expect(not(waitingFailureIsDecided))
  run mutantOtherCallClosesTest =
    startOnCallerDrive
      .then(releaseMailbox).then(requestEnd)
      .then(mutantOtherCallCloses).expect(not(everyEndRunsHooksOnce))
  run mutantErrorEndsNothingTest =
    startOnCallerDrive
      .then(releaseMailbox).then(requestEnd)
      .then(mutantErrorEndsNothing).expect(not(errorEndsTheSystem))
}
