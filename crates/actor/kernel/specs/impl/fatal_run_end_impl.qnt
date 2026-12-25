// SPDX-License-Identifier: Apache-2.0
// spec-kind: impl
//
// Copyright (c) 2026 fraktor-rs contributors
//
// Model of the order in which a run ends when a fatal error leaves it, on
// the three paths that run an actor (#2639), with a call of another thread
// between any two steps (#2612). Pekko v2.0.0:
// - actor/src/main/scala/org/apache/pekko/dispatch/Mailbox.scala:262-272
//   (the `finally` of `run` gives the mailbox of `/user` back first)
// - actor/src/main/scala/org/apache/pekko/dispatch/Mailbox.scala:305-319
//   (`/user` takes a `Failed` that waits before the `Terminate`)
// - actor/src/main/scala/org/apache/pekko/actor/ActorSystem.scala:875-898,1120-1135,1335-1363
//   (the handler ends the system after that. Every actor runs `postStop`, and
//   the termination callbacks run once, whoever else calls)
//
// The turn, the mark and the frames are no part of what a user sees. What the
// user sees is the contract `fatal_run_end_boundary.qnt`: the hooks run once.
module fatal_run_end_impl {
  import fatal_run_end_rules as contract from "../boundary/fatal_run_end_boundary"

  // A caller that drives the system, a ticket of a pool, or a sender in a run of
  // the system whose send runs an actor of the calling-thread dispatcher.
  type Path = CallerDrive | PoolTicket | SenderThread

  var path: Path
  // Whether the run has the turn of `/user`.
  var turnHeld: bool
  // Whether the system knows of the error. The end takes the mark back.
  var fatalMarked: bool
  // The run frames of the thread. The sender is in one, and its send in another.
  var frames: int
  var handled: bool
  var secondChildDecided: bool
  var otherCalled: bool
  var endRequested: bool
  var postStops: int
  var callbacksRan: int
  var systemClosed: bool
  // What a user has seen of the end.
  var seen: contract::Contract

  // The strategy of `/user` raises the fatal error, while a second child has failed.
  action startOnCallerDrive: bool = all {
    path' = CallerDrive,
    turnHeld' = true,
    fatalMarked' = false,
    frames' = 1,
    handled' = false,
    secondChildDecided' = false,
    otherCalled' = false,
    endRequested' = false,
    postStops' = 0,
    callbacksRan' = 0,
    systemClosed' = false,
    seen' = contract::fresh,
  }

  action startOnPoolTicket: bool = all {
    path' = PoolTicket,
    turnHeld' = true,
    fatalMarked' = false,
    frames' = 1,
    handled' = false,
    secondChildDecided' = false,
    otherCalled' = false,
    endRequested' = false,
    postStops' = 0,
    callbacksRan' = 0,
    systemClosed' = false,
    seen' = contract::fresh,
  }

  // The actor that the sender runs raises it.
  action startOnSenderThread: bool = all {
    path' = SenderThread,
    turnHeld' = false,
    fatalMarked' = false,
    frames' = 2,
    handled' = false,
    secondChildDecided' = false,
    otherCalled' = false,
    endRequested' = false,
    postStops' = 0,
    callbacksRan' = 0,
    systemClosed' = false,
    seen' = contract::fresh,
  }

  action init = any {
    startOnCallerDrive,
    startOnPoolTicket,
    startOnSenderThread,
  }

  action releaseTurn: bool = all {
    turnHeld,
    path' = path,
    turnHeld' = false,
    fatalMarked' = fatalMarked,
    frames' = frames,
    handled' = handled,
    secondChildDecided' = secondChildDecided,
    otherCalled' = otherCalled,
    endRequested' = endRequested,
    postStops' = postStops,
    callbacksRan' = callbacksRan,
    systemClosed' = systemClosed,
    seen' = seen,
  }

  action markFatal: bool = all {
    not(turnHeld),
    not(fatalMarked),
    not(systemClosed),
    path' = path,
    turnHeld' = turnHeld,
    fatalMarked' = true,
    frames' = frames,
    handled' = handled,
    secondChildDecided' = secondChildDecided,
    otherCalled' = otherCalled,
    endRequested' = endRequested,
    postStops' = postStops,
    callbacksRan' = callbacksRan,
    systemClosed' = systemClosed,
    seen' = seen,
  }

  action leaveFrame: bool = all {
    fatalMarked,
    frames > 0,
    path' = path,
    turnHeld' = turnHeld,
    fatalMarked' = fatalMarked,
    frames' = frames - 1,
    handled' = handled,
    secondChildDecided' = secondChildDecided,
    otherCalled' = otherCalled,
    endRequested' = endRequested,
    postStops' = postStops,
    callbacksRan' = callbacksRan,
    systemClosed' = systemClosed,
    seen' = seen,
  }

  // The call that ran the actor gets the error, and ends the system.
  action handleError: bool = all {
    frames == 0,
    not(handled),
    path' = path,
    turnHeld' = turnHeld,
    fatalMarked' = false,
    frames' = frames,
    handled' = true,
    secondChildDecided' = (path != SenderThread),
    otherCalled' = otherCalled,
    endRequested' = endRequested,
    postStops' = 1,
    callbacksRan' = 1,
    systemClosed' = true,
    seen' = if (systemClosed) seen else contract::ends(seen),
  }

  // Another thread runs the next turn of `/user`.
  action otherDecidesSecondChild: bool = all {
    path != SenderThread,
    not(turnHeld),
    not(systemClosed),
    not(endRequested) or frames > 0,
    not(secondChildDecided),
    path' = path,
    turnHeld' = turnHeld,
    fatalMarked' = fatalMarked,
    frames' = frames,
    handled' = handled,
    secondChildDecided' = true,
    otherCalled' = otherCalled,
    endRequested' = endRequested,
    postStops' = postStops,
    callbacksRan' = callbacksRan,
    systemClosed' = systemClosed,
    seen' = seen,
  }

  // Another thread makes a call into the system, which changes nothing. An end
  // that has been requested may go on there once no run is left. On the path of a
  // sender the call inside the outer run has requested it with the error.
  action otherCallsSystem: bool = all {
    not(turnHeld),
    not(handled),
    not(otherCalled),
    (path != SenderThread and not(endRequested)) or frames > 0 or systemClosed,
    path' = path,
    turnHeld' = turnHeld,
    fatalMarked' = fatalMarked,
    frames' = frames,
    handled' = handled,
    secondChildDecided' = secondChildDecided,
    otherCalled' = true,
    endRequested' = endRequested,
    postStops' = postStops,
    callbacksRan' = callbacksRan,
    systemClosed' = systemClosed,
    seen' = seen,
  }

  // A request of the end waits for the runs.
  action otherRequestsEnd: bool = all {
    not(turnHeld),
    frames > 0,
    not(endRequested),
    path' = path,
    turnHeld' = turnHeld,
    fatalMarked' = fatalMarked,
    frames' = frames,
    handled' = handled,
    secondChildDecided' = secondChildDecided,
    otherCalled' = otherCalled,
    endRequested' = true,
    postStops' = postStops,
    callbacksRan' = callbacksRan,
    systemClosed' = systemClosed,
    seen' = seen,
  }

  // Another thread ends the system before the error reaches its handler.
  // `terminate()` waits for no handler. The failure that waits comes before the
  // `Terminate` of `/user`.
  action otherEndsSystem: bool = all {
    fatalMarked,
    frames == 0,
    not(systemClosed),
    path' = path,
    turnHeld' = turnHeld,
    fatalMarked' = false,
    frames' = frames,
    handled' = handled,
    secondChildDecided' = (path != SenderThread),
    otherCalled' = otherCalled,
    endRequested' = true,
    postStops' = 1,
    callbacksRan' = 1,
    systemClosed' = true,
    seen' = contract::ends(seen),
  }

  action stayClosed: bool = all {
    handled,
    path' = path,
    turnHeld' = turnHeld,
    fatalMarked' = fatalMarked,
    frames' = frames,
    handled' = handled,
    secondChildDecided' = secondChildDecided,
    otherCalled' = otherCalled,
    endRequested' = endRequested,
    postStops' = postStops,
    callbacksRan' = callbacksRan,
    systemClosed' = systemClosed,
    seen' = seen,
  }

  action step = any {
    releaseTurn,
    markFatal,
    leaveFrame,
    handleError,
    otherDecidesSecondChild,
    otherCallsSystem,
    otherRequestsEnd,
    otherEndsSystem,
    stayClosed,
  }

  // The broken versions of the negative controls.
  action mutantMarksBeforeTurn: bool = all {
    turnHeld,
    path' = path,
    turnHeld' = turnHeld,
    fatalMarked' = true,
    frames' = frames,
    handled' = handled,
    secondChildDecided' = secondChildDecided,
    otherCalled' = otherCalled,
    endRequested' = endRequested,
    postStops' = postStops,
    callbacksRan' = callbacksRan,
    systemClosed' = systemClosed,
    seen' = seen,
  }

  action mutantLeavesBeforeMark: bool = all {
    not(turnHeld),
    not(fatalMarked),
    not(systemClosed),
    frames > 0,
    path' = path,
    turnHeld' = turnHeld,
    fatalMarked' = fatalMarked,
    frames' = frames - 1,
    handled' = handled,
    secondChildDecided' = secondChildDecided,
    otherCalled' = otherCalled,
    endRequested' = endRequested,
    postStops' = postStops,
    callbacksRan' = callbacksRan,
    systemClosed' = systemClosed,
    seen' = seen,
  }

  action mutantOtherCallCloses: bool = all {
    frames == 0,
    not(handled),
    not(endRequested),
    not(systemClosed),
    path' = path,
    turnHeld' = turnHeld,
    fatalMarked' = fatalMarked,
    frames' = frames,
    handled' = handled,
    secondChildDecided' = secondChildDecided,
    otherCalled' = true,
    endRequested' = endRequested,
    postStops' = postStops,
    callbacksRan' = callbacksRan,
    systemClosed' = true,
    seen' = seen,
  }

  action mutantHandlerSkipsFailure: bool = all {
    frames == 0,
    not(handled),
    not(systemClosed),
    path != SenderThread,
    not(secondChildDecided),
    path' = path,
    turnHeld' = turnHeld,
    fatalMarked' = false,
    frames' = frames,
    handled' = true,
    secondChildDecided' = secondChildDecided,
    otherCalled' = otherCalled,
    endRequested' = endRequested,
    postStops' = 1,
    callbacksRan' = 1,
    systemClosed' = true,
    seen' = contract::ends(seen),
  }

  // The steps of the negative controls.
  action stepMutantMarksBeforeTurn = any { step, mutantMarksBeforeTurn }
  action stepMutantLeavesBeforeMark = any { step, mutantLeavesBeforeMark }
  action stepMutantHandlerSkipsFailure = any { step, mutantHandlerSkipsFailure }
  action stepMutantOtherCallCloses = any { step, mutantOtherCallCloses }

  invariant contractKept = contract::contractHolds(seen)
  val turnReleasedBeforeMark = fatalMarked implies not(turnHeld)
  val markedBeforeFrameLeft = systemClosed or fatalMarked or frames == (if (path == SenderThread) 2 else 1)
  val everyEndRunsHooksOnce = systemClosed iff (postStops == 1 and callbacksRan == 1)

  // `Failed` comes before `Terminate` in the system messages of `/user`.
  val waitingFailureIsDecided = systemClosed and path != SenderThread implies secondChildDecided

  val invariant = all {
    contractKept,
    waitingFailureIsDecided,
    turnReleasedBeforeMark,
    markedBeforeFrameLeft,
    everyEndRunsHooksOnce,
  }

  run otherThreadActsBetweenStepsTest =
    startOnCallerDrive
      .then(releaseTurn).then(otherDecidesSecondChild).expect(secondChildDecided and invariant)
      .then(markFatal).then(leaveFrame).expect(frames == 0 and invariant)
      .then(otherCallsSystem).expect(not(systemClosed) and invariant)
      .then(handleError).expect(systemClosed and invariant)

  run otherThreadEndsBeforeTheHandlerTest =
    startOnSenderThread
      .then(markFatal).then(leaveFrame).then(leaveFrame)
      .then(otherEndsSystem).expect(systemClosed and not(handled) and invariant)
      .then(handleError).expect(postStops == 1 and callbacksRan == 1 and invariant)

  run failureIsDecidedAfterTheMarkTest =
    startOnPoolTicket
      .then(releaseTurn).then(markFatal)
      .then(otherDecidesSecondChild).expect(secondChildDecided and fatalMarked and invariant)
      .then(leaveFrame).then(handleError).expect(systemClosed and invariant)

  run mutantHandlerSkipsFailureTest =
    startOnCallerDrive
      .then(releaseTurn).then(markFatal).then(leaveFrame)
      .then(mutantHandlerSkipsFailure).expect(not(invariant))
  run mutantMarksBeforeTurnTest = startOnCallerDrive.then(mutantMarksBeforeTurn).expect(not(invariant))
  run mutantMarksBeforeTurnOnPoolTest = startOnPoolTicket.then(mutantMarksBeforeTurn).expect(not(invariant))
  run mutantLeavesBeforeMarkTest = startOnSenderThread.then(mutantLeavesBeforeMark).expect(not(invariant))
  run mutantOtherCallClosesTest =
    startOnCallerDrive
      .then(releaseTurn).then(markFatal).then(leaveFrame)
      .then(mutantOtherCallCloses).expect(not(invariant))
}
