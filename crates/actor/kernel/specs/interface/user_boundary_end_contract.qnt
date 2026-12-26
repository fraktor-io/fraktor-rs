// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
//
// Copyright (c) 2026 fraktor-rs contributors
//
// Contract of the end of `/user` on a system that its caller drives, while
// messages for `/user` and a failure of its child still wait (#2611). A
// subscriber below `/system` receives the dead letters. Pekko v2.0.0:
// - actor/src/main/scala/org/apache/pekko/dispatch/Mailbox.scala:305-319,354-368
//   (a system message such as `Failed` comes before the rest, and `cleanUp`
//   sends what is left to the dead letters)
// - actor/src/main/scala/org/apache/pekko/actor/ActorSystem.scala:875-898
//   (a fatal error ends the system by `terminate()` as well)
// - actor/src/main/scala/org/apache/pekko/actor/dungeon/FaultHandling.scala:180-212,247-276
// - actor/src/main/scala/org/apache/pekko/actor/ActorRefProvider.scala:345-376
//   (`/system` stops what is below it after `/user` has ended)
module user_boundary_end {
  // The messages for `/user` that nobody has taken yet.
  var waiting: int
  // The dead letters that the subscriber below `/system` has received.
  var delivered: int
  // Whether the failure of a child waits for the decision of `/user`.
  var failing: bool
  var failureDecided: bool
  var endRequested: bool
  var subscriberOpen: bool
  var systemClosed: bool

  action init: bool = all {
    waiting' = 0,
    delivered' = 0,
    failing' = false,
    failureDecided' = false,
    endRequested' = false,
    subscriberOpen' = true,
    systemClosed' = false,
  }

  action sendToUser: bool = all {
    not(endRequested),
    waiting + delivered < 3,
    waiting' = waiting + 1,
    delivered' = delivered,
    failing' = failing,
    failureDecided' = failureDecided,
    endRequested' = endRequested,
    subscriberOpen' = subscriberOpen,
    systemClosed' = systemClosed,
  }

  // The child handles a message and fails.
  action failChild: bool = all {
    not(endRequested),
    waiting == 0,
    not(failing),
    not(failureDecided),
    waiting' = waiting,
    delivered' = delivered,
    failing' = true,
    failureDecided' = failureDecided,
    endRequested' = endRequested,
    subscriberOpen' = subscriberOpen,
    systemClosed' = systemClosed,
  }

  // A child fails, and another child raises a fatal error while the failure waits.
  // `/user` decides before the error ends the system.
  action fatalErrorEndsSystem: bool = all {
    not(endRequested),
    waiting == 0,
    not(failing),
    not(failureDecided),
    waiting' = waiting,
    delivered' = delivered,
    failing' = false,
    failureDecided' = true,
    endRequested' = true,
    subscriberOpen' = false,
    systemClosed' = true,
  }

  action requestEnd: bool = all {
    not(endRequested),
    waiting' = waiting,
    delivered' = delivered,
    failing' = failing,
    failureDecided' = failureDecided,
    endRequested' = true,
    subscriberOpen' = subscriberOpen,
    systemClosed' = systemClosed,
  }

  // `/user` decides before it stops.
  action decideFailure: bool = all {
    endRequested,
    failing,
    waiting' = waiting,
    delivered' = delivered,
    failing' = false,
    failureDecided' = true,
    endRequested' = endRequested,
    subscriberOpen' = subscriberOpen,
    systemClosed' = systemClosed,
  }

  // `/user` has stopped, so what waited for it is a dead letter. Before the end
  // it would only be unhandled, which is no part of this contract.
  action deliverDeadLetter: bool = all {
    endRequested,
    not(failing),
    waiting > 0,
    waiting' = waiting - 1,
    delivered' = delivered + 1,
    failing' = failing,
    failureDecided' = failureDecided,
    endRequested' = endRequested,
    subscriberOpen' = subscriberOpen,
    systemClosed' = systemClosed,
  }

  action endSystem: bool = all {
    endRequested,
    not(systemClosed),
    not(failing),
    waiting == 0,
    waiting' = waiting,
    delivered' = delivered,
    failing' = failing,
    failureDecided' = failureDecided,
    endRequested' = endRequested,
    subscriberOpen' = false,
    systemClosed' = true,
  }

  action stayClosed: bool = all {
    systemClosed,
    waiting' = waiting,
    delivered' = delivered,
    failing' = failing,
    failureDecided' = failureDecided,
    endRequested' = endRequested,
    subscriberOpen' = subscriberOpen,
    systemClosed' = systemClosed,
  }

  action step = any {
    sendToUser,
    failChild,
    fatalErrorEndsSystem,
    requestEnd,
    decideFailure,
    deliverDeadLetter,
    endSystem,
    stayClosed,
  }

  // The broken versions of the negative controls: the end does not wait.
  action mutantEndLosesWaiting: bool = all {
    endRequested,
    not(failing),
    waiting > 0,
    waiting' = waiting,
    delivered' = delivered,
    failing' = failing,
    failureDecided' = failureDecided,
    endRequested' = endRequested,
    subscriberOpen' = false,
    systemClosed' = true,
  }

  action mutantEndSkipsFailure: bool = all {
    endRequested,
    failing,
    waiting == 0,
    waiting' = waiting,
    delivered' = delivered,
    failing' = failing,
    failureDecided' = failureDecided,
    endRequested' = endRequested,
    subscriberOpen' = false,
    systemClosed' = true,
  }

  action mutantFatalErrorSkipsFailure: bool = all {
    not(endRequested),
    waiting == 0,
    not(failing),
    not(failureDecided),
    waiting' = waiting,
    delivered' = delivered,
    failing' = true,
    failureDecided' = false,
    endRequested' = true,
    subscriberOpen' = false,
    systemClosed' = true,
  }

  // The steps of the negative controls.
  action stepMutantFatalErrorSkipsFailure = any { step, mutantFatalErrorSkipsFailure }
  action stepMutantEndLosesWaiting = any { step, mutantEndLosesWaiting }
  action stepMutantEndSkipsFailure = any { step, mutantEndSkipsFailure }

  val nothingWaitsAtTheEnd = systemClosed implies (waiting == 0 and not(failing))
  val subscriberOutlivesDeadLetters = waiting > 0 implies subscriberOpen

  val invariant = all {
    nothingWaitsAtTheEnd,
    subscriberOutlivesDeadLetters,
  }

  run deadLettersArriveBeforeTheEndTest =
    init
      .then(sendToUser).then(sendToUser)
      .then(requestEnd).expect(waiting == 2 and invariant)
      .then(deliverDeadLetter).then(deliverDeadLetter).expect(delivered == 2 and subscriberOpen and invariant)
      .then(endSystem).expect(systemClosed and invariant)

  run failureIsDecidedBeforeTheEndTest =
    init
      .then(failChild).then(sendToUser).then(requestEnd)
      .then(decideFailure).expect(failureDecided and waiting == 1 and invariant)
      .then(deliverDeadLetter).then(endSystem).expect(delivered == 1 and invariant)

  run failureIsDecidedBeforeAFatalEndTest =
    init.then(fatalErrorEndsSystem).expect(failureDecided and systemClosed and invariant)

  run mutantFatalErrorSkipsFailureTest = init.then(mutantFatalErrorSkipsFailure).expect(not(invariant))
  run mutantEndLosesWaitingTest =
    init.then(sendToUser).then(requestEnd).then(mutantEndLosesWaiting).expect(not(invariant))
  run mutantEndSkipsFailureTest =
    init.then(failChild).then(requestEnd).then(mutantEndSkipsFailure).expect(not(invariant))
}
