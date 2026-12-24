// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
//
// Copyright (c) 2026 fraktor-rs contributors
//
// Clean-room model of hand-driven `/user` shutdown draining waiting boundary
// envelopes to `DeadLetter` subscribers below `/system` before `/system`
// stops, and deciding queued `/user` failures before `/user` stops (#2611;
// Pekko v2.0.0 `actor/dungeon/FaultHandling.scala:180-212,247-276`,
// `dispatch/Mailbox.scala:303-317,354-368`,
// `actor/ActorRefProvider.scala:345-376`).
module user_boundary_end {
  type EndPhase = Open | UserStopping | SystemStopping | Closed

  var phase: EndPhase
  var boundaryMsgs: int
  var snapshotRemaining: int
  var deadLettersDelivered: int
  var pendingFailure: bool
  var failureDecided: bool
  var systemSubOpen: bool

  action init = all {
    phase' = Open,
    boundaryMsgs' = 0,
    snapshotRemaining' = 0,
    deadLettersDelivered' = 0,
    pendingFailure' = false,
    failureDecided' = false,
    systemSubOpen' = true,
  }

  action sendToUser = all {
    phase == Open,
    boundaryMsgs < 3,
    phase' = phase,
    boundaryMsgs' = boundaryMsgs + 1,
    snapshotRemaining' = snapshotRemaining,
    deadLettersDelivered' = deadLettersDelivered,
    pendingFailure' = pendingFailure,
    failureDecided' = failureDecided,
    systemSubOpen' = systemSubOpen,
  }

  action queueUserFailure = all {
    phase == Open,
    not(pendingFailure),
    not(failureDecided),
    phase' = phase,
    boundaryMsgs' = boundaryMsgs,
    snapshotRemaining' = snapshotRemaining,
    deadLettersDelivered' = deadLettersDelivered,
    pendingFailure' = true,
    failureDecided' = failureDecided,
    systemSubOpen' = systemSubOpen,
  }

  action decideFailure = all {
    phase == Open,
    pendingFailure,
    phase' = phase,
    boundaryMsgs' = boundaryMsgs,
    snapshotRemaining' = snapshotRemaining,
    deadLettersDelivered' = deadLettersDelivered,
    pendingFailure' = false,
    failureDecided' = true,
    systemSubOpen' = systemSubOpen,
  }

  action startUserEnd = all {
    phase == Open,
    not(pendingFailure),
    phase' = UserStopping,
    boundaryMsgs' = 0,
    snapshotRemaining' = boundaryMsgs,
    deadLettersDelivered' = deadLettersDelivered,
    pendingFailure' = false,
    failureDecided' = failureDecided,
    systemSubOpen' = systemSubOpen,
  }

  action deliverBoundaryDeadLetter = all {
    phase == UserStopping,
    snapshotRemaining > 0,
    phase' = phase,
    boundaryMsgs' = boundaryMsgs,
    snapshotRemaining' = snapshotRemaining - 1,
    deadLettersDelivered' = deadLettersDelivered + 1,
    pendingFailure' = pendingFailure,
    failureDecided' = failureDecided,
    systemSubOpen' = systemSubOpen,
  }

  action startSystemEnd = all {
    phase == UserStopping,
    snapshotRemaining == 0,
    phase' = SystemStopping,
    boundaryMsgs' = boundaryMsgs,
    snapshotRemaining' = 0,
    deadLettersDelivered' = deadLettersDelivered,
    pendingFailure' = pendingFailure,
    failureDecided' = failureDecided,
    systemSubOpen' = false,
  }

  action finishSystem = all {
    phase == SystemStopping,
    phase' = Closed,
    boundaryMsgs' = boundaryMsgs,
    snapshotRemaining' = 0,
    deadLettersDelivered' = deadLettersDelivered,
    pendingFailure' = pendingFailure,
    failureDecided' = failureDecided,
    systemSubOpen' = false,
  }

  action step = any {
    sendToUser,
    queueUserFailure,
    decideFailure,
    startUserEnd,
    deliverBoundaryDeadLetter,
    startSystemEnd,
    finishSystem,
  }

  val systemSubOpenWhileDraining =
    snapshotRemaining > 0 implies systemSubOpen

  val failureDecidedBeforeUserStops =
    phase != Open implies not(pendingFailure)

  val invariant = all {
    systemSubOpenWhileDraining,
    failureDecidedBeforeUserStops,
  }

  run boundaryMessagesDeliveredBeforeSystemStopsTest =
    init
      .then(sendToUser).then(sendToUser)
      .then(startUserEnd).expect(snapshotRemaining == 2 and systemSubOpen and invariant)
      .then(deliverBoundaryDeadLetter).expect(deadLettersDelivered == 1 and systemSubOpen and invariant)
      .then(deliverBoundaryDeadLetter).expect(deadLettersDelivered == 2 and snapshotRemaining == 0 and invariant)
      .then(startSystemEnd).expect(not(systemSubOpen) and invariant)
      .then(finishSystem).expect(phase == Closed and deadLettersDelivered == 2 and invariant)
}
