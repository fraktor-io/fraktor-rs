// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2014-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

// Interface contract for driving AtLeastOnceDelivery from a classic persistent actor (#2499):
// recovery completion ordering, recovery failure/timeout suppression, restart isolation,
// redelivery timer lifecycle, in-mailbox ticks during recovery, and UnconfirmedWarning self-send.
//
// Pekko v2.0.0 source:
//   persistence/src/main/scala/org/apache/pekko/persistence/Eventsourced.scala
//     280-303    aroundPreRestart / aroundPostRestart restart lifecycle
//     773-784    ReplayedMessage failure calls onRecoveryFailure and stops actor without onReplaySuccess
//     788-806    RecoverySuccess calls onReplaySuccess() BEFORE RecoveryCompleted and transitions to processing
//     805-817    ReplayMessagesFailure / RecoveryTick timeout call onRecoveryFailure and stop without onReplaySuccess
//   persistence/src/main/scala/org/apache/pekko/persistence/AtLeastOnceDelivery.scala
//     249-261    startRedeliverTask (interval = redeliverInterval / 2) and cancelRedeliveryTask
//     272-288    internalDeliver: records overdue entry during recovery; sends and starts timer after recovery
//     309-316    confirmDelivery: removes entry and cancels redelivery timer when unconfirmed becomes empty
//     323-347    redeliverOverdue and send: burst limit, attempt increment, self ! UnconfirmedWarning, startRedeliverTask
//     382-393    aroundPreRestart and aroundPostStop cancel the redelivery timer
//     395-401    onReplaySuccess: if unconfirmed non-empty, calls redeliverOverdue() and startRedeliverTask()
//     406-413    aroundReceive: intercepts RedeliveryTick before super.aroundReceive (before recovery stash)
//   persistence/src/test/scala/org/apache/pekko/persistence/AtLeastOnceDeliverySpec.scala
//     181-458    deliver, redeliver, restart, snapshot, unconfirmed warnings, and burst limit tests
//
// Time abstraction: each `tick` advances the clock by redeliverInterval, so every unconfirmed entry
// is overdue when a running timer fires. `inFlightTick` advances no clock: it is a tick that the timer
// of the previous incarnation sent before the restart cancelled that timer. It may arrive anywhere in
// the recovery, and redelivers what is overdue at once instead of being stashed. The real-time timer
// period (redeliverInterval / 2) is verified by the companion integration tests on the real actor
// system.
module at_least_once_delivery_lifecycle_contract {
  pure val WARN_AFTER: int = 2
  pure val BURST_LIMIT: int = 2
  pure val MAX_UNCONFIRMED: int = 3
  pure val MAX_RESTARTS: int = 2
  // `deliverCommand` issues no delivery ID above MAX_UNCONFIRMED.
  pure val DELIVERY_IDS: Set[int] = Set(1, 2, 3)
  pure val SORTED_DELIVERY_IDS: List[int] = [1, 2, 3]

  type Action =
    | Init
    | ReplayAll
    | CompleteRecovery
    | FailRecovery
    | DeliverCommand
    | ConfirmOldest
    | Tick
    | InFlightTick
    | RestartActor
    | StopActor

  type Obs = {
    phase: str,
    unconfirmed: List[int],
    sent: List[int],
    sentBeforeRecoveryCompleted: List[int],
    warnings: List[List[int]],
    restarts: int,
    recoveryCompletedCount: int,
    recoveryFailedCount: int,
  }

  var obs: Obs
  var recoveryRunning: bool
  var timerActive: bool
  var tickInFlight: bool
  var nextDeliveryId: int
  var unconfirmedIds: Set[int]
  var attempts: int -> int
  var overdue: Set[int]
  var journalDeliveries: int
  var journalConfirmed: Set[int]
  var replayedDeliveries: int
  var replayedConfirmed: Set[int]
  var expectedWarnings: List[List[int]]
  var lastAction: Action

  pure def canonicalSorted(ids: Set[int]): List[int] =
    SORTED_DELIVERY_IDS.select(id => ids.contains(id))

  pure def firstOf(ids: Set[int]): Set[int] =
    ids.filter(id => ids.filter(other => other < id).size() < BURST_LIMIT)

  pure def redeliverBatch(
    dueIds: Set[int],
    curAttempts: int -> int,
    curSent: List[int],
    curWarnings: List[List[int]],
    curOverdue: Set[int],
    curTimer: bool
  ): {
    attempts: int -> int,
    sent: List[int],
    warnings: List[List[int]],
    overdue: Set[int],
    timerActive: bool,
    warnBatch: List[int]
  } = {
    val batch = firstOf(dueIds)
    val nextSent = curSent.concat(canonicalSorted(batch))
    val nextAttempts = DELIVERY_IDS.mapBy(id => if (batch.contains(id)) curAttempts.get(id) + 1 else curAttempts.get(id))
    val warnIds = canonicalSorted(batch.filter(id => curAttempts.get(id) == WARN_AFTER))
    val nextWarnings = if (warnIds.length() > 0) curWarnings.append(warnIds) else curWarnings
    val nextOverdue = curOverdue.exclude(batch)
    val nextTimer = (curTimer or batch.size() > 0)
    {
      attempts: nextAttempts,
      sent: nextSent,
      warnings: nextWarnings,
      overdue: nextOverdue,
      timerActive: nextTimer,
      warnBatch: warnIds
    }
  }

  action init = all {
    obs' = {
      phase: "Recovering",
      unconfirmed: [],
      sent: [],
      sentBeforeRecoveryCompleted: [],
      warnings: [],
      restarts: 0,
      recoveryCompletedCount: 0,
      recoveryFailedCount: 0,
    },
    recoveryRunning' = true,
    timerActive' = false,
    tickInFlight' = false,
    nextDeliveryId' = 1,
    unconfirmedIds' = Set(),
    attempts' = DELIVERY_IDS.mapBy(_ => 0),
    overdue' = Set(),
    journalDeliveries' = 0,
    journalConfirmed' = Set(),
    replayedDeliveries' = 0,
    replayedConfirmed' = Set(),
    expectedWarnings' = [],
    lastAction' = Init,
  }

  action replayAll = all {
    obs.phase == "Recovering",
    replayedDeliveries < journalDeliveries,
    val ids = DELIVERY_IDS.filter(id => id <= journalDeliveries)
    val active = ids.exclude(journalConfirmed)
    all {
      obs' = {
        ...obs,
        unconfirmed: canonicalSorted(active),
      },
      recoveryRunning' = recoveryRunning,
      timerActive' = timerActive,
      tickInFlight' = tickInFlight,
      nextDeliveryId' = journalDeliveries + 1,
      unconfirmedIds' = active,
      attempts' = DELIVERY_IDS.mapBy(_ => 0),
      overdue' = active,
      journalDeliveries' = journalDeliveries,
      journalConfirmed' = journalConfirmed,
      replayedDeliveries' = journalDeliveries,
      replayedConfirmed' = journalConfirmed,
      expectedWarnings' = expectedWarnings,
      lastAction' = ReplayAll,
    }
  }

  action completeRecovery = all {
    obs.phase == "Recovering",
    replayedDeliveries == journalDeliveries,
    replayedConfirmed == journalConfirmed,
    val hasUnconfirmed = unconfirmedIds.size() > 0
    val due = unconfirmedIds.intersect(overdue)
    val res = if (hasUnconfirmed)
      redeliverBatch(due, attempts, obs.sent, obs.warnings, overdue, true)
    else
      {
        attempts: attempts,
        sent: obs.sent,
        warnings: obs.warnings,
        overdue: overdue,
        timerActive: timerActive,
        warnBatch: []
      }
    val nextSentBefore = res.sent
    all {
      obs' = {
        ...obs,
        phase: "Running",
        sent: res.sent,
        sentBeforeRecoveryCompleted: nextSentBefore,
        warnings: res.warnings,
        recoveryCompletedCount: obs.recoveryCompletedCount + 1,
      },
      recoveryRunning' = false,
      timerActive' = res.timerActive,
      tickInFlight' = false,
      nextDeliveryId' = nextDeliveryId,
      unconfirmedIds' = unconfirmedIds,
      attempts' = res.attempts,
      overdue' = res.overdue,
      journalDeliveries' = journalDeliveries,
      journalConfirmed' = journalConfirmed,
      replayedDeliveries' = replayedDeliveries,
      replayedConfirmed' = replayedConfirmed,
      expectedWarnings' = res.warnings,
      lastAction' = CompleteRecovery,
    }
  }

  action failRecovery = all {
    obs.phase == "Recovering",
    val nextSent = obs.sent
    all {
      obs' = {
        ...obs,
        phase: "Stopped",
        sent: nextSent,
        recoveryFailedCount: obs.recoveryFailedCount + 1,
      },
      recoveryRunning' = true,
      timerActive' = false,
      tickInFlight' = false,
      nextDeliveryId' = nextDeliveryId,
      unconfirmedIds' = unconfirmedIds,
      attempts' = attempts,
      overdue' = overdue,
      journalDeliveries' = journalDeliveries,
      journalConfirmed' = journalConfirmed,
      replayedDeliveries' = replayedDeliveries,
      replayedConfirmed' = replayedConfirmed,
      expectedWarnings' = expectedWarnings,
      lastAction' = FailRecovery,
    }
  }

  action deliverCommand = all {
    obs.phase == "Running",
    unconfirmedIds.size() < MAX_UNCONFIRMED,
    journalDeliveries < MAX_UNCONFIRMED,
    val id = nextDeliveryId
    val nextUnconfirmed = unconfirmedIds.union(Set(id))
    all {
      obs' = {
        ...obs,
        unconfirmed: canonicalSorted(nextUnconfirmed),
        sent: obs.sent.append(id),
      },
      recoveryRunning' = recoveryRunning,
      timerActive' = true,
      tickInFlight' = tickInFlight,
      nextDeliveryId' = id + 1,
      unconfirmedIds' = nextUnconfirmed,
      attempts' = attempts.set(id, 1),
      overdue' = overdue.exclude(Set(id)),
      journalDeliveries' = journalDeliveries + 1,
      journalConfirmed' = journalConfirmed,
      replayedDeliveries' = replayedDeliveries + 1,
      replayedConfirmed' = replayedConfirmed,
      expectedWarnings' = expectedWarnings,
      lastAction' = DeliverCommand,
    }
  }

  action confirmOldest = all {
    obs.phase == "Running",
    unconfirmedIds.size() > 0,
    val id = canonicalSorted(unconfirmedIds)[0]
    val nextUnconfirmed = unconfirmedIds.exclude(Set(id))
    val nextTimer = (nextUnconfirmed.size() > 0)
    all {
      obs' = {
        ...obs,
        unconfirmed: canonicalSorted(nextUnconfirmed),
      },
      recoveryRunning' = recoveryRunning,
      timerActive' = nextTimer,
      tickInFlight' = tickInFlight,
      nextDeliveryId' = nextDeliveryId,
      unconfirmedIds' = nextUnconfirmed,
      attempts' = attempts,
      overdue' = overdue.exclude(Set(id)),
      journalDeliveries' = journalDeliveries,
      journalConfirmed' = journalConfirmed.union(Set(id)),
      replayedDeliveries' = replayedDeliveries,
      replayedConfirmed' = replayedConfirmed.union(Set(id)),
      expectedWarnings' = expectedWarnings,
      lastAction' = ConfirmOldest,
    }
  }

  // The timer runs in a recovery too, once an in-flight tick has redelivered (`send` starts it).
  action tick = all {
    obs.phase != "Stopped",
    val res = if (timerActive)
      redeliverBatch(unconfirmedIds, attempts, obs.sent, obs.warnings, unconfirmedIds, timerActive)
    else
      {
        attempts: attempts,
        sent: obs.sent,
        warnings: obs.warnings,
        overdue: overdue,
        timerActive: false,
        warnBatch: []
      }
    val nextExpectedWarnings = if (res.warnBatch.length() > 0) expectedWarnings.append(res.warnBatch) else expectedWarnings
    all {
      obs' = {
        ...obs,
        sent: res.sent,
        warnings: res.warnings,
      },
      recoveryRunning' = recoveryRunning,
      timerActive' = res.timerActive,
      tickInFlight' = tickInFlight,
      nextDeliveryId' = nextDeliveryId,
      unconfirmedIds' = unconfirmedIds,
      attempts' = res.attempts,
      overdue' = res.overdue,
      journalDeliveries' = journalDeliveries,
      journalConfirmed' = journalConfirmed,
      replayedDeliveries' = replayedDeliveries,
      replayedConfirmed' = replayedConfirmed,
      expectedWarnings' = nextExpectedWarnings,
      lastAction' = Tick,
    }
  }

  action inFlightTick = all {
    obs.phase == "Recovering",
    tickInFlight,
    val dueInRecovery = unconfirmedIds.intersect(overdue)
    val res = redeliverBatch(dueInRecovery, attempts, obs.sent, obs.warnings, overdue, timerActive)
    val nextExpectedWarnings = if (res.warnBatch.length() > 0) expectedWarnings.append(res.warnBatch) else expectedWarnings
    all {
      obs' = {
        ...obs,
        sent: res.sent,
        warnings: res.warnings,
      },
      recoveryRunning' = recoveryRunning,
      timerActive' = res.timerActive,
      tickInFlight' = false,
      nextDeliveryId' = nextDeliveryId,
      unconfirmedIds' = unconfirmedIds,
      attempts' = res.attempts,
      overdue' = res.overdue,
      journalDeliveries' = journalDeliveries,
      journalConfirmed' = journalConfirmed,
      replayedDeliveries' = replayedDeliveries,
      replayedConfirmed' = replayedConfirmed,
      expectedWarnings' = nextExpectedWarnings,
      lastAction' = InFlightTick,
    }
  }

  action restartActor = all {
    obs.phase == "Running",
    obs.restarts < MAX_RESTARTS,
    all {
      obs' = {
        ...obs,
        phase: "Recovering",
        unconfirmed: [],
        restarts: obs.restarts + 1,
      },
      recoveryRunning' = true,
      timerActive' = false,
      tickInFlight' = timerActive,
      nextDeliveryId' = 1,
      unconfirmedIds' = Set(),
      attempts' = DELIVERY_IDS.mapBy(_ => 0),
      overdue' = Set(),
      journalDeliveries' = journalDeliveries,
      journalConfirmed' = journalConfirmed,
      replayedDeliveries' = 0,
      replayedConfirmed' = Set(),
      expectedWarnings' = expectedWarnings,
      lastAction' = RestartActor,
    }
  }

  action stopActor = all {
    obs.phase == "Running",
    all {
      obs' = {
        ...obs,
        phase: "Stopped",
      },
      recoveryRunning' = recoveryRunning,
      timerActive' = false,
      tickInFlight' = false,
      nextDeliveryId' = nextDeliveryId,
      unconfirmedIds' = unconfirmedIds,
      attempts' = attempts,
      overdue' = overdue,
      journalDeliveries' = journalDeliveries,
      journalConfirmed' = journalConfirmed,
      replayedDeliveries' = replayedDeliveries,
      replayedConfirmed' = replayedConfirmed,
      expectedWarnings' = expectedWarnings,
      lastAction' = StopActor,
    }
  }

  action step = any {
    replayAll,
    completeRecovery,
    failRecovery,
    deliverCommand,
    confirmOldest,
    tick,
    inFlightTick,
    restartActor,
    stopActor,
  }

  val invTimerMatchesLifecycle: bool = and {
    (obs.phase == "Stopped") implies not(timerActive),
    (obs.phase == "Running" and unconfirmedIds.size() == 0) implies not(timerActive),
    (obs.phase == "Running" and unconfirmedIds.size() > 0) implies timerActive,
  }

  val invRecoveryEndsBeforeRecoveryCompleted: bool =
    (lastAction == CompleteRecovery) implies (obs.sentBeforeRecoveryCompleted == obs.sent)

  val invNoSendOnFailedRecovery: bool =
    (lastAction == FailRecovery) implies (obs.phase == "Stopped" and recoveryRunning and not(timerActive))

  val invWarningsEmittedAtThreshold: bool =
    obs.warnings == expectedWarnings

  val invRecoveryPhaseFlag: bool = and {
    (obs.phase == "Recovering") implies recoveryRunning,
    (obs.phase == "Running") implies not(recoveryRunning),
  }

  val invRestartClearsUnconfirmed: bool =
    (lastAction == RestartActor) implies (unconfirmedIds.size() == 0)

  // A stashed tick would redeliver nothing here, and `send` would not start the timer.
  val invRecoveryTickRedelivers: bool =
    (lastAction == InFlightTick and unconfirmedIds.size() > 0) implies
      (timerActive and obs.sent.length() > 0 and unconfirmedIds.intersect(overdue) != unconfirmedIds)

  val invariant: bool = and {
    invTimerMatchesLifecycle,
    invRecoveryEndsBeforeRecoveryCompleted,
    invNoSendOnFailedRecovery,
    invWarningsEmittedAtThreshold,
    invRecoveryPhaseFlag,
    invRestartClearsUnconfirmed,
    invRecoveryTickRedelivers,
  }

  run happyDeliverAndConfirmTest =
    init
      .then(completeRecovery)
      .then(deliverCommand)
      .expect(timerActive and obs.sent == [1] and obs.unconfirmed == [1])
      .then(confirmOldest)
      .expect(not(timerActive) and obs.unconfirmed == [])
      .then(tick)
      .expect(obs.sent == [1])
      .then(stopActor)
      .expect(obs.phase == "Stopped" and not(timerActive) and invariant)

  run restartRedeliversBeforeRecoveryCompletedTest =
    init
      .then(completeRecovery)
      .then(deliverCommand)
      .then(restartActor)
      .expect(obs.phase == "Recovering" and not(timerActive) and obs.unconfirmed == [])
      .then(replayAll)
      .expect(obs.sent == [1] and obs.unconfirmed == [1] and not(timerActive))
      .then(completeRecovery)
      .expect(obs.phase == "Running" and timerActive and obs.sentBeforeRecoveryCompleted == [1, 1] and obs.sent == [1, 1])
      .then(confirmOldest)
      .expect(not(timerActive) and invariant)

  run failedRecoveryDoesNotCompleteTest =
    init
      .then(completeRecovery)
      .then(deliverCommand)
      .then(restartActor)
      .then(replayAll)
      .then(failRecovery)
      .expect(obs.phase == "Stopped" and recoveryRunning and not(timerActive) and obs.sent == [1] and invariant)

  run unconfirmedWarningTest =
    init
      .then(completeRecovery)
      .then(deliverCommand)
      .then(tick)
      .expect(obs.warnings == [] and obs.sent == [1, 1])
      .then(tick)
      .expect(obs.warnings == [[1]] and obs.sent == [1, 1, 1])
      .then(tick)
      .expect(obs.warnings == [[1]] and obs.sent == [1, 1, 1, 1])
      .then(confirmOldest)
      .expect(not(timerActive) and invariant)

  run inFlightTickDuringRecoveryTest =
    init
      .then(completeRecovery)
      .then(deliverCommand)
      .then(restartActor)
      .expect(tickInFlight and not(timerActive))
      .then(replayAll)
      .expect(obs.sent == [1] and not(timerActive))
      .then(inFlightTick)
      .expect(obs.phase == "Recovering" and obs.sent == [1, 1] and timerActive and obs.recoveryCompletedCount == 1)
      .then(tick)
      .expect(obs.phase == "Recovering" and obs.sent == [1, 1, 1])
      .then(completeRecovery)
      .expect(obs.phase == "Running" and obs.sent == [1, 1, 1] and obs.sentBeforeRecoveryCompleted == [1, 1, 1])
      .then(confirmOldest)
      .expect(not(timerActive) and invariant)
}
