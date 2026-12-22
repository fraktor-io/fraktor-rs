// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// Clean-room Quint spec of the ActorGraphInterpreter runtime driver
// (Pekko v2.0.0: ActorGraphInterpreter.scala:944-1082, PhasedFusingActorMaterializer.scala:475-596,829-875).
module actor_graph_interpreter_driver {
  pure val SYNC_LIMIT = 2

  var driverState: str
  var asyncPending: int
  var wakeScheduled: bool
  // The hook has posted AsyncInput. wakeScheduled exposes it only when it
  // reaches the front of the mailbox, after the previously posted Resume.
  var cancelWakePending: bool
  // Pull reached the source while a callback ahead of the cancellation was still queued.
  var cancelOutReady: bool
  var timerArmed: bool
  var timerDue: bool
  var boundaryDemand: int
  var boundaryCancelled: bool
  var currentLimit: int
  var pendingEvents: int
  var resumePending: bool
  var deliveredCount: int
  var timerFires: int
  var aborted: bool
  var postStopCount: int
  var lastAction: str
  var shortCircuit: int
  var resumeFireTimers: bool
  var starvedDueTimer: bool

  pure def runOneAsync(
    rem: int,
    aPending: int,
    bDemand: int,
    bCancelled: bool,
    pEvents: int,
    delivered: int,
    cancelReady: bool
  ): { rem: int, aPending: int, bDemand: int, pEvents: int, delivered: int } = {
    if (rem > 0 and aPending > 0) {
      val remAfterCb = rem - 1
      val canPush = bDemand > 0 and not(bCancelled) and pEvents == 0
      // The cancelled subscriber rejects the element. The open port still accepts
      // the Push, and BoundaryIn sees the unconsumed demand and pulls again.
      if (cancelReady and remAfterCb > 0) {
        {
          rem: remAfterCb - 1,
          aPending: aPending - 1,
          bDemand: bDemand,
          pEvents: 1,
          delivered: delivered,
        }
      } else if (canPush) {
        if (remAfterCb > 0) {
          {
            rem: remAfterCb - 1,
            aPending: aPending - 1,
            bDemand: bDemand - 1,
            pEvents: if (bDemand - 1 > 0) 1 else 0,
            delivered: if (delivered < 2) delivered + 1 else delivered,
          }
        } else {
          {
            rem: 0,
            aPending: aPending - 1,
            bDemand: bDemand,
            pEvents: pEvents + 1,
            delivered: delivered,
          }
        }
      } else {
        if (pEvents > 0 and remAfterCb > 0) {
          {
            rem: remAfterCb - 1,
            aPending: aPending - 1,
            bDemand: bDemand,
            pEvents: pEvents - 1,
            delivered: delivered,
          }
        } else {
          {
            rem: remAfterCb,
            aPending: aPending - 1,
            bDemand: bDemand,
            pEvents: pEvents,
            delivered: delivered,
          }
        }
      }
    } else {
      { rem: rem, aPending: aPending, bDemand: bDemand, pEvents: pEvents, delivered: delivered }
    }
  }

  pure def driveTurn(
    budget: int,
    fireTimer: bool,
    tDue: bool,
    aPending: int,
    bDemand: int,
    bCancelled: bool,
    pEvents: int,
    delivered: int,
    tFires: int,
    cancelReady: bool
  ): {
    rem: int,
    aPending: int,
    bDemand: int,
    pEvents: int,
    delivered: int,
    tFires: int,
    timerFired: bool,
    resumePending: bool,
  } = {
    // The timer handler costs one and the event it runs one more, while the budget lasts.
    val timerFired = fireTimer and tDue and budget > 0
    val canTimerPush = timerFired and bDemand > 0 and not(bCancelled) and pEvents == 0
    val runsEvent = timerFired and budget > 1 and (canTimerPush or pEvents > 0)
    val rem0 =
      if (not(timerFired)) budget
      else if (runsEvent) budget - 2
      else budget - 1
    val bDemand0 = if (canTimerPush and runsEvent) bDemand - 1 else bDemand
    val pEvents0 =
      if (canTimerPush and runsEvent) (if (bDemand - 1 > 0) 1 else 0)
      else if (canTimerPush) pEvents + 1
      else if (runsEvent) pEvents - 1
      else pEvents
    val delivered0 = if (canTimerPush and runsEvent and delivered < 2) delivered + 1 else delivered
    val tFires0 = if (timerFired and tFires < 2) tFires + 1 else tFires
    val s1 = runOneAsync(rem0, aPending, bDemand0, bCancelled, pEvents0, delivered0, cancelReady)
    val s2 = runOneAsync(s1.rem, s1.aPending, s1.bDemand, bCancelled, s1.pEvents, s1.delivered, false)
    val drainPending = s2.rem > 0 and s2.pEvents > 0
    val remFinal = if (drainPending) s2.rem - 1 else s2.rem
    val pEventsFinal = if (drainPending) s2.pEvents - 1 else s2.pEvents
    val hasWork = s2.aPending > 0 or pEventsFinal > 0
    {
      rem: remFinal,
      aPending: s2.aPending,
      bDemand: s2.bDemand,
      pEvents: pEventsFinal,
      delivered: s2.delivered,
      tFires: tFires0,
      timerFired: timerFired,
      resumePending: remFinal == 0 and hasWork,
    }
  }

  action init = all {
    cancelWakePending' = false, cancelOutReady' = false,
    driverState' = "Created", asyncPending' = 0, wakeScheduled' = false, timerArmed' = false, timerDue' = false,
    boundaryDemand' = 0, boundaryCancelled' = false, currentLimit' = SYNC_LIMIT, pendingEvents' = 0, resumePending' = false,
    deliveredCount' = 0, timerFires' = 0, aborted' = false, postStopCount' = 0, lastAction' = "init",
    shortCircuit' = 0, resumeFireTimers' = true, starvedDueTimer' = false,
  }

  action keepCancelState = all {
    cancelWakePending' = cancelWakePending, cancelOutReady' = cancelOutReady,
  }

  action startDriver = all {
    keepCancelState,
    driverState == "Created", driverState' = "Running", currentLimit' = 2, pendingEvents' = pendingEvents, lastAction' = "startDriver",
    resumePending' = (shortCircuit > 0), resumeFireTimers' = not(shortCircuit > 0),
    shortCircuit' = shortCircuit, starvedDueTimer' = starvedDueTimer,
    asyncPending' = asyncPending, wakeScheduled' = wakeScheduled, timerArmed' = timerArmed, timerDue' = timerDue,
    boundaryDemand' = boundaryDemand, boundaryCancelled' = boundaryCancelled, deliveredCount' = deliveredCount,
    timerFires' = timerFires, aborted' = aborted, postStopCount' = postStopCount,
  }

  action enqueueAsyncInput = all {
    keepCancelState,
    driverState == "Running", shortCircuit == 0, asyncPending < 2,
    asyncPending' = asyncPending + 1,
    wakeScheduled' = true,
    pendingEvents' = pendingEvents, lastAction' = "enqueueAsyncInput", shortCircuit' = shortCircuit, resumeFireTimers' = resumeFireTimers, starvedDueTimer' = starvedDueTimer, driverState' = driverState, timerArmed' = timerArmed, timerDue' = timerDue,
    boundaryDemand' = boundaryDemand, boundaryCancelled' = boundaryCancelled, currentLimit' = currentLimit,
    resumePending' = resumePending, deliveredCount' = deliveredCount, timerFires' = timerFires, aborted' = aborted, postStopCount' = postStopCount,
  }

  // An AsyncInput turn restarts the budget unless a Resume is pending, then charges every
  // callback and every event it runs (GraphInterpreterShell::drive_step, #355).
  action deliverAsyncWake = {
    val budget = if (resumePending) currentLimit else SYNC_LIMIT
    val res = driveTurn(budget, false, false, asyncPending, boundaryDemand, boundaryCancelled, pendingEvents, deliveredCount, timerFires, false)
    all {
      cancelWakePending' = false, cancelOutReady' = cancelOutReady,
      driverState == "Running", wakeScheduled, driverState' = driverState, timerArmed' = timerArmed, timerDue' = timerDue,
      boundaryCancelled' = boundaryCancelled, timerFires' = timerFires, aborted' = aborted, postStopCount' = postStopCount,
      lastAction' = "deliverAsyncWake", shortCircuit' = shortCircuit, starvedDueTimer' = starvedDueTimer,
      wakeScheduled' = false,
      asyncPending' = res.aPending,
      boundaryDemand' = res.bDemand,
      currentLimit' = res.rem,
      pendingEvents' = res.pEvents,
      resumePending' = (resumePending or res.resumePending),
      resumeFireTimers' = if (not(resumePending) and res.resumePending) true else resumeFireTimers,
      deliveredCount' = res.delivered,
    }
  }


  action scheduleStageTimer = all {
    keepCancelState,
    (driverState == "Created" or driverState == "Running"), not(timerArmed), timerArmed' = true, timerDue' = false, pendingEvents' = pendingEvents, lastAction' = "scheduleStageTimer", shortCircuit' = shortCircuit, resumeFireTimers' = resumeFireTimers, starvedDueTimer' = starvedDueTimer,
    driverState' = driverState, asyncPending' = asyncPending, wakeScheduled' = wakeScheduled, boundaryDemand' = boundaryDemand,
    boundaryCancelled' = boundaryCancelled, currentLimit' = currentLimit, resumePending' = resumePending,
    deliveredCount' = deliveredCount, timerFires' = timerFires, aborted' = aborted, postStopCount' = postStopCount,
  }

  action clockAdvanceDue = all {
    keepCancelState,
    driverState == "Running", timerArmed, not(timerDue), timerDue' = true, pendingEvents' = pendingEvents, lastAction' = "clockAdvanceDue", shortCircuit' = shortCircuit, resumeFireTimers' = resumeFireTimers, starvedDueTimer' = starvedDueTimer,
    driverState' = driverState, asyncPending' = asyncPending, wakeScheduled' = wakeScheduled, timerArmed' = timerArmed,
    boundaryDemand' = boundaryDemand, boundaryCancelled' = boundaryCancelled, currentLimit' = currentLimit,
    resumePending' = resumePending, deliveredCount' = deliveredCount, timerFires' = timerFires, aborted' = aborted, postStopCount' = postStopCount,
  }

  // A TimerTick turn fires the due timer first and charges it like an AsyncInput turn; when it
  // runs out of budget, the Resume it posts skips timers (resume_fire_timers = !fire_timers).
  action deliverTimerTick = {
    val budget = if (resumePending) currentLimit else SYNC_LIMIT
    val res = driveTurn(budget, true, timerDue, asyncPending, boundaryDemand, boundaryCancelled, pendingEvents, deliveredCount, timerFires, false)
    all {
      keepCancelState,
      driverState == "Running", timerDue, driverState' = driverState, boundaryCancelled' = boundaryCancelled,
      aborted' = aborted, postStopCount' = postStopCount, lastAction' = "deliverTimerTick",
      shortCircuit' = shortCircuit, starvedDueTimer' = starvedDueTimer,
      timerArmed' = if (res.timerFired) false else timerArmed,
      timerDue' = (timerDue and not(res.timerFired)),
      timerFires' = res.tFires,
      wakeScheduled' = if (budget > 0) false else wakeScheduled,
      asyncPending' = res.aPending,
      boundaryDemand' = res.bDemand,
      currentLimit' = res.rem,
      pendingEvents' = res.pEvents,
      resumePending' = (resumePending or res.resumePending),
      resumeFireTimers' = if (not(resumePending) and res.resumePending) false else resumeFireTimers,
      deliveredCount' = res.delivered,
    }
  }


  action boundaryRequest = all {
    keepCancelState,
    driverState == "Running", shortCircuit == 0, not(boundaryCancelled), boundaryDemand < 2, boundaryDemand' = boundaryDemand + 1, pendingEvents' = pendingEvents, lastAction' = "boundaryRequest", shortCircuit' = shortCircuit, resumeFireTimers' = resumeFireTimers, starvedDueTimer' = starvedDueTimer,
    driverState' = driverState, asyncPending' = asyncPending, wakeScheduled' = wakeScheduled, timerArmed' = timerArmed, timerDue' = timerDue,
    boundaryCancelled' = boundaryCancelled, currentLimit' = currentLimit, resumePending' = resumePending,
    deliveredCount' = deliveredCount, timerFires' = timerFires, aborted' = aborted, postStopCount' = postStopCount,
  }

  action boundaryCancel = all {
    cancelWakePending' = (resumePending and pendingEvents > 0 and not(wakeScheduled)),
    cancelOutReady' = false,
    driverState == "Running", not(boundaryCancelled), boundaryDemand' = 0, boundaryCancelled' = true, pendingEvents' = pendingEvents, lastAction' = "boundaryCancel", shortCircuit' = shortCircuit, resumeFireTimers' = resumeFireTimers, starvedDueTimer' = starvedDueTimer,
    driverState' = driverState, asyncPending' = asyncPending, wakeScheduled' = wakeScheduled, timerArmed' = timerArmed, timerDue' = timerDue,
    currentLimit' = currentLimit, resumePending' = resumePending, deliveredCount' = deliveredCount, timerFires' = timerFires, aborted' = aborted, postStopCount' = postStopCount,
  }

  action enqueueShortCircuit = all {
    keepCancelState,
    driverState == "Created", shortCircuit < 5, shortCircuit' = shortCircuit + 1, pendingEvents' = pendingEvents, lastAction' = "enqueueShortCircuit",
    driverState' = driverState, asyncPending' = asyncPending, wakeScheduled' = wakeScheduled, timerArmed' = timerArmed, timerDue' = timerDue,
    boundaryDemand' = boundaryDemand, boundaryCancelled' = boundaryCancelled, currentLimit' = currentLimit, resumePending' = resumePending,
    deliveredCount' = deliveredCount, timerFires' = timerFires, aborted' = aborted, postStopCount' = postStopCount,
    resumeFireTimers' = resumeFireTimers, starvedDueTimer' = starvedDueTimer,
  }

  // A Resume turn alternates between firing due timers and not, so neither starves the other (#356).
  action resumeTimers(fires: bool): bool = all {
    timerArmed' = if (fires) false else timerArmed,
    timerDue' = (timerDue and not(fires)),
    timerFires' = if (fires and timerFires < 2) timerFires + 1 else timerFires,
    starvedDueTimer' = (resumeFireTimers and timerDue and not(fires)),
  }

  // This graph has one downstream cancellation. Its callback stays queued until the
  // connection closes and the driver stops. Source callbacks are counted separately.
  val cancelQueued = driverState == "Running" and boundaryCancelled and shortCircuit == 0

  // A Resume turn without a backlog restarts the budget and drives the shells, firing due timers
  // only on a timer turn, and charges per event like the other turns (#355).
  action resumeShells = {
    val res = driveTurn(SYNC_LIMIT, resumeFireTimers, timerDue, asyncPending, boundaryDemand, boundaryCancelled, pendingEvents, deliveredCount, timerFires, cancelOutReady)
    // Clearing AsyncInputQueue's coalescing bit cannot retract a posted message.
    val cancelWake = cancelWakePending
    val again = res.resumePending or cancelWake
    all {
      cancelWakePending' = cancelWake,
      cancelOutReady' = (cancelQueued and pendingEvents > 0 and res.pEvents == 0 and res.aPending > 0),
      resumeTimers(res.timerFired), shortCircuit' = shortCircuit,
      wakeScheduled' = cancelWake,
      asyncPending' = res.aPending,
      boundaryDemand' = res.bDemand,
      currentLimit' = res.rem,
      pendingEvents' = res.pEvents,
      resumePending' = again,
      resumeFireTimers' = if (again) not(resumeFireTimers) else true,
      deliveredCount' = res.delivered,
    }
  }


  // A timer turn fires due timers before the short-circuit backlog spends the budget of 2 (#511).
  action resumeShortCircuit = {
    val timersFirst = resumeFireTimers and timerDue
    val drained = if (timersFirst or shortCircuit < 2) 1 else 2
    all {
      keepCancelState,
      resumeTimers(timersFirst), shortCircuit' = shortCircuit - drained,
      currentLimit' = if (timersFirst) 0 else 2 - drained,
      resumePending' = (shortCircuit - drained > 0),
      resumeFireTimers' = if (shortCircuit - drained > 0) not(resumeFireTimers) else true,
      asyncPending' = asyncPending, wakeScheduled' = wakeScheduled, boundaryDemand' = boundaryDemand, deliveredCount' = deliveredCount,
      pendingEvents' = pendingEvents,
    }
  }

  // In the replay graph, the boundary hook runs as AsyncInput (ActorGraphInterpreter.scala:633-644).
  // Native Cancel is a SimpleBoundaryEvent (:73-78,350-355) and has no such callback cost.
  // Cancel reuses a queued pull or enqueues one event if the pull already ran
  // (GraphInterpreter.scala:920-934,651-673). Both paths cost one callback and one event.
  action resumeCancellation = all {
    cancelWakePending' = false, cancelOutReady' = false,
    driverState' = "Stopped", postStopCount' = postStopCount + 1,
    currentLimit' = SYNC_LIMIT - 2, pendingEvents' = 0,
    asyncPending' = 0, wakeScheduled' = false, timerArmed' = false, timerDue' = false,
    timerFires' = timerFires, boundaryDemand' = 0, deliveredCount' = deliveredCount,
    resumePending' = false, shortCircuit' = 0, resumeFireTimers' = true, starvedDueTimer' = starvedDueTimer,
  }

  action handleResume = all {
    driverState == "Running", resumePending,
    // The cancellation wake is ahead of a newly scheduled Resume.
    not(cancelWakePending and wakeScheduled),
    boundaryCancelled' = boundaryCancelled, aborted' = aborted, lastAction' = "handleResume",
    if (cancelQueued and asyncPending == 0 and not(resumeFireTimers and timerDue))
      resumeCancellation
    else all {
      driverState' = driverState, postStopCount' = postStopCount,
      if (shortCircuit > 0) resumeShortCircuit else resumeShells,
    },
  }

  action completeGraph = all {
    cancelWakePending' = false, cancelOutReady' = false,
    driverState == "Running", asyncPending == 0, pendingEvents == 0, not(timerArmed), not(resumePending),
    driverState' = "Stopped", asyncPending' = 0, wakeScheduled' = false, timerArmed' = false, timerDue' = false,
    boundaryDemand' = boundaryDemand, boundaryCancelled' = boundaryCancelled, currentLimit' = currentLimit,
    pendingEvents' = 0, resumePending' = false, deliveredCount' = deliveredCount, timerFires' = timerFires, aborted' = false, postStopCount' = postStopCount + 1, lastAction' = "completeGraph",
    shortCircuit' = 0, resumeFireTimers' = true, starvedDueTimer' = starvedDueTimer,
  }

  action abortDriver = all {
    cancelWakePending' = false, cancelOutReady' = false,
    driverState == "Running", driverState' = "Stopped", asyncPending' = 0, wakeScheduled' = false, timerArmed' = false, timerDue' = false,
    boundaryDemand' = 0, boundaryCancelled' = boundaryCancelled, currentLimit' = currentLimit,
    pendingEvents' = 0, resumePending' = false, deliveredCount' = deliveredCount, timerFires' = timerFires, aborted' = true, postStopCount' = postStopCount + 1, lastAction' = "abortDriver",
    shortCircuit' = 0, resumeFireTimers' = true, starvedDueTimer' = starvedDueTimer,
  }

  // Given a fresh host, refuse an untimed delay or an island the supervisor cannot own.
  // With a clock, upstream must stay open until the delayed callback runs (GraphStage.scala:777-785).
  action hostIsland(label: str, hasClock: bool, ownsIsland: bool): bool = all {
    cancelWakePending' = false, cancelOutReady' = false,
    lastAction == "init", lastAction' = label,
    driverState' = if (hasClock and ownsIsland) "PendingCancel" else "Refused",
    boundaryCancelled' = false, postStopCount' = 0,
    asyncPending' = 0, wakeScheduled' = false, timerArmed' = false, timerDue' = false,
    boundaryDemand' = 0, currentLimit' = SYNC_LIMIT, pendingEvents' = 0, resumePending' = false, deliveredCount' = 0,
    timerFires' = 0, aborted' = false, shortCircuit' = 0, resumeFireTimers' = true, starvedDueTimer' = false,
  }

  action startAfterDelay = hostIsland("startAfterDelay", true, true)
  action missingClock = hostIsland("missingClock", false, true)
  action ownershipRefused = hostIsland("ownershipRefused", true, false)

  action delayElapsed = all {
    keepCancelState,
    driverState == "PendingCancel", lastAction' = "delayElapsed",
    driverState' = "Stopped", boundaryCancelled' = true, postStopCount' = postStopCount + 1,
    asyncPending' = asyncPending, wakeScheduled' = wakeScheduled, timerArmed' = timerArmed, timerDue' = timerDue,
    boundaryDemand' = boundaryDemand, currentLimit' = currentLimit, pendingEvents' = pendingEvents, resumePending' = resumePending,
    deliveredCount' = deliveredCount, timerFires' = timerFires, aborted' = aborted,
    shortCircuit' = shortCircuit, resumeFireTimers' = resumeFireTimers, starvedDueTimer' = starvedDueTimer,
  }

  action idle = all {
    keepCancelState,
    (driverState == "Stopped" or driverState == "Refused"), driverState' = driverState, asyncPending' = asyncPending, wakeScheduled' = wakeScheduled,
    timerArmed' = timerArmed, timerDue' = timerDue, boundaryDemand' = boundaryDemand, boundaryCancelled' = boundaryCancelled,
    currentLimit' = currentLimit, resumePending' = resumePending, deliveredCount' = deliveredCount, timerFires' = timerFires,
    aborted' = aborted, postStopCount' = postStopCount, pendingEvents' = pendingEvents, lastAction' = "idle", shortCircuit' = shortCircuit, resumeFireTimers' = resumeFireTimers, starvedDueTimer' = starvedDueTimer,
  }

  action step = any {
    startAfterDelay, missingClock, ownershipRefused, delayElapsed,
    enqueueShortCircuit, startDriver, enqueueAsyncInput, deliverAsyncWake, scheduleStageTimer, clockAdvanceDue,
    deliverTimerTick, boundaryRequest, boundaryCancel, handleResume, completeGraph, abortDriver, idle,
  }

  val noLostAsyncWake = (driverState == "Running" and asyncPending > 0) implies (wakeScheduled or resumePending)
  val suspendedRequiresResume = (driverState == "Running" and pendingEvents > 0) implies resumePending
  // A pending Resume follows a spent budget, except the backlog queued before the actor started.
  val resumeOnlyWhenBudgetExhausted = resumePending implies (driverState == "Running" and (currentLimit == 0 or shortCircuit > 0))
  val budgetBounded = currentLimit >= 0 and currentLimit <= SYNC_LIMIT
  val postStopAtMostOnce = postStopCount <= 1
  val stoppedClearsDriverState = driverState == "Stopped" implies (not(wakeScheduled) and not(timerArmed) and not(resumePending) and pendingEvents == 0)
  val abruptStopRunsPostStop = aborted implies (driverState == "Stopped" and postStopCount == 1)
  val cancelledHasZeroDemand = boundaryCancelled implies boundaryDemand == 0
  val timerDueRequiresArmed = timerDue implies timerArmed
  val noStarvedTimerOnResume = not(starvedDueTimer)
  val delayPending = lastAction == "startAfterDelay" implies
    (driverState == "PendingCancel" and not(boundaryCancelled) and postStopCount == 0)
  val delayDelivered = lastAction == "delayElapsed" implies
    (driverState == "Stopped" and boundaryCancelled and postStopCount == 1)
  val admissionFailed = (lastAction == "missingClock" or lastAction == "ownershipRefused") implies driverState == "Refused"
  val completionStopsActor = lastAction == "completeGraph" implies driverState == "Stopped"
  val invariant = all { delayPending, delayDelivered, admissionFailed, completionStopsActor, noLostAsyncWake, suspendedRequiresResume, resumeOnlyWhenBudgetExhausted, budgetBounded, postStopAtMostOnce, stoppedClearsDriverState, abruptStopRunsPostStop, cancelledHasZeroDemand, timerDueRequiresArmed, noStarvedTimerOnResume }

  run afterDelayTest = init.then(startAfterDelay).then(delayElapsed).expect(delayDelivered)
  run missingClockTest = init.then(missingClock).expect(admissionFailed)
  run ownershipRefusedTest = init.then(ownershipRefused).expect(admissionFailed)
  run asyncCallbackAutoProgressTest = init.then(startDriver).then(boundaryRequest).then(enqueueAsyncInput).then(deliverAsyncWake).then(completeGraph).expect(driverState == "Stopped" and deliveredCount == 1 and currentLimit == 0 and postStopCount == 1 and not(aborted))
  run stageTimerAutoFireTest = init.then(startDriver).then(scheduleStageTimer).then(clockAdvanceDue).then(deliverTimerTick).then(completeGraph).expect(driverState == "Stopped" and timerFires == 1 and currentLimit == 1 and not(timerArmed) and postStopCount == 1)
  run boundaryDemandAndCancelTest = init.then(startDriver).then(boundaryRequest).then(boundaryCancel).then(completeGraph).expect(driverState == "Stopped" and boundaryCancelled and boundaryDemand == 0 and postStopCount == 1)
  run syncLimitResumeTest = init.then(startDriver).then(boundaryRequest).then(enqueueAsyncInput).then(enqueueAsyncInput).then(deliverAsyncWake).then(handleResume).then(completeGraph).expect(driverState == "Stopped" and deliveredCount == 1 and currentLimit == 1 and asyncPending == 0 and not(resumePending))
  run timerSyncLimitResumeTest = init.then(startDriver).then(boundaryRequest).then(boundaryRequest).then(scheduleStageTimer).then(clockAdvanceDue).then(deliverTimerTick).then(handleResume).then(completeGraph).expect(driverState == "Stopped" and timerFires == 1 and deliveredCount == 1 and currentLimit == 1 and pendingEvents == 0 and not(resumePending) and postStopCount == 1)
  run cancelQueuedPullTest = init.then(startDriver).then(boundaryRequest).then(boundaryRequest)
    .then(scheduleStageTimer).then(clockAdvanceDue).then(deliverTimerTick)
    .then(boundaryCancel).expect(pendingEvents == 1 and resumePending)
    .then(handleResume).expect(driverState == "Stopped" and postStopCount == 1 and pendingEvents == 0 and currentLimit == 0)
  run cancelAsyncPullTest = init.then(startDriver).then(boundaryRequest).then(boundaryRequest)
    .then(enqueueAsyncInput).then(deliverAsyncWake)
    .then(boundaryCancel).expect(pendingEvents == 1 and resumePending)
    .then(handleResume).expect(driverState == "Stopped" and postStopCount == 1 and pendingEvents == 0 and currentLimit == 0)
  run cancelBehindSourceTest = init.then(startDriver).then(boundaryRequest).then(boundaryRequest)
    .then(enqueueAsyncInput).then(enqueueAsyncInput).then(deliverAsyncWake)
    .then(boundaryCancel).expect(asyncPending == 1 and pendingEvents == 1 and resumePending)
    .then(handleResume).expect(asyncPending == 0 and pendingEvents == 0 and currentLimit == 0 and resumePending and wakeScheduled)
    .then(deliverAsyncWake).expect(currentLimit == 0 and resumePending and postStopCount == 0)
    .then(handleResume).expect(driverState == "Stopped" and currentLimit == 0 and not(resumePending) and postStopCount == 1)
  run cancelBehindSourceWithTimerTest = init.then(startDriver).then(scheduleStageTimer)
    .then(boundaryRequest).then(boundaryRequest).then(enqueueAsyncInput).then(enqueueAsyncInput)
    .then(deliverAsyncWake).then(boundaryCancel).then(clockAdvanceDue)
    .then(handleResume).expect(timerFires == 1 and asyncPending == 1 and pendingEvents == 0 and currentLimit == 0 and resumePending and wakeScheduled)
    .then(deliverAsyncWake).expect(not(wakeScheduled) and asyncPending == 1 and currentLimit == 0 and resumePending)
    .then(handleResume).expect(not(wakeScheduled) and asyncPending == 0 and pendingEvents == 1 and currentLimit == 0 and resumePending)
    .then(handleResume).expect(driverState == "Stopped" and deliveredCount == 1 and postStopCount == 1 and not(resumePending))
  run timerDueFiresOnResumeTest = init.then(startDriver).then(scheduleStageTimer).then(boundaryRequest).then(enqueueAsyncInput).then(enqueueAsyncInput).then(deliverAsyncWake).then(clockAdvanceDue).then(handleResume).then(completeGraph).expect(driverState == "Stopped" and timerFires == 1 and deliveredCount == 1 and currentLimit == 0 and asyncPending == 0 and not(timerArmed) and not(resumePending) and postStopCount == 1)
  run shortCircuitTimerOnResumeTest = init.then(scheduleStageTimer).then(enqueueShortCircuit).then(enqueueShortCircuit).then(enqueueShortCircuit).then(enqueueShortCircuit).then(enqueueShortCircuit).then(startDriver).then(clockAdvanceDue).then(handleResume).then(handleResume).then(handleResume).then(completeGraph).expect(driverState == "Stopped" and timerFires == 1 and shortCircuit == 0 and not(timerArmed) and not(resumePending) and not(starvedDueTimer) and postStopCount == 1)
  run abruptShutdownAbortsLiveGraphTest = init.then(startDriver).then(scheduleStageTimer).then(abortDriver).expect(driverState == "Stopped" and aborted and postStopCount == 1 and not(timerArmed))
}

// Refine the synchronous boundary and shell callbacks hidden by the hosted driver turns.
// The subscriber can reenter request before the materializer installs either hook.
// post_stop schedules a timer before the shell returns, without waiting for Drop.
module driver_lifecycle_replay {
  var cancelled: bool
  var errors: int
  var hooksInstalled: bool
  var notifications: int
  var stopping: bool
  var aborted: bool
  var queued: int
  var stopped: bool

  action init = all {
    cancelled' = false, errors' = 0, hooksInstalled' = false, notifications' = 0,
    stopping' = false, aborted' = false, queued' = 0, stopped' = false,
  }

  action keepShell = all {
    stopping' = stopping, aborted' = aborted, queued' = queued, stopped' = stopped,
  }
  action keepBoundary = all {
    cancelled' = cancelled, errors' = errors, hooksInstalled' = hooksInstalled, notifications' = notifications,
  }

  action requestZeroOnSubscribe = all {
    not(hooksInstalled), not(cancelled), not(stopping), not(stopped),
    cancelled' = true, errors' = errors + 1, hooksInstalled' = false, notifications' = notifications, keepShell,
  }
  action installHooks = all {
    cancelled, not(hooksInstalled), hooksInstalled' = true, cancelled' = cancelled, errors' = errors,
    notifications' = if (cancelled) notifications + 1 else notifications, keepShell,
  }

  action postStop(abort: bool): bool = all {
    not(cancelled), not(stopping), not(stopped), keepBoundary,
    stopping' = true, aborted' = abort, queued' = queued + 1, stopped' = false,
  }
  action shutdown = all {
    stopping, keepBoundary, stopping' = false, aborted' = aborted, stopped' = true,
    queued' = 0,
  }

  action step = any {
    requestZeroOnSubscribe, installHooks, postStop(false), postStop(true), shutdown,
    all { hooksInstalled or stopped, keepBoundary, keepShell },
  }
  val lateCancelDelivered = (hooksInstalled and cancelled) implies notifications == 1
  val noTimerAfterShutdown = stopped implies queued == 0
  val invariant = lateCancelDelivered and noTimerAfterShutdown

  run lateCancelTest = init.then(requestZeroOnSubscribe).then(installHooks)
    .expect(errors == 1 and cancelled and hooksInstalled and lateCancelDelivered)
  run completeTimerTest = init.then(postStop(false)).then(shutdown)
    .expect(stopped and not(aborted) and noTimerAfterShutdown)
  run abortTimerTest = init.then(postStop(true)).then(shutdown)
    .expect(stopped and aborted and noTimerAfterShutdown)
}
