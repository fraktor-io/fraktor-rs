// SPDX-License-Identifier: Apache-2.0
// Clean-room Quint spec of the ActorGraphInterpreter runtime driver
// (Pekko v2.0.0: ActorGraphInterpreter.scala:944-1082, PhasedFusingActorMaterializer.scala:475-596,829-875).
module actor_graph_interpreter_driver {
  var driverState: str
  var asyncPending: int
  var wakeScheduled: bool
  var timerArmed: bool
  var timerDue: bool
  var boundaryDemand: int
  var boundaryCancelled: bool
  var currentLimit: int
  var resumePending: bool
  var deliveredCount: int
  var timerFires: int
  var aborted: bool
  var postStopCount: int
  var lastAction: str
  var shortCircuit: int
  var resumeFireTimers: bool
  var starvedDueTimer: bool

  action init = all {
    driverState' = "Created", asyncPending' = 0, wakeScheduled' = false, timerArmed' = false, timerDue' = false,
    boundaryDemand' = 0, boundaryCancelled' = false, currentLimit' = 2, resumePending' = false,
    deliveredCount' = 0, timerFires' = 0, aborted' = false, postStopCount' = 0, lastAction' = "init",
    shortCircuit' = 0, resumeFireTimers' = true, starvedDueTimer' = false,
  }

  action startDriver = all {
    driverState == "Created", driverState' = "Running", currentLimit' = 2, lastAction' = "startDriver",
    resumePending' = (shortCircuit > 0), resumeFireTimers' = not(shortCircuit > 0),
    shortCircuit' = shortCircuit, starvedDueTimer' = starvedDueTimer,
    asyncPending' = asyncPending, wakeScheduled' = wakeScheduled, timerArmed' = timerArmed, timerDue' = timerDue,
    boundaryDemand' = boundaryDemand, boundaryCancelled' = boundaryCancelled, deliveredCount' = deliveredCount,
    timerFires' = timerFires, aborted' = aborted, postStopCount' = postStopCount,
  }

  action enqueueAsyncInput = all {
    driverState == "Running", shortCircuit == 0, asyncPending < 2,
    asyncPending' = asyncPending + 1,
    wakeScheduled' = true,
    lastAction' = "enqueueAsyncInput", shortCircuit' = shortCircuit, resumeFireTimers' = resumeFireTimers, starvedDueTimer' = starvedDueTimer, driverState' = driverState, timerArmed' = timerArmed, timerDue' = timerDue,
    boundaryDemand' = boundaryDemand, boundaryCancelled' = boundaryCancelled, currentLimit' = currentLimit,
    resumePending' = resumePending, deliveredCount' = deliveredCount, timerFires' = timerFires, aborted' = aborted, postStopCount' = postStopCount,
  }

  action deliverAsyncWake = all {
    driverState == "Running", wakeScheduled, driverState' = driverState, timerArmed' = timerArmed, timerDue' = timerDue,
    boundaryCancelled' = boundaryCancelled, timerFires' = timerFires, aborted' = aborted, postStopCount' = postStopCount, lastAction' = "deliverAsyncWake", shortCircuit' = shortCircuit, resumeFireTimers' = resumeFireTimers, starvedDueTimer' = starvedDueTimer,
    if (asyncPending > 0 and currentLimit > 0) all {
      asyncPending' = asyncPending - 1, currentLimit' = currentLimit - 1,
      wakeScheduled' = (asyncPending - 1 > 0 and currentLimit - 1 > 0),
      resumePending' = if (currentLimit - 1 == 0 and asyncPending - 1 > 0) true else resumePending,
      boundaryDemand' = if (boundaryDemand > 0 and not(boundaryCancelled)) boundaryDemand - 1 else boundaryDemand,
      deliveredCount' = if (boundaryDemand > 0 and not(boundaryCancelled) and deliveredCount < 2) deliveredCount + 1 else deliveredCount,
    } else all {
      asyncPending' = asyncPending, currentLimit' = currentLimit, wakeScheduled' = false,
      resumePending' = if (asyncPending > 0 and currentLimit == 0) true else resumePending,
      boundaryDemand' = boundaryDemand, deliveredCount' = deliveredCount,
    },
  }

  action scheduleStageTimer = all {
    driverState != "Stopped", not(timerArmed), timerArmed' = true, timerDue' = false, lastAction' = "scheduleStageTimer", shortCircuit' = shortCircuit, resumeFireTimers' = resumeFireTimers, starvedDueTimer' = starvedDueTimer,
    driverState' = driverState, asyncPending' = asyncPending, wakeScheduled' = wakeScheduled, boundaryDemand' = boundaryDemand,
    boundaryCancelled' = boundaryCancelled, currentLimit' = currentLimit, resumePending' = resumePending,
    deliveredCount' = deliveredCount, timerFires' = timerFires, aborted' = aborted, postStopCount' = postStopCount,
  }

  action clockAdvanceDue = all {
    driverState == "Running", timerArmed, not(timerDue), timerDue' = true, lastAction' = "clockAdvanceDue", shortCircuit' = shortCircuit, resumeFireTimers' = resumeFireTimers, starvedDueTimer' = starvedDueTimer,
    driverState' = driverState, asyncPending' = asyncPending, wakeScheduled' = wakeScheduled, timerArmed' = timerArmed,
    boundaryDemand' = boundaryDemand, boundaryCancelled' = boundaryCancelled, currentLimit' = currentLimit,
    resumePending' = resumePending, deliveredCount' = deliveredCount, timerFires' = timerFires, aborted' = aborted, postStopCount' = postStopCount,
  }

  action deliverTimerTick = all {
    driverState == "Running", timerDue,
    lastAction' = "deliverTimerTick", shortCircuit' = shortCircuit, resumeFireTimers' = resumeFireTimers, starvedDueTimer' = starvedDueTimer,
    driverState' = driverState, asyncPending' = asyncPending, wakeScheduled' = wakeScheduled, boundaryDemand' = boundaryDemand,
    boundaryCancelled' = boundaryCancelled, currentLimit' = currentLimit, resumePending' = resumePending,
    deliveredCount' = deliveredCount, aborted' = aborted, postStopCount' = postStopCount,
    if (not(resumePending)) all {
      timerArmed' = false, timerDue' = false,
      timerFires' = if (timerFires < 2) timerFires + 1 else timerFires,
    } else all {
      timerArmed' = timerArmed, timerDue' = timerDue, timerFires' = timerFires,
    },
  }

  action boundaryRequest = all {
    driverState == "Running", shortCircuit == 0, not(boundaryCancelled), boundaryDemand < 2, boundaryDemand' = boundaryDemand + 1, lastAction' = "boundaryRequest", shortCircuit' = shortCircuit, resumeFireTimers' = resumeFireTimers, starvedDueTimer' = starvedDueTimer,
    driverState' = driverState, asyncPending' = asyncPending, wakeScheduled' = wakeScheduled, timerArmed' = timerArmed, timerDue' = timerDue,
    boundaryCancelled' = boundaryCancelled, currentLimit' = currentLimit, resumePending' = resumePending,
    deliveredCount' = deliveredCount, timerFires' = timerFires, aborted' = aborted, postStopCount' = postStopCount,
  }

  action boundaryCancel = all {
    driverState == "Running", not(boundaryCancelled), boundaryDemand' = 0, boundaryCancelled' = true, lastAction' = "boundaryCancel", shortCircuit' = shortCircuit, resumeFireTimers' = resumeFireTimers, starvedDueTimer' = starvedDueTimer,
    driverState' = driverState, asyncPending' = asyncPending, wakeScheduled' = wakeScheduled, timerArmed' = timerArmed, timerDue' = timerDue,
    currentLimit' = currentLimit, resumePending' = resumePending, deliveredCount' = deliveredCount, timerFires' = timerFires, aborted' = aborted, postStopCount' = postStopCount,
  }

  action enqueueShortCircuit = all {
    driverState == "Created", shortCircuit < 5, shortCircuit' = shortCircuit + 1, lastAction' = "enqueueShortCircuit",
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

  action resumeShells = all {
    resumeTimers(resumeFireTimers and timerDue), shortCircuit' = shortCircuit,
    if (resumeFireTimers and timerDue) (
      if (asyncPending > 0) all {
        asyncPending' = asyncPending - 1, currentLimit' = 0, wakeScheduled' = false,
        resumePending' = (asyncPending - 1 > 0), resumeFireTimers' = not(asyncPending - 1 > 0),
        boundaryDemand' = if (boundaryDemand > 0 and not(boundaryCancelled)) boundaryDemand - 1 else boundaryDemand,
        deliveredCount' = if (boundaryDemand > 0 and not(boundaryCancelled) and deliveredCount < 2) deliveredCount + 1 else deliveredCount,
      } else all {
        asyncPending' = asyncPending, currentLimit' = 1, wakeScheduled' = wakeScheduled, resumePending' = false, resumeFireTimers' = true,
        boundaryDemand' = boundaryDemand, deliveredCount' = deliveredCount,
      }
    ) else (
      if (asyncPending > 0) all {
        asyncPending' = asyncPending - 1, currentLimit' = 1, wakeScheduled' = (asyncPending - 1 > 0), resumePending' = false, resumeFireTimers' = true,
        boundaryDemand' = if (boundaryDemand > 0 and not(boundaryCancelled)) boundaryDemand - 1 else boundaryDemand,
        deliveredCount' = if (boundaryDemand > 0 and not(boundaryCancelled) and deliveredCount < 2) deliveredCount + 1 else deliveredCount,
      } else all {
        asyncPending' = asyncPending, currentLimit' = 2, wakeScheduled' = wakeScheduled, resumePending' = false, resumeFireTimers' = true,
        boundaryDemand' = boundaryDemand, deliveredCount' = deliveredCount,
      }
    ),
  }

  // A timer turn fires due timers before the short-circuit backlog spends the budget of 2 (#511).
  action resumeShortCircuit = {
    val timersFirst = resumeFireTimers and timerDue
    val drained = if (timersFirst or shortCircuit < 2) 1 else 2
    all {
      resumeTimers(timersFirst), shortCircuit' = shortCircuit - drained,
      currentLimit' = if (timersFirst) 0 else 2 - drained,
      resumePending' = (shortCircuit - drained > 0),
      resumeFireTimers' = if (shortCircuit - drained > 0) not(resumeFireTimers) else true,
      asyncPending' = asyncPending, wakeScheduled' = wakeScheduled, boundaryDemand' = boundaryDemand, deliveredCount' = deliveredCount,
    }
  }

  action handleResume = all {
    driverState == "Running", resumePending, driverState' = driverState,
    boundaryCancelled' = boundaryCancelled, aborted' = aborted, postStopCount' = postStopCount, lastAction' = "handleResume",
    if (shortCircuit > 0) resumeShortCircuit else resumeShells,
  }

  action completeGraph = all {
    driverState == "Running", asyncPending == 0, not(timerArmed), not(resumePending),
    driverState' = "Stopped", asyncPending' = 0, wakeScheduled' = false, timerArmed' = false, timerDue' = false,
    boundaryDemand' = boundaryDemand, boundaryCancelled' = boundaryCancelled, currentLimit' = currentLimit,
    resumePending' = false, deliveredCount' = deliveredCount, timerFires' = timerFires, aborted' = false, postStopCount' = postStopCount + 1, lastAction' = "completeGraph",
    shortCircuit' = 0, resumeFireTimers' = true, starvedDueTimer' = starvedDueTimer,
  }

  action abortDriver = all {
    driverState == "Running", driverState' = "Stopped", asyncPending' = 0, wakeScheduled' = false, timerArmed' = false, timerDue' = false,
    boundaryDemand' = 0, boundaryCancelled' = boundaryCancelled, currentLimit' = currentLimit,
    resumePending' = false, deliveredCount' = deliveredCount, timerFires' = timerFires, aborted' = true, postStopCount' = postStopCount + 1, lastAction' = "abortDriver",
    shortCircuit' = 0, resumeFireTimers' = true, starvedDueTimer' = starvedDueTimer,
  }

  action idle = all {
    driverState == "Stopped", driverState' = driverState, asyncPending' = asyncPending, wakeScheduled' = wakeScheduled,
    timerArmed' = timerArmed, timerDue' = timerDue, boundaryDemand' = boundaryDemand, boundaryCancelled' = boundaryCancelled,
    currentLimit' = currentLimit, resumePending' = resumePending, deliveredCount' = deliveredCount, timerFires' = timerFires,
    aborted' = aborted, postStopCount' = postStopCount, lastAction' = "idle", shortCircuit' = shortCircuit, resumeFireTimers' = resumeFireTimers, starvedDueTimer' = starvedDueTimer,
  }

  action step = any {
    enqueueShortCircuit, startDriver, enqueueAsyncInput, deliverAsyncWake, scheduleStageTimer, clockAdvanceDue,
    deliverTimerTick, boundaryRequest, boundaryCancel, handleResume, completeGraph, abortDriver, idle,
  }

  val noLostAsyncWake = (driverState == "Running" and asyncPending > 0) implies (wakeScheduled or resumePending)
  val postStopAtMostOnce = postStopCount <= 1
  val stoppedClearsDriverState = driverState == "Stopped" implies (not(wakeScheduled) and not(timerArmed) and not(resumePending))
  val abruptStopRunsPostStop = aborted implies (driverState == "Stopped" and postStopCount == 1)
  val cancelledHasZeroDemand = boundaryCancelled implies boundaryDemand == 0
  val timerDueRequiresArmed = timerDue implies timerArmed
  val noStarvedTimerOnResume = not(starvedDueTimer)
  val invariant = all { noLostAsyncWake, postStopAtMostOnce, stoppedClearsDriverState, abruptStopRunsPostStop, cancelledHasZeroDemand, timerDueRequiresArmed, noStarvedTimerOnResume }

  run asyncCallbackAutoProgressTest = init.then(startDriver).then(boundaryRequest).then(enqueueAsyncInput).then(deliverAsyncWake).then(completeGraph).expect(driverState == "Stopped" and deliveredCount == 1 and postStopCount == 1 and not(aborted))
  run stageTimerAutoFireTest = init.then(startDriver).then(scheduleStageTimer).then(clockAdvanceDue).then(deliverTimerTick).then(completeGraph).expect(driverState == "Stopped" and timerFires == 1 and not(timerArmed) and postStopCount == 1)
  run boundaryDemandAndCancelTest = init.then(startDriver).then(boundaryRequest).then(boundaryCancel).then(completeGraph).expect(driverState == "Stopped" and boundaryCancelled and boundaryDemand == 0 and postStopCount == 1)
  run syncLimitResumeTest = init.then(startDriver).then(boundaryRequest).then(boundaryRequest).then(enqueueAsyncInput).then(deliverAsyncWake).then(enqueueAsyncInput).then(enqueueAsyncInput).then(deliverAsyncWake).then(handleResume).then(completeGraph).expect(driverState == "Stopped" and deliveredCount == 2 and asyncPending == 0 and not(resumePending))
  run timerDueFiresOnResumeTest = init.then(startDriver).then(scheduleStageTimer).then(boundaryRequest).then(boundaryRequest).then(enqueueAsyncInput).then(deliverAsyncWake).then(enqueueAsyncInput).then(enqueueAsyncInput).then(deliverAsyncWake).then(clockAdvanceDue).then(handleResume).then(completeGraph).expect(driverState == "Stopped" and timerFires == 1 and deliveredCount == 2 and asyncPending == 0 and not(timerArmed) and not(resumePending) and postStopCount == 1)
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
