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

  action init = all {
    driverState' = "Created", asyncPending' = 0, wakeScheduled' = false, timerArmed' = false, timerDue' = false,
    boundaryDemand' = 0, boundaryCancelled' = false, currentLimit' = 2, resumePending' = false,
    deliveredCount' = 0, timerFires' = 0, aborted' = false, postStopCount' = 0, lastAction' = "init",
  }

  action startDriver = all {
    driverState == "Created", driverState' = "Running", currentLimit' = 2, resumePending' = false, lastAction' = "startDriver",
    asyncPending' = asyncPending, wakeScheduled' = wakeScheduled, timerArmed' = timerArmed, timerDue' = timerDue,
    boundaryDemand' = boundaryDemand, boundaryCancelled' = boundaryCancelled, deliveredCount' = deliveredCount,
    timerFires' = timerFires, aborted' = aborted, postStopCount' = postStopCount,
  }

  action enqueueAsyncInput = all {
    driverState == "Running", asyncPending < 2,
    asyncPending' = asyncPending + 1,
    wakeScheduled' = true,
    lastAction' = "enqueueAsyncInput", driverState' = driverState, timerArmed' = timerArmed, timerDue' = timerDue,
    boundaryDemand' = boundaryDemand, boundaryCancelled' = boundaryCancelled, currentLimit' = currentLimit,
    resumePending' = resumePending, deliveredCount' = deliveredCount, timerFires' = timerFires, aborted' = aborted, postStopCount' = postStopCount,
  }

  action deliverAsyncWake = all {
    driverState == "Running", wakeScheduled, driverState' = driverState, timerArmed' = timerArmed, timerDue' = timerDue,
    boundaryCancelled' = boundaryCancelled, timerFires' = timerFires, aborted' = aborted, postStopCount' = postStopCount, lastAction' = "deliverAsyncWake",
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
    driverState == "Running", not(timerArmed), timerArmed' = true, timerDue' = false, lastAction' = "scheduleStageTimer",
    driverState' = driverState, asyncPending' = asyncPending, wakeScheduled' = wakeScheduled, boundaryDemand' = boundaryDemand,
    boundaryCancelled' = boundaryCancelled, currentLimit' = currentLimit, resumePending' = resumePending,
    deliveredCount' = deliveredCount, timerFires' = timerFires, aborted' = aborted, postStopCount' = postStopCount,
  }

  action clockAdvanceDue = all {
    driverState == "Running", timerArmed, not(timerDue), timerDue' = true, lastAction' = "clockAdvanceDue",
    driverState' = driverState, asyncPending' = asyncPending, wakeScheduled' = wakeScheduled, timerArmed' = timerArmed,
    boundaryDemand' = boundaryDemand, boundaryCancelled' = boundaryCancelled, currentLimit' = currentLimit,
    resumePending' = resumePending, deliveredCount' = deliveredCount, timerFires' = timerFires, aborted' = aborted, postStopCount' = postStopCount,
  }

  action deliverTimerTick = all {
    driverState == "Running", timerDue,
    lastAction' = "deliverTimerTick",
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
    driverState == "Running", not(boundaryCancelled), boundaryDemand < 2, boundaryDemand' = boundaryDemand + 1, lastAction' = "boundaryRequest",
    driverState' = driverState, asyncPending' = asyncPending, wakeScheduled' = wakeScheduled, timerArmed' = timerArmed, timerDue' = timerDue,
    boundaryCancelled' = boundaryCancelled, currentLimit' = currentLimit, resumePending' = resumePending,
    deliveredCount' = deliveredCount, timerFires' = timerFires, aborted' = aborted, postStopCount' = postStopCount,
  }

  action boundaryCancel = all {
    driverState == "Running", not(boundaryCancelled), boundaryDemand' = 0, boundaryCancelled' = true, lastAction' = "boundaryCancel",
    driverState' = driverState, asyncPending' = asyncPending, wakeScheduled' = wakeScheduled, timerArmed' = timerArmed, timerDue' = timerDue,
    currentLimit' = currentLimit, resumePending' = resumePending, deliveredCount' = deliveredCount, timerFires' = timerFires, aborted' = aborted, postStopCount' = postStopCount,
  }

  action handleResume = all {
    driverState == "Running", resumePending, driverState' = driverState,
    boundaryCancelled' = boundaryCancelled, aborted' = aborted, postStopCount' = postStopCount, lastAction' = "handleResume",
    timerArmed' = if (timerDue) false else timerArmed,
    timerDue' = false,
    timerFires' = if (timerDue and timerFires < 2) timerFires + 1 else timerFires,
    if (timerDue) (
      if (asyncPending > 0) all {
        asyncPending' = asyncPending - 1, currentLimit' = 0, wakeScheduled' = false, resumePending' = (asyncPending - 1 > 0),
        boundaryDemand' = if (boundaryDemand > 0 and not(boundaryCancelled)) boundaryDemand - 1 else boundaryDemand,
        deliveredCount' = if (boundaryDemand > 0 and not(boundaryCancelled) and deliveredCount < 2) deliveredCount + 1 else deliveredCount,
      } else all {
        asyncPending' = asyncPending, currentLimit' = 1, wakeScheduled' = wakeScheduled, resumePending' = false,
        boundaryDemand' = boundaryDemand, deliveredCount' = deliveredCount,
      }
    ) else (
      if (asyncPending > 0) all {
        asyncPending' = asyncPending - 1, currentLimit' = 1, wakeScheduled' = (asyncPending - 1 > 0), resumePending' = false,
        boundaryDemand' = if (boundaryDemand > 0 and not(boundaryCancelled)) boundaryDemand - 1 else boundaryDemand,
        deliveredCount' = if (boundaryDemand > 0 and not(boundaryCancelled) and deliveredCount < 2) deliveredCount + 1 else deliveredCount,
      } else all {
        asyncPending' = asyncPending, currentLimit' = 2, wakeScheduled' = wakeScheduled, resumePending' = false,
        boundaryDemand' = boundaryDemand, deliveredCount' = deliveredCount,
      }
    ),
  }

  action completeGraph = all {
    driverState == "Running", asyncPending == 0, not(timerArmed), not(resumePending),
    driverState' = "Stopped", asyncPending' = 0, wakeScheduled' = false, timerArmed' = false, timerDue' = false,
    boundaryDemand' = boundaryDemand, boundaryCancelled' = boundaryCancelled, currentLimit' = currentLimit,
    resumePending' = false, deliveredCount' = deliveredCount, timerFires' = timerFires, aborted' = false, postStopCount' = postStopCount + 1, lastAction' = "completeGraph",
  }

  action abortDriver = all {
    driverState == "Running", driverState' = "Stopped", asyncPending' = 0, wakeScheduled' = false, timerArmed' = false, timerDue' = false,
    boundaryDemand' = 0, boundaryCancelled' = boundaryCancelled, currentLimit' = currentLimit,
    resumePending' = false, deliveredCount' = deliveredCount, timerFires' = timerFires, aborted' = true, postStopCount' = postStopCount + 1, lastAction' = "abortDriver",
  }

  action idle = all {
    driverState == "Stopped", driverState' = driverState, asyncPending' = asyncPending, wakeScheduled' = wakeScheduled,
    timerArmed' = timerArmed, timerDue' = timerDue, boundaryDemand' = boundaryDemand, boundaryCancelled' = boundaryCancelled,
    currentLimit' = currentLimit, resumePending' = resumePending, deliveredCount' = deliveredCount, timerFires' = timerFires,
    aborted' = aborted, postStopCount' = postStopCount, lastAction' = "idle",
  }

  action step = any {
    startDriver, enqueueAsyncInput, deliverAsyncWake, scheduleStageTimer, clockAdvanceDue,
    deliverTimerTick, boundaryRequest, boundaryCancel, handleResume, completeGraph, abortDriver, idle,
  }

  val noLostAsyncWake = (driverState == "Running" and asyncPending > 0) implies (wakeScheduled or resumePending)
  val postStopAtMostOnce = postStopCount <= 1
  val stoppedClearsDriverState = driverState == "Stopped" implies (not(wakeScheduled) and not(timerArmed) and not(resumePending))
  val abruptStopRunsPostStop = aborted implies (driverState == "Stopped" and postStopCount == 1)
  val cancelledHasZeroDemand = boundaryCancelled implies boundaryDemand == 0
  val timerDueRequiresArmed = timerDue implies timerArmed
  val noStarvedTimerOnResume = (lastAction == "handleResume") implies not(timerDue)
  val invariant = all { noLostAsyncWake, postStopAtMostOnce, stoppedClearsDriverState, abruptStopRunsPostStop, cancelledHasZeroDemand, timerDueRequiresArmed, noStarvedTimerOnResume }

  run asyncCallbackAutoProgressTest = init.then(startDriver).then(boundaryRequest).then(enqueueAsyncInput).then(deliverAsyncWake).then(completeGraph).expect(driverState == "Stopped" and deliveredCount == 1 and postStopCount == 1 and not(aborted))
  run stageTimerAutoFireTest = init.then(startDriver).then(scheduleStageTimer).then(clockAdvanceDue).then(deliverTimerTick).then(completeGraph).expect(driverState == "Stopped" and timerFires == 1 and not(timerArmed) and postStopCount == 1)
  run boundaryDemandAndCancelTest = init.then(startDriver).then(boundaryRequest).then(boundaryCancel).then(completeGraph).expect(driverState == "Stopped" and boundaryCancelled and boundaryDemand == 0 and postStopCount == 1)
  run syncLimitResumeTest = init.then(startDriver).then(boundaryRequest).then(boundaryRequest).then(enqueueAsyncInput).then(deliverAsyncWake).then(enqueueAsyncInput).then(enqueueAsyncInput).then(deliverAsyncWake).then(handleResume).then(completeGraph).expect(driverState == "Stopped" and deliveredCount == 2 and asyncPending == 0 and not(resumePending))
  run timerDueFiresOnResumeTest = init.then(startDriver).then(scheduleStageTimer).then(boundaryRequest).then(boundaryRequest).then(enqueueAsyncInput).then(deliverAsyncWake).then(enqueueAsyncInput).then(enqueueAsyncInput).then(deliverAsyncWake).then(clockAdvanceDue).then(handleResume).then(completeGraph).expect(driverState == "Stopped" and timerFires == 1 and deliveredCount == 2 and asyncPending == 0 and not(timerArmed) and not(resumePending) and postStopCount == 1)
  run abruptShutdownAbortsLiveGraphTest = init.then(startDriver).then(scheduleStageTimer).then(abortDriver).expect(driverState == "Stopped" and aborted and postStopCount == 1 and not(timerArmed))
}
