// SPDX-License-Identifier: Apache-2.0
// spec-kind: impl
//
// Copyright (c) 2026 fraktor-rs contributors
//
// Clean-room model of who drives the ordinary end of a system whose actors
// run on a pool (#2317, #2336, #2337).
//
// A request to end the system (`begin_termination`) only records the end; a
// settle (`settle_after_run`) of some context drives it, one context at a
// time (`SystemLifecycle::begin_terminating`). A pool thread settles after
// each run of an actor (`Executor::run_pooled_ticket`). Thread 1 is the
// caller, threads 2 and 3 the pool's; a pool thread busy driving the end or
// the termination callbacks takes no other work.
//
// The stage the model follows is the hooks: the drive asks a hook to run,
// and the stage is complete once the hook's answer (`TerminationHookDone`)
// reaches `/system`. The model sends the answer over the boundary, as a
// caller's own transport does; the library's own hooks hand it to the pool at
// once (`deliver_on_pool`, #2395, `pooled_boundary_delivery.qnt`).
//
// These hand-offs must not lose the drive:
// - The request wakes the pool: with a pool, `begin_termination` hands it an
//   internal task (`dropWake` leaves it out).
// - A pool thread settles once it has drained the internal tasks, as after a
//   run of an actor, so the end a coordinated shutdown task requested is
//   driven on (`dropDrainSettle` leaves it out, #2317).
// - A settle another context gives up while the end is driven is owed to the
//   driver, which settles once more when it lets go
//   (`SystemLifecycle::owe_drive` / `finish_drive`; `dropOwed` leaves it out).
// - A pool thread hands the envelopes waiting at the boundary to the pool
//   once the end is requested, so the hook's answer is delivered without a
//   caller (`hand_boundary_to_pool`, #2337; `dropBoundaryDrain` leaves it
//   out).
// - A settle given up while the termination callbacks are driven is owed to
//   their drive (`SystemLifecycle::owe_callbacks` / `finish_callbacks`,
//   #2336; `dropCallbacksOwed` leaves it out). When the end is driven the
//   debt goes to that drive, also when the callbacks ran nested in it
//   (`callbacksOwedFiltered` passes it only to another context's drive, as
//   `owe_drive` would).
//   A settle of the callbacks' driver itself, from a call nested in a
//   callback, is not owed: a callback never moves the end on (#707,
//   `termination_callback_end.qnt`), so `settle` is not enabled for the
//   context that drives the callbacks.
//
// Pekko v2.0.0 completes `terminate` on its dispatcher threads without a
// caller driving it (`ActorSystem.scala:1120-1148`, `finalTerminate`
// `:1143-1148`). The invariant states that property: a requested end is
// never left with nobody to drive it. How the end begins with the stop of a
// guardian is in `guardian_stop.qnt`.
//
// Deliberate differences:
//
// - In Pekko each guardian has a mailbox and does its part of the end in its
//   own run (`ActorRefProvider.scala:345-377`). Here a guardian has none
//   (#2446), so one thread at a time drives all stages.

module termination_drive_handoff {
  var mode: str
  // Whether the end has been requested.
  var endRequested: bool
  // Whether the coordinated shutdown's internal task waits for the pool.
  var shutdownTask: bool
  // Whether an internal task handed to the pool waits to be drained.
  var poolTicket: bool
  // The context that drives the end (0: none).
  var driver: int
  // Whether a drive has entered the stage, and so asked the hook to run.
  var entered: bool
  // Whether the driver has checked the stage in this drive and found it incomplete.
  var checked: bool
  // Whether another context gave up a settle while the end was driven.
  var owed: bool
  // Whether a pool thread is in the hook's run, and which.
  var runActive: bool
  var runner: int
  var runStarted: bool
  // Whether `/system` has the hook's answer.
  var stageComplete: bool
  // Whether the hook's answer waits at the boundary, which no pool thread polls.
  var boundaryReply: bool
  // Whether the hook's answer waits for a pool thread to deliver it.
  var replyTicket: bool
  // The context that drives the termination callbacks (0: none).
  var cbDriver: int
  // Whether a drive of the callbacks has begun (once, to bound the model).
  var cbStarted: bool
  // Whether a settle was given up while the callbacks were driven.
  var cbOwed: bool
  // Whether each context still has to settle the system.
  var settle1: bool
  var settle2: bool
  var settle3: bool
  // Whether the end has moved past the stage.
  var advanced: bool
  var lastAction: str
  var lastDecision: str

  pure def settleOf(t: int, s1: bool, s2: bool, s3: bool): bool = if (t == 1) s1 else if (t == 2) s2 else s3

  // Whether pool thread `p` is free to take work: it drives neither the end
  // nor the callbacks.
  def poolFree(p: int): bool = p != 1 and p != driver and p != cbDriver

  action initWith(m: str): bool = all {
    mode' = m,
    endRequested' = false,
    shutdownTask' = true,
    poolTicket' = false,
    driver' = 0,
    entered' = false,
    checked' = false,
    owed' = false,
    runActive' = false,
    runner' = 0,
    runStarted' = false,
    stageComplete' = false,
    boundaryReply' = false,
    replyTicket' = false,
    cbDriver' = 0,
    cbStarted' = false,
    cbOwed' = false,
    settle1' = false,
    settle2' = false,
    settle3' = false,
    advanced' = false,
    lastAction' = "init",
    lastDecision' = "none",
  }

  action init = initWith("fixed")

  action initDropWake = initWith("dropWake")

  action initDropDrainSettle = initWith("dropDrainSettle")

  action initDropOwed = initWith("dropOwed")

  action initDropBoundaryDrain = initWith("dropBoundaryDrain")

  action initDropCallbacksOwed = initWith("dropCallbacksOwed")

  action initCallbacksOwedFiltered = initWith("callbacksOwedFiltered")

  // The caller requests the end (`terminate` without a coordinated shutdown).
  action callerRequestsEnd = all {
    not(endRequested),
    mode' = mode,
    endRequested' = true,
    shutdownTask' = shutdownTask,
    poolTicket' = (poolTicket or mode != "dropWake"),
    driver' = driver,
    entered' = entered,
    checked' = checked,
    owed' = owed,
    runActive' = runActive,
    runner' = runner,
    runStarted' = runStarted,
    stageComplete' = stageComplete,
    boundaryReply' = boundaryReply,
    replyTicket' = replyTicket,
    cbDriver' = cbDriver,
    cbStarted' = cbStarted,
    cbOwed' = cbOwed,
    settle1' = settle1,
    settle2' = settle2,
    settle3' = settle3,
    advanced' = advanced,
    lastAction' = "callerRequestsEnd",
    lastDecision' = lastDecision,
  }
  // The pool thread drains the coordinated shutdown's task, whose last phase
  // requests the end, and settles once the drain returns.
  action shutdownTaskRequestsEnd(p: int): bool = all {
    poolFree(p),
    shutdownTask,
    not(endRequested),
    mode' = mode,
    endRequested' = true,
    shutdownTask' = false,
    poolTicket' = (poolTicket or mode != "dropWake"),
    driver' = driver,
    entered' = entered,
    checked' = checked,
    owed' = owed,
    runActive' = runActive,
    runner' = runner,
    runStarted' = runStarted,
    stageComplete' = stageComplete,
    boundaryReply' = boundaryReply,
    replyTicket' = replyTicket,
    cbDriver' = cbDriver,
    cbStarted' = cbStarted,
    cbOwed' = cbOwed,
    settle1' = settle1,
    settle2' = (settle2 or (p == 2 and mode != "dropDrainSettle")),
    settle3' = (settle3 or (p == 3 and mode != "dropDrainSettle")),
    advanced' = advanced,
    lastAction' = "shutdownTaskRequestsEnd",
    lastDecision' = lastDecision,
  }
  // The pool thread drains an internal task handed to it, and settles.
  action drainPoolTicket(p: int): bool = all {
    poolFree(p),
    poolTicket,
    mode' = mode,
    endRequested' = endRequested,
    shutdownTask' = shutdownTask,
    poolTicket' = false,
    driver' = driver,
    entered' = entered,
    checked' = checked,
    owed' = owed,
    runActive' = runActive,
    runner' = runner,
    runStarted' = runStarted,
    stageComplete' = stageComplete,
    boundaryReply' = boundaryReply,
    replyTicket' = replyTicket,
    cbDriver' = cbDriver,
    cbStarted' = cbStarted,
    cbOwed' = cbOwed,
    settle1' = settle1,
    settle2' = (settle2 or (p == 2 and mode != "dropDrainSettle")),
    settle3' = (settle3 or (p == 3 and mode != "dropDrainSettle")),
    advanced' = advanced,
    lastAction' = "drainPoolTicket",
    lastDecision' = lastDecision,
  }
  // The pool thread takes the run of the hook the drive asked to run.
  action startRun(p: int): bool = all {
    poolFree(p),
    entered,
    not(runStarted),
    mode' = mode,
    endRequested' = endRequested,
    shutdownTask' = shutdownTask,
    poolTicket' = poolTicket,
    driver' = driver,
    entered' = entered,
    checked' = checked,
    owed' = owed,
    runActive' = true,
    runner' = p,
    runStarted' = true,
    stageComplete' = stageComplete,
    boundaryReply' = boundaryReply,
    replyTicket' = replyTicket,
    cbDriver' = cbDriver,
    cbStarted' = cbStarted,
    cbOwed' = cbOwed,
    settle1' = settle1,
    settle2' = settle2,
    settle3' = settle3,
    advanced' = advanced,
    lastAction' = "startRun",
    lastDecision' = lastDecision,
  }
  // The hook's run returns. An answer posted to the boundary waits; the pool
  // thread hands it to the pool before it settles (`hand_boundary_to_pool`,
  // #2337; `dropBoundaryDrain` leaves it at the boundary, which no pool
  // thread polls).
  action finishRun = all {
    runActive,
    mode' = mode,
    endRequested' = endRequested,
    shutdownTask' = shutdownTask,
    poolTicket' = poolTicket,
    driver' = driver,
    entered' = entered,
    checked' = checked,
    owed' = owed,
    runActive' = false,
    runner' = 0,
    runStarted' = runStarted,
    stageComplete' = stageComplete,
    boundaryReply' = (mode == "dropBoundaryDrain"),
    replyTicket' = (mode != "dropBoundaryDrain"),
    cbDriver' = cbDriver,
    cbStarted' = cbStarted,
    cbOwed' = cbOwed,
    settle1' = settle1,
    settle2' = (settle2 or runner == 2),
    settle3' = (settle3 or runner == 3),
    advanced' = advanced,
    lastAction' = "finishRun",
    lastDecision' = lastDecision,
  }
  // A pool thread delivers the answer to `/system`, which completes the
  // stage, and settles.
  action deliverReply(p: int): bool = all {
    poolFree(p),
    replyTicket,
    mode' = mode,
    endRequested' = endRequested,
    shutdownTask' = shutdownTask,
    poolTicket' = poolTicket,
    driver' = driver,
    entered' = entered,
    checked' = checked,
    owed' = owed,
    runActive' = runActive,
    runner' = runner,
    runStarted' = runStarted,
    stageComplete' = true,
    boundaryReply' = boundaryReply,
    replyTicket' = false,
    cbDriver' = cbDriver,
    cbStarted' = cbStarted,
    cbOwed' = cbOwed,
    settle1' = settle1,
    settle2' = (settle2 or p == 2),
    settle3' = (settle3 or p == 3),
    advanced' = advanced,
    lastAction' = "deliverReply",
    lastDecision' = lastDecision,
  }
  // Context `t` drives the termination callbacks of a stopped function
  // reference, also nested in its own drive of the end (`stop_branch`).
  action startCallbacks(t: int): bool = all {
    not(cbStarted),
    cbDriver == 0,
    not(runActive and runner == t),
    mode' = mode,
    endRequested' = endRequested,
    shutdownTask' = shutdownTask,
    poolTicket' = poolTicket,
    driver' = driver,
    entered' = entered,
    checked' = checked,
    owed' = owed,
    runActive' = runActive,
    runner' = runner,
    runStarted' = runStarted,
    stageComplete' = stageComplete,
    boundaryReply' = boundaryReply,
    replyTicket' = replyTicket,
    cbDriver' = t,
    cbStarted' = true,
    cbOwed' = cbOwed,
    settle1' = settle1,
    settle2' = settle2,
    settle3' = settle3,
    advanced' = advanced,
    lastAction' = "startCallbacks",
    lastDecision' = lastDecision,
  }
  // The callbacks' driver lets go. A settle given up meanwhile goes to the
  // drive of the end when there is one, also when that is the same context
  // (`SystemLifecycle::finish_callbacks`); otherwise the callbacks' driver
  // settles once more (#2336).
  action finishCallbacks = all {
    cbDriver != 0,
    mode' = mode,
    endRequested' = endRequested,
    shutdownTask' = shutdownTask,
    poolTicket' = poolTicket,
    driver' = driver,
    entered' = entered,
    checked' = checked,
    owed' = if (cbOwed and driver != 0) (owed or mode != "callbacksOwedFiltered" or cbDriver != driver) else owed,
    runActive' = runActive,
    runner' = runner,
    runStarted' = runStarted,
    stageComplete' = stageComplete,
    boundaryReply' = boundaryReply,
    replyTicket' = replyTicket,
    cbDriver' = 0,
    cbStarted' = cbStarted,
    cbOwed' = false,
    settle1' = if (cbOwed and driver == 0 and cbDriver == 1) true else settle1,
    settle2' = if (cbOwed and driver == 0 and cbDriver == 2) true else settle2,
    settle3' = if (cbOwed and driver == 0 and cbDriver == 3) true else settle3,
    advanced' = advanced,
    lastAction' = "finishCallbacks",
    lastDecision' = if (cbOwed and driver == 0) "Resettle" else "Released",
  }
  // Context `t` settles (`TerminationSettleDecision::decide`): nothing to
  // drive before the request; an active run leaves the end to that run's own
  // settle; driven callbacks turn the settle away and owe it to their drive,
  // also before the request (`settle_decision_from`, #2336); a drive held
  // by another context turns the settle away (and owes it to the driver);
  // otherwise `t` takes the drive.
  action settle(t: int): bool = all {
    settleOf(t, settle1, settle2, settle3),
    cbDriver != t,
    not(advanced),
    val decision =
      if (not(endRequested) or runActive) "Idle"
      else if (cbDriver != 0) "CallbacksBusy"
      else if (driver != 0) "TurnedAway"
      else "Drive"
    all {
      mode' = mode,
      endRequested' = endRequested,
      shutdownTask' = shutdownTask,
      poolTicket' = poolTicket,
      driver' = if (decision == "Drive") t else driver,
      entered' = (entered or decision == "Drive"),
      checked' = if (decision == "Drive") false else checked,
      owed' = if (decision == "Drive") false
        else if (decision == "TurnedAway" and mode != "dropOwed" and driver != t) true
        else owed,
      runActive' = runActive,
      runner' = runner,
      runStarted' = runStarted,
      stageComplete' = stageComplete,
      boundaryReply' = boundaryReply,
      replyTicket' = replyTicket,
      cbDriver' = cbDriver,
      cbStarted' = cbStarted,
      cbOwed' = (cbOwed or (cbDriver != 0 and not(runActive) and mode != "dropCallbacksOwed")),
      settle1' = if (t == 1) false else settle1,
      settle2' = if (t == 2) false else settle2,
      settle3' = if (t == 3) false else settle3,
      advanced' = advanced,
      lastAction' = "settle",
      lastDecision' = decision,
    },
  }
  // The driver checks the stage: a complete stage moves the end on and ends
  // the drive; an incomplete one is recorded for the drive to let go.
  action check(t: int): bool = all {
    driver == t,
    cbDriver != t,
    not(checked),
    mode' = mode,
    endRequested' = endRequested,
    shutdownTask' = shutdownTask,
    poolTicket' = poolTicket,
    driver' = if (stageComplete) 0 else driver,
    entered' = entered,
    checked' = not(stageComplete),
    owed' = if (stageComplete) false else owed,
    runActive' = runActive,
    runner' = runner,
    runStarted' = runStarted,
    stageComplete' = stageComplete,
    boundaryReply' = boundaryReply,
    replyTicket' = replyTicket,
    cbDriver' = cbDriver,
    cbStarted' = cbStarted,
    cbOwed' = cbOwed,
    settle1' = settle1,
    settle2' = settle2,
    settle3' = settle3,
    advanced' = stageComplete,
    lastAction' = "check",
    lastDecision' = if (stageComplete) "Advanced" else "Incomplete",
  }
  // The driver lets go of the drive. A settle owed to it makes it settle
  // once more.
  action letGo(t: int): bool = all {
    driver == t,
    cbDriver != t,
    checked,
    mode' = mode,
    endRequested' = endRequested,
    shutdownTask' = shutdownTask,
    poolTicket' = poolTicket,
    driver' = 0,
    entered' = entered,
    checked' = false,
    owed' = false,
    runActive' = runActive,
    runner' = runner,
    runStarted' = runStarted,
    stageComplete' = stageComplete,
    boundaryReply' = boundaryReply,
    replyTicket' = replyTicket,
    cbDriver' = cbDriver,
    cbStarted' = cbStarted,
    cbOwed' = cbOwed,
    settle1' = if (t == 1 and owed) true else settle1,
    settle2' = if (t == 2 and owed) true else settle2,
    settle3' = if (t == 3 and owed) true else settle3,
    advanced' = advanced,
    lastAction' = "letGo",
    lastDecision' = if (owed) "Redrive" else "Released",
  }
  // The caller calls into the system once more, which settles it.
  action callerCalls = all {
    not(settle1),
    cbDriver != 1,
    mode' = mode,
    endRequested' = endRequested,
    shutdownTask' = shutdownTask,
    poolTicket' = poolTicket,
    driver' = driver,
    entered' = entered,
    checked' = checked,
    owed' = owed,
    runActive' = runActive,
    runner' = runner,
    runStarted' = runStarted,
    stageComplete' = stageComplete,
    boundaryReply' = boundaryReply,
    replyTicket' = replyTicket,
    cbDriver' = cbDriver,
    cbStarted' = cbStarted,
    cbOwed' = cbOwed,
    settle1' = true,
    settle2' = settle2,
    settle3' = settle3,
    advanced' = advanced,
    lastAction' = "callerCalls",
    lastDecision' = lastDecision,
  }
  action stutter = all {
    mode' = mode,
    endRequested' = endRequested,
    shutdownTask' = shutdownTask,
    poolTicket' = poolTicket,
    driver' = driver,
    entered' = entered,
    checked' = checked,
    owed' = owed,
    runActive' = runActive,
    runner' = runner,
    runStarted' = runStarted,
    stageComplete' = stageComplete,
    boundaryReply' = boundaryReply,
    replyTicket' = replyTicket,
    cbDriver' = cbDriver,
    cbStarted' = cbStarted,
    cbOwed' = cbOwed,
    settle1' = settle1,
    settle2' = settle2,
    settle3' = settle3,
    advanced' = advanced,
    lastAction' = "stutter",
    lastDecision' = lastDecision,
  }
  action step = {
    nondet t = Set(1, 2, 3).oneOf()
    any {
      callerRequestsEnd,
      shutdownTaskRequestsEnd(t),
      drainPoolTicket(t),
      startRun(t),
      finishRun,
      deliverReply(t),
      startCallbacks(t),
      finishCallbacks,
      settle(t),
      check(t),
      letGo(t),
      callerCalls,
      stutter,
    }
  }

  // A requested end is never left with nobody to drive it: some context
  // drives it, drives the callbacks (and settles after them), or still has
  // to settle, or the pool has a run (queued once a drive asked the hook to
  // run, or running), a task to drain or an answer to deliver.
  val noStrandedEnd =
    (endRequested and not(advanced))
      implies (
        driver != 0 or cbDriver != 0 or settle1 or settle2 or settle3 or runActive
          or (entered and not(runStarted)) or poolTicket or replyTicket
      )

  // An owed settle exists only while the end is driven.
  val owedOnlyWhileDriven = owed implies driver != 0

  // A settle owed to the callbacks exists only while they are driven.
  val cbOwedOnlyWhileDriven = cbOwed implies cbDriver != 0

  val invariant = noStrandedEnd and owedOnlyWhileDriven and cbOwedOnlyWhileDriven

  // #2317 with the fix: the shutdown task requests the end on a pool
  // thread, which settles once the drain returns and drives the end on.
  run fixedShutdownTaskDrivesTheEndTest =
    init
      .then(shutdownTaskRequestsEnd(2)).expect(endRequested and settle2 and invariant)
      .then(settle(2)).expect(driver == 2 and lastDecision == "Drive")
      .then(startRun(3))
      .then(check(2)).expect(checked and invariant)
      .then(letGo(2)).expect(driver == 0 and invariant)
      .then(finishRun).expect(settle3 and replyTicket)
      .then(settle(3)).expect(driver == 3)
      .then(check(3)).expect(checked and invariant)
      .then(letGo(3)).expect(driver == 0 and invariant)
      .then(deliverReply(2)).expect(stageComplete and settle2)
      .then(settle(2)).expect(driver == 2)
      .then(check(2)).expect(advanced and invariant)

  // `terminate` without a shutdown: the request hands the pool a task, whose
  // drain settles and drives the end.
  run fixedCallerRequestWakesThePoolTest =
    init
      .then(callerRequestsEnd).expect(poolTicket and invariant)
      .then(drainPoolTicket(2)).expect(settle2 and not(poolTicket))
      .then(settle(2)).expect(driver == 2 and lastDecision == "Drive" and invariant)

  // Settles turned away while the end is driven are owed to the driver.
  run fixedRedrivesAfterTurnedAwaySettleTest =
    init
      .then(callerRequestsEnd)
      .then(callerCalls)
      .then(settle(1)).expect(driver == 1 and lastDecision == "Drive")
      .then(startRun(2))
      .then(check(1)).expect(checked and lastDecision == "Incomplete")
      .then(finishRun)
      .then(deliverReply(3))
      .then(drainPoolTicket(3))
      .then(settle(2)).expect(lastDecision == "TurnedAway" and owed and invariant)
      .then(settle(3)).expect(lastDecision == "TurnedAway" and owed and invariant)
      .then(letGo(1)).expect(driver == 0 and settle1 and lastDecision == "Redrive" and invariant)
      .then(settle(1)).expect(driver == 1)
      .then(check(1)).expect(advanced and invariant)

  // #2337 with the fix: the hook's run hands its answer to the pool, which
  // delivers it and drives the end on without the caller.
  run fixedPoolDeliversTheHookAnswerTest =
    init
      .then(callerRequestsEnd)
      .then(drainPoolTicket(2))
      .then(settle(2)).expect(driver == 2)
      .then(startRun(3))
      .then(finishRun).expect(replyTicket and not(boundaryReply) and settle3)
      .then(check(2)).expect(checked)
      .then(letGo(2))
      .then(deliverReply(2)).expect(stageComplete and invariant)
      .then(settle(2)).expect(driver == 2)
      .then(check(2)).expect(advanced and invariant)

  // #2336 with the fix: a settle the callbacks turn away is settled once
  // more by their driver when nobody drives the end.
  run fixedResettlesAfterCallbacksTest =
    init
      .then(callerRequestsEnd)
      .then(startCallbacks(1))
      .then(drainPoolTicket(2))
      .then(settle(2)).expect(lastDecision == "CallbacksBusy" and cbOwed and invariant)
      .then(finishCallbacks).expect(lastDecision == "Resettle" and settle1 and invariant)
      .then(settle(1)).expect(driver == 1 and lastDecision == "Drive")

  // #2336 with the fix: callbacks nested in the drive of the end pass the
  // debt to that drive, which settles once more when it lets go.
  run fixedNestedCallbacksPassTheDebtToTheDriveTest =
    init
      .then(callerRequestsEnd)
      .then(drainPoolTicket(2))
      .then(settle(2)).expect(driver == 2)
      .then(startRun(3))
      .then(check(2)).expect(checked)
      .then(startCallbacks(2))
      .then(finishRun)
      .then(deliverReply(3))
      .then(settle(3)).expect(lastDecision == "CallbacksBusy" and cbOwed)
      .then(finishCallbacks).expect(owed and invariant)
      .then(letGo(2)).expect(lastDecision == "Redrive" and settle2 and invariant)

  // Negative control (#2317): without the settle after a drain, the end the
  // shutdown task requested is stranded.
  run dropDrainSettleStrandsTheEndTest =
    initDropDrainSettle
      .then(shutdownTaskRequestsEnd(2)).expect(endRequested and not(settle2) and poolTicket)
      .then(drainPoolTicket(3)).expect(not(poolTicket) and not(settle3) and not(invariant))

  // Negative control: without the wake, the end the caller requested is
  // stranded.
  run dropWakeStrandsTheEndTest =
    initDropWake
      .then(callerRequestsEnd).expect(endRequested and not(poolTicket) and not(invariant))

  // Negative control: without the owed settle, the turned-away settles are
  // lost.
  run dropOwedStrandsTheEndTest =
    initDropOwed
      .then(callerRequestsEnd)
      .then(callerCalls)
      .then(settle(1))
      .then(startRun(2))
      .then(check(1))
      .then(finishRun)
      .then(deliverReply(3))
      .then(drainPoolTicket(3))
      .then(settle(2)).expect(lastDecision == "TurnedAway" and not(owed))
      .then(settle(3)).expect(lastDecision == "TurnedAway" and not(owed))
      .then(letGo(1)).expect(lastDecision == "Released" and not(advanced) and not(invariant))

  // Negative control (#2337): without the hand-off of the boundary, the
  // hook's answer waits where no pool thread looks.
  run dropBoundaryDrainStrandsTheEndTest =
    initDropBoundaryDrain
      .then(callerRequestsEnd)
      .then(drainPoolTicket(2))
      .then(settle(2))
      .then(startRun(3))
      .then(finishRun).expect(boundaryReply and not(replyTicket))
      .then(check(2))
      .then(letGo(2))
      .then(settle(3)).expect(driver == 3)
      .then(check(3))
      .then(letGo(3)).expect(boundaryReply and not(advanced) and not(invariant))

  // Negative control (#2336): without the debt to the callbacks, the settle
  // they turn away is lost.
  run dropCallbacksOwedStrandsTheEndTest =
    initDropCallbacksOwed
      .then(callerRequestsEnd)
      .then(startCallbacks(1))
      .then(drainPoolTicket(2))
      .then(settle(2)).expect(lastDecision == "CallbacksBusy" and not(cbOwed))
      .then(finishCallbacks).expect(lastDecision == "Released" and not(invariant))

  // Negative control (#2336): a debt passed only to another context's drive
  // is lost when the callbacks ran nested in the drive itself.
  run callbacksOwedFilteredStrandsTheEndTest =
    initCallbacksOwedFiltered
      .then(callerRequestsEnd)
      .then(drainPoolTicket(2))
      .then(settle(2))
      .then(startRun(3))
      .then(check(2))
      .then(startCallbacks(2))
      .then(finishRun)
      .then(deliverReply(3))
      .then(settle(3)).expect(cbOwed)
      .then(finishCallbacks).expect(not(owed))
      .then(letGo(2)).expect(lastDecision == "Released" and not(invariant))
}
