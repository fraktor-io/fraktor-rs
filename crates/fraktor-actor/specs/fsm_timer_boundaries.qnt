// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface

// Delays are whole scheduler ticks. Only the boundary scenarios are modelled
// here. fsm_timing covers the interleavings and the timer mark generations.
// Pekko v2.0.0 FSM.scala:141-150, 593-618, 822-833, 886-945;
// LightArrayRevolverScheduler.scala:248-253.
module fsm_timer_boundaries {
  pure val TickMs = 20
  pure val MaxDelayMs = TickMs * 2147483647
  pure val StateDelayMs = 1000000000
  pure val PeriodMs = 40

  type Observation = {
    alive: bool,
    state: int,
    stActive: bool,
    timers: List[str],
    scheduled: List[str],
    dispatch: List[List[str]],
    failure: str,
    noticed: List[int],
    stoppedFires: int,
  }

  var seen: Observation
  var at: int
  var op: str
  var scenario: str
  var delay: int
  var namedDeadline: int
  var stateDeadline: int
  var singleDeliveries: int

  pure val Empty: Observation = {
    alive: true, state: 0, stActive: false, timers: [], scheduled: [],
    dispatch: [], failure: "", noticed: [], stoppedFires: 0,
  }

  action init = all {
    seen' = Empty,
    at' = 0,
    op' = "init",
    scenario' = "",
    delay' = 0,
    namedDeadline' = 0,
    stateDeadline' = 0,
    singleDeliveries' = 0,
  }

  action startNamed(kind: str, operation: str, requested: int, enforceLimit: bool): bool = {
    val accepted = not(enforceLimit) or requested <= MaxDelayMs
    val names = if (accepted) ["a"] else []
    all {
      scenario == "" or (scenario == "limit" and seen.failure == "tooFar" and requested == MaxDelayMs),
      seen' = { ...Empty, timers: names, scheduled: names, failure: if (accepted) "" else "tooFar" },
      at' = at,
      op' = operation,
      scenario' = kind,
      delay' = requested,
      namedDeadline' = if (accepted) at + requested else 0,
      stateDeadline' = stateDeadline,
      singleDeliveries' = singleDeliveries,
    }
  }

  action startSingle = startNamed("single", "startFromRequest", PeriodMs, true)
  action startRepeat = startNamed("repeat", "start:new", PeriodMs, true)
  action rejectLongNamed = startNamed("limit", "startTimedPoisonPill", MaxDelayMs + TickMs, true)
  action startAtLimit = startNamed("limit", "startTimedPoisonPill", MaxDelayMs, true)

  action movePastDeadline(sender: str, keepSingle: bool, dropRepeat: bool, duplicateSingle: bool): bool = {
    val repeat = scenario == "repeat"
    val now = at + PeriodMs
    val due = namedDeadline != 0 and namedDeadline <= now
    val deliver = due or (duplicateSingle and not(repeat))
    val stillScheduled = due and repeat and not(dropRepeat)
    val stillListed = stillScheduled or (due and not(repeat) and keepSingle)
    all {
      (scenario == "single" or scenario == "repeat") and at < 2 * PeriodMs,
      seen.alive,
      seen' = {
        ...Empty,
        timers: if (stillListed) ["a"] else [],
        scheduled: if (stillScheduled) ["a"] else [],
        dispatch: if (deliver) [["Machine", sender]] else [],
      },
      at' = now,
      op' = "acceptNamed",
      scenario' = scenario,
      delay' = delay,
      namedDeadline' = if (stillScheduled) now + PeriodMs else 0,
      stateDeadline' = stateDeadline,
      singleDeliveries' = if (deliver and not(repeat)) singleDeliveries + 1 else singleDeliveries,
    }
  }

  action advanceNamed = movePastDeadline("DeadLetters", false, false, false)

  action cancelRepeat = all {
    scenario == "repeat" and at == 2 * PeriodMs,
    seen' = Empty,
    at' = at,
    op' = "cancel:present",
    scenario' = "cancelled",
    delay' = delay,
    namedDeadline' = 0,
    stateDeadline' = stateDeadline,
    singleDeliveries' = singleDeliveries,
  }

  action afterCancel = all {
    scenario == "cancelled",
    seen' = Empty,
    at' = at + PeriodMs,
    op' = "advanceTimedClock",
    scenario' = "done",
    delay' = delay,
    namedDeadline' = 0,
    stateDeadline' = stateDeadline,
    singleDeliveries' = singleDeliveries,
  }

  action changeState(requested: int, checkFirst: bool): bool = {
    val rejects = requested > MaxDelayMs
    val applies = not(rejects and checkFirst)
    all {
      scenario == "",
      seen' = {
        ...Empty, state: if (applies) 1 else 0, stActive: not(rejects),
        failure: if (rejects) "tooFar" else "", noticed: if (applies) [1] else [],
      },
      at' = at,
      op' = "setStateTimed",
      scenario' = "done",
      delay' = requested,
      namedDeadline' = namedDeadline,
      stateDeadline' = if (rejects) 0 else requested,
      singleDeliveries' = singleDeliveries,
    }
  }

  action rejectLongState = changeState(MaxDelayMs + TickMs, false)
  action armState = changeState(MaxDelayMs, false)

  action armBeforeStop = all {
    scenario == "repeat" and at == 0,
    seen' = { ...seen, state: 1, stActive: true, noticed: [1] },
    at' = at,
    op' = "ordinary",
    scenario' = "stopping",
    delay' = 0,
    namedDeadline' = namedDeadline,
    stateDeadline' = StateDelayMs,
    singleDeliveries' = singleDeliveries,
  }

  action stopWith(keepNamed: bool, keepState: bool): bool = all {
    scenario == "stopping",
    seen' = { ...Empty, alive: false, scheduled: if (keepNamed) ["a"] else [] },
    at' = at,
    op' = "stop",
    scenario' = "stopped",
    delay' = 0,
    namedDeadline' = if (keepNamed) namedDeadline else 0,
    stateDeadline' = if (keepState) stateDeadline else 0,
    singleDeliveries' = singleDeliveries,
  }

  action stopActor = stopWith(false, false)

  // Advance to the first deadline after stop, then the state deadline.
  action driveAfterStop = {
    val now = if (at == 0) PeriodMs else StateDelayMs
    val namedDue = namedDeadline != 0 and namedDeadline <= now
    val stateDue = stateDeadline != 0 and stateDeadline <= now
    all {
      scenario == "stopped" and at < StateDelayMs,
      seen' = { ...seen, stoppedFires: (if (namedDue) 1 else 0) + (if (stateDue) 1 else 0) },
      at' = now,
      op' = "advanceTimedClock",
      scenario' = scenario,
      delay' = delay,
      namedDeadline' = if (namedDue) 0 else namedDeadline,
      stateDeadline' = if (stateDue) 0 else stateDeadline,
      singleDeliveries' = singleDeliveries,
    }
  }

  action same = all {
    seen' = seen, at' = at, op' = op, scenario' = scenario, delay' = delay,
    namedDeadline' = namedDeadline, stateDeadline' = stateDeadline, singleDeliveries' = singleDeliveries,
  }

  action step = any {
    startSingle, startRepeat, rejectLongNamed, startAtLimit, advanceNamed, cancelRepeat,
    afterCancel, rejectLongState, armState, armBeforeStop, stopActor, driveAfterStop, same,
  }

  val singleLeavesTable = (scenario == "single" and singleDeliveries > 0) implies seen.timers == []
  val singleFiresOnce = singleDeliveries <= 1
  val repeatStaysInTable = (scenario == "repeat" and at > 0) implies seen.timers == ["a"]
  val namedDispatchMatches = seen.dispatch == [] or seen.dispatch == [["Machine", "DeadLetters"]]
  val longNamedNeverArms = (scenario == "limit" and delay > MaxDelayMs)
    implies (seen.failure == "tooFar" and seen.scheduled == [] and namedDeadline == 0)
  val stateAppliedBeforeDelayCheck = (op == "setStateTimed" and delay > MaxDelayMs)
    implies (seen.failure == "tooFar" and seen.state == 1 and seen.noticed == [1] and not(seen.stActive))
  val stoppedNeverArms = not(seen.alive) implies (namedDeadline == 0 and stateDeadline == 0)
  val stoppedNeverFires = not(seen.alive) implies seen.stoppedFires == 0

  val invariant = singleLeavesTable and singleFiresOnce and repeatStaysInTable
    and namedDispatchMatches and longNamedNeverArms and stateAppliedBeforeDelayCheck
    and stoppedNeverArms and stoppedNeverFires

  run singleDeliveryTest = init.then(startSingle).then(advanceNamed)
    .expect(seen.dispatch == [["Machine", "DeadLetters"]] and singleLeavesTable)
    .then(advanceNamed).expect(seen.dispatch == [] and singleFiresOnce)

  run repeatDeliveryTest = init.then(startRepeat).then(advanceNamed).expect(repeatStaysInTable)
    .then(advanceNamed).expect(seen.dispatch == [["Machine", "DeadLetters"]] and repeatStaysInTable)
    .then(cancelRepeat).then(afterCancel).expect(seen.dispatch == [] and seen.timers == [])

  run longNamedDelayTest = init.then(rejectLongNamed).expect(longNamedNeverArms)
    .then(startAtLimit).expect(seen.scheduled == ["a"] and seen.failure == "")

  run stateDelayAfterTransitionTest = init.then(rejectLongState).expect(stateAppliedBeforeDelayCheck)
  run stateDelayAtLimitTest = init.then(armState).expect(seen.stActive and seen.noticed == [1])

  run stopBeforeDeadlinesTest = init.then(startRepeat).then(armBeforeStop).then(stopActor)
    .expect(stoppedNeverArms).then(driveAfterStop).then(driveAfterStop).expect(stoppedNeverFires)

  run bugSingleStaysInTableTest = init.then(startSingle)
    .then(movePastDeadline("DeadLetters", true, false, false)).expect(not(singleLeavesTable))
  run bugSingleFiresTwiceTest = init.then(startSingle).then(advanceNamed)
    .then(movePastDeadline("DeadLetters", false, false, true)).expect(not(singleFiresOnce))
  run bugRepeatLeavesTableTest = init.then(startRepeat)
    .then(movePastDeadline("DeadLetters", false, true, false)).expect(not(repeatStaysInTable))
  run bugNamedInheritsSenderTest = init.then(startSingle)
    .then(movePastDeadline("Starter", false, false, false)).expect(not(namedDispatchMatches))
  run bugLongNamedArmsTest = init
    .then(startNamed("limit", "startTimedPoisonPill", MaxDelayMs + TickMs, false)).expect(not(longNamedNeverArms))
  run bugStateDelayCheckedEarlyTest = init.then(changeState(MaxDelayMs + TickMs, true))
    .expect(not(stateAppliedBeforeDelayCheck))

  run bugStopLeavesNamedDeadlineTest = init.then(startRepeat).then(armBeforeStop).then(stopWith(true, false))
    .expect(not(stoppedNeverArms))
  run bugStopLeavesStateDeadlineTest = init.then(startRepeat).then(armBeforeStop).then(stopWith(false, true))
    .then(driveAfterStop).then(driveAfterStop).expect(not(stoppedNeverFires))

  // Verification entries call the same defective transitions as the runs.
  action stepSingleTable = any { startSingle, movePastDeadline("DeadLetters", true, false, false), same }
  action stepSingleDuplicate = any {
    startSingle,
    all { at == 0, advanceNamed },
    all { at > 0, movePastDeadline("DeadLetters", false, false, true) },
    same,
  }
  action stepRepeatTable = any { startRepeat, movePastDeadline("DeadLetters", false, true, false), same }
  action stepWrongSender = any { startSingle, movePastDeadline("Starter", false, false, false), same }
  action stepLongNamed = any { startNamed("limit", "startTimedPoisonPill", MaxDelayMs + TickMs, false), same }
  action stepEarlyState = any { changeState(MaxDelayMs + TickMs, true), same }
  action stepStopNamed = any { startRepeat, armBeforeStop, stopWith(true, false), same }
  action stepStopState = any { startRepeat, armBeforeStop, stopWith(false, true), driveAfterStop, same }
}
