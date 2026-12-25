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
// Copyright (C) 2009-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

// Clean-room Quint model of the mode of an FSM named timer, `FsmTimerMode`
// (crates/actor/kernel/src/kernel/actor/fsm/timer_mark.rs), written
// solely from Apache Pekko v2.0.0:
// - `actor/src/main/scala/org/apache/pekko/actor/FSM.scala`
// - `actor/src/main/scala/org/apache/pekko/actor/Scheduler.scala`
// - `actor/src/main/scala/org/apache/pekko/actor/LightArrayRevolverScheduler.scala`
//
// `fsm_timing.qnt` abstracts elapsed time and the choice between fixed delay
// and fixed rate away. This spec keeps one named timer and the clock: what a
// `Single`, `FixedDelay` and `FixedRate` timer does when its message is
// accepted (FSM.scala:822-831), and when it next fires after the scheduler
// ran it late (FSM.scala:147-149). The FSM accepts a mark as soon as the timer
// fires, so the model has no mailbox.
module fsm_timer_cadence {
  // `FSM.TimerMode` (FSM.scala:110-130): `SingleMode` does not repeat,
  // `FixedDelayMode` and `FixedRateMode` do.
  type TimerMode = Single | FixedDelay | FixedRate

  // The timer named "T". `active` says whether the machine's timer table
  // holds it (`isTimerActive`). `due` is when the scheduler next runs its
  // task. `fired`, `lastDue` and `lastRun` are what the invariants read.
  type TimerEntry = {
    active: bool,
    mode: TimerMode,
    gen: int,
    due: int,
    fired: bool,
    lastDue: int,
    lastRun: int,
  }

  // "Fixed", or the name of a broken mode: "BugSingleKept",
  // "BugRepeatDropped", "BugRateDrifts" or "BugDelayKeepsRate". A misspelt
  // name breaks nothing, so its negative control fails.
  type Bug = str

  type World = {
    // The clock, in units of DELAY / 2.
    now: int,
    timerGen: int,
    timer: TimerEntry,
    // How many timer messages the state function handled.
    delivered: int,
  }

  // Every timer's delay or interval.
  pure val DELAY: int = 2
  // How late a late scheduler runs a task, less than DELAY.
  pure val LAG: int = 1
  pure val NO_TIMER: TimerEntry = {
    active: false,
    mode: Single,
    gen: 0,
    due: 0,
    fired: false,
    lastDue: 0,
    lastRun: 0,
  }

  // The mode the spec runs in; the broken versions of the replay
  // (crates/actor/testkit/src/test_fsm_ref/fsm_timer_cadence_mbt_test.rs) set it.
  pure val BUG: Bug = "Fixed"

  var w: World

  action init: bool = {
    w' = { now: 0, timerGen: 0, timer: NO_TIMER, delivered: 0 }
  }

  pure def repeats(mode: TimerMode): bool = mode != Single

  // FSM.scala:596-605 (`startTimer`): the start cancels the timer of the same
  // name, takes the next generation, and schedules the first run one delay
  // after now.
  action startTimer(mode: TimerMode): bool = {
    val nextGen = w.timerGen + 1
    w' = {
      ...w,
      timerGen: nextGen,
      timer: { active: true, mode: mode, gen: nextGen, due: w.now + DELAY, fired: false, lastDue: 0, lastRun: 0 },
    }
  }

  // FSM.scala:593-594
  action startSingleTimer: bool = startTimer(Single)

  // FSM.scala:553-554
  action startTimerWithFixedDelay: bool = startTimer(FixedDelay)

  // FSM.scala:581-582
  action startTimerAtFixedRate: bool = startTimer(FixedRate)

  // The scheduler runs the timer's task at its `due`, or LAG after it when it
  // runs `late`, and the machine handles the timer's message.
  // FSM.scala:822-831: the accepted message of a timer that does not repeat
  // removes it from the table; a repeating timer stays.
  // Scheduler.scala:81-91: a fixed-delay task next runs one delay after this
  // run. Scheduler.scala:223-225 + LightArrayRevolverScheduler.scala:143-157,
  // 288-300: a fixed-rate task next runs one interval after `due`. A single
  // task does not run again (FSM.scala:147).
  action fireIn(bug: Bug, late: bool): bool = all {
    w.timer.active,
    val e = w.timer
    val at = e.due + if (late) LAG else 0
    val keepsRow = if (repeats(e.mode)) bug != "BugRepeatDropped" else bug == "BugSingleKept"
    val countsFromDue = if (e.mode == FixedRate) bug != "BugRateDrifts" else bug == "BugDelayKeepsRate"
    all {
      w.now <= at,
      w' = {
        ...w,
        now: at,
        timer: {
          ...e,
          active: keepsRow,
          due: if (countsFromDue) e.due + DELAY else at + DELAY,
          fired: true,
          lastDue: e.due,
          lastRun: at,
        },
        delivered: w.delivered + 1,
      },
    }
  }

  action fireTimer: bool = fireIn(BUG, false)

  action fireTimerLate: bool = fireIn(BUG, true)

  action step: bool = any {
    startSingleTimer,
    startTimerWithFixedDelay,
    startTimerAtFixedRate,
    fireTimer,
    fireTimerLate,
  }

  // --- Invariants ---

  // FSM.scala:822-831: once a timer's message was handled, the table holds
  // the timer exactly when its mode repeats.
  val acceptedTimerStaysExactlyWhenItRepeats: bool =
    w.timer.fired implies w.timer.active == repeats(w.timer.mode)

  // A fixed-rate timer next runs an interval after the run before was due,
  // however late the scheduler ran it; a fixed-delay timer a delay after that
  // run.
  val repeatingTimersKeepTheirCadence: bool =
    (w.timer.active and w.timer.fired and repeats(w.timer.mode)) implies
      w.timer.due == DELAY + if (w.timer.mode == FixedRate) w.timer.lastDue else w.timer.lastRun

  val invariant: bool = all {
    acceptedTimerStaysExactlyWhenItRepeats,
    repeatingTimersKeepTheirCadence,
  }

  // --- Positive runs ---

  // FSM.scala:581-582 + FSM.scala:149: the first run is LAG late, and the
  // second message still comes one interval after the first was due.
  run fixedRateKeepsItsCadenceAfterALateRunTest =
    init
      .then(startTimerAtFixedRate)
      .then(fireTimerLate)
      .expect(invariant and w.now == DELAY + LAG and w.timer.due == 2 * DELAY and w.timer.active)
      .then(fireTimer)
      .expect(invariant and w.now == 2 * DELAY and w.delivered == 2 and w.timer.active)

  // FSM.scala:553-554 + FSM.scala:148: after a late run the next message comes
  // one delay after that run.
  run fixedDelayCountsFromTheLateRunTest =
    init
      .then(startTimerWithFixedDelay)
      .then(fireTimerLate)
      .expect(invariant and w.now == DELAY + LAG and w.timer.due == 2 * DELAY + LAG and w.timer.active)
      .then(fireTimer)
      .expect(invariant and w.now == 2 * DELAY + LAG and w.delivered == 2 and w.timer.active)

  // FSM.scala:593-594 + FSM.scala:829-831: the accepted message removes the
  // single timer.
  run singleTimerLeavesTheTableTest =
    init
      .then(startSingleTimer)
      .then(fireTimer)
      .expect(invariant and w.now == DELAY and w.delivered == 1 and not(w.timer.active))

  // FSM.scala:596-605: starting a single timer under the name of a fixed-rate
  // one replaces it, and its message then removes it.
  run singleTimerReplacesARepeatingOneTest =
    init
      .then(startTimerAtFixedRate)
      .then(fireTimer)
      .expect(invariant and w.timer.active)
      .then(startSingleTimer)
      .then(fireTimer)
      .expect(invariant and w.now == 2 * DELAY and w.delivered == 2 and not(w.timer.active))

  // --- Negative controls (broken modes must violate `invariant`) ---

  run bugSingleKeptViolatesInvariantTest =
    init
      .then(startSingleTimer)
      .then(fireIn("BugSingleKept", false))
      .expect(not(acceptedTimerStaysExactlyWhenItRepeats) and w.timer.active)

  run bugRepeatDroppedViolatesInvariantTest =
    init
      .then(startTimerAtFixedRate)
      .then(fireIn("BugRepeatDropped", true))
      .expect(not(acceptedTimerStaysExactlyWhenItRepeats) and not(w.timer.active))

  run bugRateDriftsViolatesInvariantTest =
    init
      .then(startTimerAtFixedRate)
      .then(fireIn("BugRateDrifts", true))
      .expect(not(repeatingTimersKeepTheirCadence) and w.timer.due == 2 * DELAY + LAG)

  run bugDelayKeepsRateViolatesInvariantTest =
    init
      .then(startTimerWithFixedDelay)
      .then(fireIn("BugDelayKeepsRate", true))
      .expect(not(repeatingTimersKeepTheirCadence) and w.timer.due == 2 * DELAY)
}
