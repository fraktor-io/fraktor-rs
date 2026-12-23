// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface

// Deadline arithmetic shared by the public wheel and the Executor (#587).
// The short FixedRate row models one timer before and after polling (#588).
// Time is an integer. Clock readings between replacements only increase.
// The FSM lifecycle and mailbox delivery are covered by fsm_timing.qnt.
// The executor looks for due timers only when the floor of its deadlines is at
// or before the clock (#2322). Every timer it indexes lowers the floor, a
// clock switch lowers it to the rebased deadline, and a look sets it to the
// earliest deadline left; a cancel leaves it lower than any deadline. The
// floor here covers the short timer, the one the executor's index holds.
//
// Pekko v2.0.0, actor/src/main/scala/org/apache/pekko/actor:
// - rounded, wheelDeadline: LightArrayRevolverScheduler.scala:181-186
//   (`scheduleOnce` rounds the delay up) and 285-305 (`checkQueue` rounds the
//   time since `start` up and adds the ticks).
// - fitsOnWheel: LightArrayRevolverScheduler.scala:248-253 (`checkMaxDelay`).
// - the receive timeout of the pair: dungeon/ReceiveTimeout.scala:74-78, a
//   `scheduleOnce` like any other, so both of the pair share one deadline.
// - armShort, poll: FSM.scala:141-150 (`FixedRateMode`) and
//   LightArrayRevolverScheduler.scala:143-170 (the next delay is the interval
//   less the drift, at least 1 ns).
//
// What differs from Pekko on purpose:
// - `floor` has no counterpart in Pekko, where every timer is a task on the
//   wheel. The executor here holds the deadlines in an index of its own, so
//   that a system without threads can fire them, and the floor spares it a
//   look at the index.
// - `replaceClock` and `switchClockDuringTick` have no counterpart: Pekko's
//   clock is `System.nanoTime` for the life of the scheduler. Here a platform
//   or a test may install a clock, and pending deadlines keep the delay left.
// - `phase` starts at the first look or reservation, not when the scheduler is
//   built (LightArrayRevolverScheduler.scala:218), because the clock may be
//   installed after that.
// - A repeat whose remaining delay is shorter than a tick waits for a reading
//   at or past that delay. Pekko's `checkQueue` runs it at the next look at the
//   queue, whatever the reading (line 289). An executor driven by hand at one
//   reading would otherwise deliver without end. Recorded in
//   docs/pekko-differences/36-fsm-short-fixed-rate.yaml.
module executor_timer_deadline {
  pure val DefaultTick = 10
  pure val MaxTicks = 2147483647
  // The floor of an executor without timers.
  pure val NoFloor = 1000000000
  type Phase = Unstarted | Started(int)
  type Deadline = Refused | Accepted(int)
  type Pair = NoPair | Reserved({ delay: int, schedulerAt: Deadline, receiveAt: Deadline })
  type Repeat = Off | Armed({
    period: int,
    firstExpected: int,
    nextExpected: int,
    deadline: int,
    sent: int,
    lastSentAt: int,
  })
  type State = {
    now: int,
    tick: int,
    phase: Phase,
    pair: Pair,
    repeat: Repeat,
    switchedTickFired: bool,
    switchedTickExpected: bool,
    floor: int,
  }
  var s: State

  pure def phaseAt(phase: Phase, at: int): int =
    match phase {
      | Unstarted => at
      | Started(origin) => origin
    }

  pure def rounded(delay: int, tick: int): int = (delay + tick - 1) / tick * tick

  pure def wheelDeadline(origin: int, at: int, delay: int, tick: int): int =
    origin + rounded(at - origin, tick) + rounded(delay, tick)

  pure def fitsOnWheel(delay: int, tick: int): bool = (delay + tick - 1) / tick <= MaxTicks

  pure def maxInt(a: int, b: int): int = if (a > b) a else b
  pure def minInt(a: int, b: int): int = if (a < b) a else b

  pure def moveDeadline(deadline: int, before: int, after: int): int =
    after + maxInt(deadline - before, 0)

  action initWithTick(tick: int): bool =
    s' = {
      now: 0,
      tick: tick,
      phase: Unstarted,
      pair: NoPair,
      repeat: Off,
      switchedTickFired: false,
      switchedTickExpected: false,
      floor: NoFloor,
    }

  action init = initWithTick(DefaultTick)

  action startWheel = all {
    s.phase == Unstarted,
    s' = { ...s, phase: Started(s.now) },
  }

  action reservePair(delay: int): bool = {
    val origin = phaseAt(s.phase, s.now)
    val schedulerAt = wheelDeadline(origin, s.now, delay, s.tick)
    val receiveAt = wheelDeadline(origin, s.now, delay, s.tick)
    val scheduler = if (fitsOnWheel(delay, s.tick)) Accepted(schedulerAt) else Refused
    val receive = if (fitsOnWheel(delay, s.tick)) Accepted(receiveAt) else Refused
    s' = { ...s, phase: Started(origin), pair: Reserved({ delay: delay, schedulerAt: scheduler, receiveAt: receive }) }
  }

  action armShort(period: int): bool = {
    val origin = phaseAt(s.phase, s.now)
    val expected = s.now + period
    val deadline = wheelDeadline(origin, s.now, period, s.tick)
    all {
      s.repeat == Off,
      period > 0 and period < s.tick,
      s' = { ...s, phase: Started(origin), repeat: Armed({
        period: period, firstExpected: expected, nextExpected: expected,
        deadline: deadline, sent: 0, lastSentAt: s.now,
      }), floor: minInt(s.floor, deadline) },
    }
  }

  val due = match s.repeat {
    | Off => false
    | Armed(timer) => timer.deadline <= s.now
  }

  // A look whose floor is later than the clock finds nothing and takes no
  // lock; one that looks fires the timer and sets the floor to its next
  // deadline.
  action poll = match s.repeat {
    | Off => all { false, s' = s }
    | Armed(timer) => {
      val expected = timer.nextExpected + timer.period
      val deadline = s.now + maxInt(expected - s.now, 1)
      all {
        due,
        if (s.floor <= s.now)
          s' = { ...s, repeat: Armed({ ...timer,
            nextExpected: expected, deadline: deadline, sent: timer.sent + 1, lastSentAt: s.now,
          }), floor: deadline }
        else s' = s,
      }
    }
  }

  action cancel = all { s.repeat != Off, s' = { ...s, repeat: Off } }

  action advance(by: int): bool = s' = { ...s, now: s.now + by }

  pure def moveReservation(deadline: Deadline, before: int, after: int): Deadline =
    match deadline {
      | Refused => Refused
      | Accepted(value) => Accepted(moveDeadline(value, before, after))
    }

  pure def withClock(state: State, at: int): State = {
    val shift = at - state.now
    val phase = match state.phase {
      | Unstarted => Unstarted
      | Started(origin) => Started(origin + shift)
    }
    val pair = match state.pair {
      | NoPair => NoPair
      | Reserved(pair) => Reserved({
        ...pair,
        schedulerAt: moveReservation(pair.schedulerAt, state.now, at),
        receiveAt: moveReservation(pair.receiveAt, state.now, at),
      })
    }
    val repeat = match state.repeat {
      | Off => Off
      | Armed(timer) => Armed({ ...timer,
        firstExpected: timer.firstExpected + shift, nextExpected: timer.nextExpected + shift,
        deadline: moveDeadline(timer.deadline, state.now, at), lastSentAt: timer.lastSentAt + shift,
      })
    }
    val floor = match repeat {
      | Off => state.floor
      | Armed(timer) => minInt(state.floor, timer.deadline)
    }
    { ...state, now: at, phase: phase, pair: pair, repeat: repeat, floor: floor }
  }

  action replaceClock(at: int): bool = s' = withClock(s, at)

  pure def schedulerFiredAt(pair: Pair, reading: int): bool =
    match pair {
      | NoPair => false
      | Reserved(p) => match p.schedulerAt {
        | Refused => false
        | Accepted(deadline) => deadline <= reading
      }
    }

  // The tick samples the old clock before the switch, then uses the new reading
  // to check the pending task's rebased deadline.
  action switchClockDuringTick(at: int): bool = {
    val moved = withClock(s, at)
    val tickReading = at
    val fired = schedulerFiredAt(moved.pair, tickReading)
    val expected = schedulerFiredAt(moved.pair, at)
    s' = {
      ...moved,
      phase: Started(phaseAt(moved.phase, at)),
      switchedTickFired: fired,
      switchedTickExpected: expected,
    }
  }

  // Negative-control bug actions (#1905).
  action armShortBugKeepsTheFloor(period: int): bool = {
    val origin = phaseAt(s.phase, s.now)
    val expected = s.now + period
    all {
      s.repeat == Off,
      period > 0 and period < s.tick,
      s' = { ...s, phase: Started(origin), repeat: Armed({
        period: period, firstExpected: expected, nextExpected: expected,
        deadline: wheelDeadline(origin, s.now, period, s.tick), sent: 0, lastSentAt: s.now,
      }) },
    }
  }
  action reservePairBugOwnPhase(delay: int): bool = {
    val origin = phaseAt(s.phase, s.now)
    val schedulerAt = wheelDeadline(origin, s.now, delay, s.tick)
    val receiveAt = wheelDeadline(s.now, s.now, delay, s.tick)
    val scheduler = if (fitsOnWheel(delay, s.tick)) Accepted(schedulerAt) else Refused
    val receiveRes = if (fitsOnWheel(delay, s.tick)) Accepted(receiveAt) else Refused
    s' = { ...s, phase: Started(origin), pair: Reserved({ delay: delay, schedulerAt: scheduler, receiveAt: receiveRes }) }
  }

  action pollBugSameReading = match s.repeat {
    | Off => all { false, s' = s }
    | Armed(timer) => {
      val nextExp = timer.nextExpected + timer.period
      val deadline = s.now + maxInt(nextExp - s.now, 0)
      all {
        due,
        s' = { ...s, repeat: Armed({ ...timer,
          nextExpected: nextExp, deadline: deadline, sent: timer.sent + 1, lastSentAt: s.now,
        }) },
      }
    }
  }

  action pollBugDriftingOccurrence = match s.repeat {
    | Off => all { false, s' = s }
    | Armed(timer) => {
      val drifted = s.now + timer.period
      val deadline = s.now + maxInt(drifted - s.now, 1)
      all {
        due,
        s' = { ...s, repeat: Armed({ ...timer,
          nextExpected: drifted, deadline: deadline, sent: timer.sent + 1, lastSentAt: s.now,
        }) },
      }
    }
  }

  action switchClockDuringTickBugStaleReading(at: int): bool = {
    val moved = withClock(s, at)
    val staleReading = s.now
    val fired = schedulerFiredAt(moved.pair, staleReading)
    val expected = schedulerFiredAt(moved.pair, at)
    s' = {
      ...moved,
      phase: Started(phaseAt(moved.phase, at)),
      switchedTickFired: fired,
      switchedTickExpected: expected,
    }
  }

  action step = any {
    startWheel,
    { nondet delay = Set(1, 10, 11).oneOf(); reservePair(delay) },
    { nondet period = Set(1, 3, 9).oneOf(); armShort(period) },
    { nondet by = Set(1, 3, 10, 35).oneOf(); advance(by) },
    { nondet at = Set(0, 1, 100).oneOf(); replaceClock(at) },
    { nondet at = Set(0, 1, 100).oneOf(); switchClockDuringTick(at) },
    poll,
    cancel,
  }

  // The walks of the replay that the general step seldom reaches: the longest
  // delay of a tick that is not the default one, and a clock switch while the
  // pair is pending.
  action initSlowTick = initWithTick(20)

  action limitStep = any {
    { nondet delay = Set(MaxTicks * 20, (MaxTicks + 1) * 20).oneOf(); reservePair(delay) },
    poll,
  }

  action switchStep = any {
    { nondet delay = Set(1, 10, 11).oneOf(); reservePair(delay) },
    { nondet by = Set(1, 3, 9).oneOf(); advance(by) },
    { nondet at = Set(0, 1, 100).oneOf(); switchClockDuringTick(at) },
    poll,
  }

  val sameDelayOnSameWheel = match s.pair {
    | NoPair => true
    | Reserved(pair) => pair.schedulerAt == pair.receiveAt
  }

  val shortTimerNeedsALaterReading = match s.repeat {
    | Off => true
    | Armed(timer) => timer.sent > 0 implies timer.deadline > timer.lastSentAt
  }

  val shortTimerKeepsNominalOccurrences = match s.repeat {
    | Off => true
    | Armed(timer) => timer.nextExpected == timer.firstExpected + timer.sent * timer.period
  }

  val switchedTickMatchesRebasedDeadline = s.switchedTickFired == s.switchedTickExpected
  // The floor is never later than an indexed deadline, so a look at or after
  // the deadline finds the timer (#2322).
  val floorCoversTheShortTimer = match s.repeat {
    | Off => true
    | Armed(timer) => s.floor <= timer.deadline
  }

  val invariant =
    sameDelayOnSameWheel
    and shortTimerNeedsALaterReading
    and shortTimerKeepsNominalOccurrences
    and switchedTickMatchesRebasedDeadline
    and floorCoversTheShortTimer

  run sharedPhaseTest = init
    .then(startWheel).then(advance(3)).then(reservePair(10))
    .expect(s.pair == Reserved({ delay: 10, schedulerAt: Accepted(20), receiveAt: Accepted(20) }) and invariant)

  run executorStartsWheelAndClockSwitchPreservesPhaseTest = init
    .then(armShort(3)).then(advance(3)).then(replaceClock(100)).then(reservePair(10))
    .expect(s.pair == Reserved({ delay: 10, schedulerAt: Accepted(117), receiveAt: Accepted(117) }) and invariant)
    .then(advance(7)).then(poll).expect(not(due) and invariant)

  run shortPeriodCatchUpAndCancelTest = init
    .then(armShort(3)).then(advance(9)).expect(not(due))
    .then(advance(1)).then(poll).expect(not(due) and invariant)
    .then(advance(1)).then(poll).expect(not(due) and invariant)
    .then(cancel).then(advance(100)).expect(not(due) and invariant)

  run roundsReceiveTimeoutTest = init
    .then(reservePair(1))
    .expect(s.pair == Reserved({ delay: 1, schedulerAt: Accepted(10), receiveAt: Accepted(10) }))

  run clockSwitchDuringTickTest = init
    .then(reservePair(10)).then(advance(9)).then(switchClockDuringTick(0))
    .expect(not(s.switchedTickFired))

  run acceptsConfiguredLimitTest = initWithTick(20)
    .then(reservePair(MaxTicks * 20))
    .expect(s.pair == Reserved({ delay: MaxTicks * 20, schedulerAt: Accepted(MaxTicks * 20),
      receiveAt: Accepted(MaxTicks * 20) }))

  run rejectsAboveConfiguredLimitTest = initWithTick(20)
    .then(reservePair((MaxTicks + 1) * 20))
    .expect(s.pair == Reserved({ delay: (MaxTicks + 1) * 20, schedulerAt: Refused, receiveAt: Refused }))

  run bugReceiveOwnPhaseTest = init
    .then(startWheel).then(advance(3)).then(reservePairBugOwnPhase(10))
    .expect(not(sameDelayOnSameWheel) and not(invariant))

  run bugShortTimerSameReadingTest = init
    .then(armShort(3)).then(advance(10)).then(pollBugSameReading)
    .expect(not(shortTimerNeedsALaterReading) and not(invariant))

  run bugShortTimerDriftingOccurrenceTest = init
    .then(armShort(3)).then(advance(10)).then(pollBugDriftingOccurrence)
    .expect(not(shortTimerKeepsNominalOccurrences) and not(invariant))

  // The floor follows the short timer: arming lowers it, a look moves it to
  // the next deadline, and a cancel leaves it below every deadline.
  run floorFollowsTheShortTimerTest = init
    .then(armShort(3)).expect(s.floor == 10 and invariant)
    .then(advance(10)).then(poll).expect(s.floor == 11 and invariant)
    .then(cancel).then(advance(100)).expect(s.floor == 11 and invariant)
  // Negative control (#2322): arming does not lower the floor, so the look at
  // the deadline finds nothing and the timer is not delivered.
  run bugArmKeepsTheFloorTest = init
    .then(armShortBugKeepsTheFloor(3)).expect(not(floorCoversTheShortTimer) and not(invariant))
    .then(advance(10)).then(poll).expect(due)
  run bugClockSwitchStaleReadingTest = init
    .then(reservePair(10)).then(advance(9)).then(switchClockDuringTickBugStaleReading(0))
    .expect(s.switchedTickFired and not(switchedTickMatchesRebasedDeadline) and not(invariant))
}
