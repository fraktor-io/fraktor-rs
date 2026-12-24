// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface

// Deadline arithmetic shared by the public wheel and the Executor (#587).
// The wheel holds a task of the scheduler and a fixed-rate timer of a machine
// (#588). The executor's index holds a receive timeout. Time is an integer.
// Clock readings between replacements only increase. The FSM lifecycle and
// mailbox delivery are covered by fsm_named_timers.qnt and fsm_timing.qnt.
// The executor looks for due deadlines only when their floor is at or before
// the clock (#2322). Every deadline it indexes lowers the floor, a clock switch
// lowers it to the rebased deadline, and a look sets it to the earliest deadline
// left; a cancel leaves it lower than any deadline.
//
// `invariant` is proved by induction, for walks of any length
// (`executor_timer_deadline_induction`, below).
//
// Pekko v2.0.0, actor/src/main/scala/org/apache/pekko/actor:
// - rounded, wheelDeadline: LightArrayRevolverScheduler.scala:181-186
//   (`scheduleOnce` rounds the delay up) and 285-305 (`checkQueue` rounds the
//   time since `start` up and adds the ticks).
// - fitsOnWheel: LightArrayRevolverScheduler.scala:248-253 (`checkMaxDelay`).
// - the receive timeout of the pair: dungeon/ReceiveTimeout.scala:74-78, a
//   `scheduleOnce` like any other, so both of the pair share one deadline.
// - armRepeat, sendsAgain: FSM.scala:141-150 (`FixedRateMode`) and
//   LightArrayRevolverScheduler.scala:143-170 (the next delay is the interval
//   less the drift, at least 1 ns) and 223-240 (a delay is cut down to whole
//   ticks).
// - drive: LightArrayRevolverScheduler.scala:331-369 (`nextTick` steps through
//   the ticks up to the clock, and then looks at the queue) and 285-305 (a task
//   with no tick left runs in that look).
//
// What differs from Pekko on purpose:
// - `floor` has no counterpart in Pekko, where a receive timeout is a task on
//   the wheel. The executor here holds these deadlines in an index of its own,
//   and the floor spares it a look at the index. Recorded in
//   docs/pekko-differences/36-deadline-table-per-system.yaml.
// - `replaceClock` and `switchClockDuringTick` have no counterpart: Pekko's
//   clock is `System.nanoTime` for the life of the scheduler. Here a platform
//   or a test may install a clock, and pending deadlines keep the delay left.
// - `phase` starts at the first look or reservation, not when the scheduler is
//   built (LightArrayRevolverScheduler.scala:218), because the clock may be
//   installed after that.
// - A drive is one look at the queue. Pekko's thread looks at it before each
//   sleep. A task that it runs in one look and that has no tick left again waits
//   for the next look in both.
module executor_timer_deadline {
  pure val DefaultTick = 10
  pure val SlowTick = 20
  pure val Ticks = Set(DefaultTick, SlowTick)
  pure val MaxTicks = 2147483647
  // The floor of an executor without deadlines.
  pure val NoFloor = 1000000000
  type Phase = Unstarted | Started(int)
  type Deadline = Refused | Accepted(int)
  // `timedOut` says whether the executor has delivered the receive timeout.
  type Pair = NoPair | Reserved({ delay: int, schedulerAt: Deadline, receiveAt: Deadline, timedOut: bool })
  // The wheel holds a repeating timer at a tick, or in its queue when the timer
  // has no whole tick left.
  type Place = AtTick(int) | InQueue
  type Timer = { period: int, firstExpected: int, nextExpected: int, place: Place, sent: int }
  type Repeat = Off | Armed(Timer)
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
  // The mistake of a negative control (#1905).
  type Defect = NoDefect | ReceiveHasItsOwnPhase | KeepsTheFloor | RoundsTheRestUp | DriftsWithTheClock | ReadsTheOldClock
  var s: State

  pure def phaseAt(phase: Phase, at: int): int =
    match phase {
      | Unstarted => at
      | Started(origin) => origin
    }

  // Time cut down to whole ticks. The solver divides by a number that stands in
  // the model much faster than by a field of the state.
  pure def wholeTicks(time: int, tick: int): int =
    if (tick == SlowTick) time / SlowTick * SlowTick else time / DefaultTick * DefaultTick

  pure def rounded(time: int, tick: int): int = wholeTicks(time + tick - 1, tick)

  // The tick that comes at or after `at`.
  pure def tickFrom(origin: int, at: int, tick: int): int = origin + rounded(at - origin, tick)

  pure def wheelDeadline(origin: int, at: int, delay: int, tick: int): int =
    tickFrom(origin, at, tick) + rounded(delay, tick)

  pure def fitsOnWheel(delay: int, tick: int): bool = rounded(delay, tick) <= MaxTicks * tick

  pure def maxInt(a: int, b: int): int = if (a > b) a else b
  pure def minInt(a: int, b: int): int = if (a < b) a else b

  pure def moveDeadline(deadline: int, before: int, after: int): int =
    after + maxInt(deadline - before, 0)

  pure def isDue(deadline: Deadline, now: int): bool =
    match deadline {
      | Refused => false
      | Accepted(at) => at <= now
    }

  // The deadlines in the executor's index.
  pure def indexed(pair: Pair): Set[int] =
    match pair {
      | NoPair => Set()
      | Reserved(reserved) => match reserved.receiveAt {
        | Refused => Set()
        | Accepted(at) => if (reserved.timedOut) Set() else Set(at)
      }
    }

  // `floor`, or the earliest deadline in the executor's index before it. (Apalache
  // takes no operator by its name in a fold.)
  pure def floorWith(floor: int, pair: Pair): int =
    indexed(pair).fold(floor, (least, deadline) => minInt(least, deadline))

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

  action reservePairWith(delay: int, defect: Defect): bool = {
    val origin = phaseAt(s.phase, s.now)
    val receiveOrigin = if (defect == ReceiveHasItsOwnPhase) s.now else origin
    val schedulerAt = wheelDeadline(origin, s.now, delay, s.tick)
    val receiveAt = wheelDeadline(receiveOrigin, s.now, delay, s.tick)
    val scheduler = if (fitsOnWheel(delay, s.tick)) Accepted(schedulerAt) else Refused
    val receive = if (fitsOnWheel(delay, s.tick)) Accepted(receiveAt) else Refused
    val pair = Reserved({ delay: delay, schedulerAt: scheduler, receiveAt: receive, timedOut: false })
    s' = {
      ...s,
      phase: Started(origin),
      pair: pair,
      floor: if (defect == KeepsTheFloor) s.floor else floorWith(s.floor, pair),
    }
  }

  action reservePair(delay: int): bool = reservePairWith(delay, NoDefect)

  action armRepeat(period: int): bool = {
    val origin = phaseAt(s.phase, s.now)
    val expected = s.now + period
    all {
      s.repeat == Off,
      period > 0,
      s' = { ...s, phase: Started(origin), repeat: Armed({
        period: period, firstExpected: expected, nextExpected: expected,
        place: AtTick(wheelDeadline(origin, s.now, period, s.tick)), sent: 0,
      }) },
    }
  }

  // The timer sends its message, and the wheel files it for the next one.
  pure def sendsAgain(timer: Timer, state: State, defect: Defect): Timer = {
    pure val expected = (if (defect == DriftsWithTheClock) state.now else timer.nextExpected) + timer.period
    pure val left = wholeTicks(maxInt(expected - state.now, 0), state.tick)
    pure val rest = if (defect == RoundsTheRestUp) maxInt(left, state.tick) else left
    pure val tickAt = tickFrom(phaseAt(state.phase, state.now), state.now, state.tick) + rest
    {
      ...timer,
      nextExpected: expected,
      place: if (rest == 0) InQueue else AtTick(tickAt),
      sent: timer.sent + 1,
    }
  }

  // The wheel steps through its ticks up to the clock, and then it looks at its
  // queue. So a timer that comes due at a tick and has no tick left then sends
  // twice in this drive.
  pure def driven(timer: Timer, state: State, defect: Defect): Timer = {
    pure val stepped = match timer.place {
      | AtTick(at) => if (at <= state.now) sendsAgain(timer, state, defect) else timer
      | InQueue => timer
    }
    if (stepped.place == InQueue) sendsAgain(stepped, state, defect) else stepped
  }

  // One drive of the system. The executor's look at its index takes no lock
  // when the floor is later than the clock.
  action driveWith(defect: Defect): bool = {
    val looks = s.floor <= s.now
    val pair = match s.pair {
      | NoPair => NoPair
      | Reserved(reserved) =>
          Reserved({ ...reserved, timedOut: reserved.timedOut or (looks and isDue(reserved.receiveAt, s.now)) })
    }
    s' = {
      ...s,
      pair: pair,
      repeat: match s.repeat {
        | Off => Off
        | Armed(timer) => Armed(driven(timer, s, defect))
      },
      floor: if (looks) floorWith(NoFloor, pair) else s.floor,
    }
  }

  action drive = driveWith(NoDefect)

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
        place: match timer.place {
          | AtTick(tickAt) => AtTick(tickAt + shift)
          | InQueue => InQueue
        },
      })
    }
    { ...state, now: at, phase: phase, pair: pair, repeat: repeat, floor: floorWith(state.floor, pair) }
  }

  action replaceClock(at: int): bool = s' = withClock(s, at)

  pure def schedulerFiredAt(pair: Pair, reading: int): bool =
    match pair {
      | NoPair => false
      | Reserved(p) => isDue(p.schedulerAt, reading)
    }

  // The tick samples the old clock before the switch, then uses the new reading
  // to check the pending task's rebased deadline.
  action switchClockDuringTickWith(at: int, defect: Defect): bool = {
    val moved = withClock(s, at)
    val tickReading = if (defect == ReadsTheOldClock) s.now else at
    s' = {
      ...moved,
      phase: Started(phaseAt(moved.phase, at)),
      switchedTickFired: schedulerFiredAt(moved.pair, tickReading),
      switchedTickExpected: schedulerFiredAt(moved.pair, at),
    }
  }

  action switchClockDuringTick(at: int): bool = switchClockDuringTickWith(at, NoDefect)

  // Periods below a tick, and one of more than a tick, whose nominal times
  // decide on which tick it goes on.
  pure val Periods = Set(1, 3, 9, 15)

  action step = any {
    startWheel,
    { nondet delay = Set(1, 10, 11).oneOf(); reservePair(delay) },
    { nondet period = Periods.oneOf(); armRepeat(period) },
    { nondet by = Set(1, 3, 10, 35).oneOf(); advance(by) },
    { nondet at = Set(0, 1, 100).oneOf(); replaceClock(at) },
    { nondet at = Set(0, 1, 100).oneOf(); switchClockDuringTick(at) },
    drive,
    cancel,
  }

  // The walks of the replay that the general step seldom reaches: a repeating
  // timer over many drives, the longest delay of a tick that is not the default
  // one, and a clock switch while the pair is pending.
  action repeatStep = any {
    { nondet period = Periods.oneOf(); armRepeat(period) },
    { nondet by = Set(1, 3, 10, 35).oneOf(); advance(by) },
    { nondet at = Set(0, 1, 100).oneOf(); replaceClock(at) },
    drive,
  }

  action initSlowTick = initWithTick(SlowTick)

  action limitStep = any {
    { nondet delay = Set(MaxTicks * SlowTick, (MaxTicks + 1) * SlowTick).oneOf(); reservePair(delay) },
    drive,
  }

  action switchStep = any {
    { nondet delay = Set(1, 10, 11).oneOf(); reservePair(delay) },
    { nondet by = Set(1, 3, 9).oneOf(); advance(by) },
    { nondet at = Set(0, 1, 100).oneOf(); switchClockDuringTick(at) },
    drive,
  }

  val sameDelayOnSameWheel = match s.pair {
    | NoPair => true
    | Reserved(pair) => pair.schedulerAt == pair.receiveAt
  }

  // `sent` times the period, written out for the solver like `wholeTicks`.
  pure def timesPeriod(sent: int, period: int): int =
    if (period == 1) sent else if (period == 3) sent * 3 else if (period == 9) sent * 9 else sent * 15

  val repeatKeepsNominalOccurrences = match s.repeat {
    | Off => true
    | Armed(timer) => timer.nextExpected == timer.firstExpected + timesPeriod(timer.sent, timer.period)
  }

  // Once it has sent, a timer goes on less than a tick after its nominal time.
  val repeatIsLessThanATickLate = match s.repeat {
    | Off => true
    | Armed(timer) => match timer.place {
      | AtTick(at) => timer.sent > 0 implies at < timer.nextExpected + s.tick
      | InQueue => true
    }
  }

  val switchedTickMatchesRebasedDeadline = s.switchedTickFired == s.switchedTickExpected
  // The floor is never later than an indexed deadline, so a look at or after
  // the deadline finds the receive timeout (#2322).
  val floorCoversTheReceiveTimeout = indexed(s.pair).forall(at => s.floor <= at)

  val invariant =
    sameDelayOnSameWheel
    and repeatKeepsNominalOccurrences
    and repeatIsLessThanATickLate
    and switchedTickMatchesRebasedDeadline
    and floorCoversTheReceiveTimeout

  def reservedFor(delay: int, deadline: Deadline): bool =
    s.pair == Reserved({ delay: delay, schedulerAt: deadline, receiveAt: deadline, timedOut: false })
  val sent = match s.repeat {
    | Off => 0
    | Armed(timer) => timer.sent
  }
  val waitsFor = match s.repeat {
    | Off => Set()
    | Armed(timer) => Set(timer.place)
  }

  run sharedPhaseTest = init
    .then(startWheel).then(advance(3)).then(reservePair(10))
    .expect(reservedFor(10, Accepted(20)) and invariant)

  run executorStartsWheelAndClockSwitchPreservesPhaseTest = init
    .then(armRepeat(3)).then(advance(3)).then(replaceClock(100)).then(reservePair(10))
    .expect(reservedFor(10, Accepted(117)) and waitsFor == Set(AtTick(107)) and invariant)
    .then(advance(7)).then(drive).expect(sent == 2 and invariant)

  // A period below a tick leaves no tick to wait for, whatever the clock reads.
  run shortPeriodSendsInEveryDriveTest = init
    .then(armRepeat(3)).then(advance(9)).then(drive).expect(sent == 0 and invariant)
    .then(advance(1)).then(drive).expect(sent == 2 and waitsFor == Set(InQueue) and invariant)
    .then(3.reps(_ => drive)).expect(sent == 5 and invariant)
    .then(cancel).then(advance(100)).then(drive).expect(s.repeat == Off and invariant)

  // The timer of 15 is due at 15, 30, 45. The drive at 35 sends for the first two
  // and files the third for the tick after 45.
  run longPeriodKeepsItsNominalTimesTest = init
    .then(armRepeat(15)).then(advance(35)).then(drive)
    .expect(sent == 2 and waitsFor == Set(AtTick(50)) and invariant)

  run roundsReceiveTimeoutTest = init.then(reservePair(1)).expect(reservedFor(1, Accepted(10)))

  run clockSwitchDuringTickTest = init
    .then(reservePair(10)).then(advance(9)).then(switchClockDuringTick(0))
    .expect(not(s.switchedTickFired))

  run acceptsConfiguredLimitTest = initWithTick(20)
    .then(reservePair(MaxTicks * 20)).expect(reservedFor(MaxTicks * 20, Accepted(MaxTicks * 20)))

  run rejectsAboveConfiguredLimitTest = initWithTick(20)
    .then(reservePair((MaxTicks + 1) * 20)).expect(reservedFor((MaxTicks + 1) * 20, Refused))

  // The floor follows the receive timeout: a reservation lowers it, a look finds
  // the timeout and moves it to the next deadline, of which there is none here.
  run floorFollowsTheReceiveTimeoutTest = init
    .then(reservePair(10)).expect(s.floor == 10 and invariant)
    .then(advance(9)).then(drive).expect(s.floor == 10 and indexed(s.pair) == Set(10) and invariant)
    .then(advance(1)).then(drive).expect(s.floor == NoFloor and indexed(s.pair) == Set() and invariant)

  run bugReceiveOwnPhaseTest = init
    .then(startWheel).then(advance(3)).then(reservePairWith(10, ReceiveHasItsOwnPhase))
    .expect(not(sameDelayOnSameWheel) and not(invariant))

  run bugRestIsRoundedUpTest = init
    .then(armRepeat(3)).then(advance(10)).then(driveWith(RoundsTheRestUp))
    .expect(sent == 1 and not(repeatIsLessThanATickLate) and not(invariant))

  run bugDriftingOccurrenceTest = init
    .then(armRepeat(15)).then(advance(35)).then(driveWith(DriftsWithTheClock))
    .expect(sent == 1 and not(repeatKeepsNominalOccurrences) and not(invariant))

  // Negative control (#2322): a reservation does not lower the floor, so the look
  // at the deadline finds nothing and the timeout is not delivered.
  run bugReservationKeepsTheFloorTest = init
    .then(reservePairWith(10, KeepsTheFloor)).expect(not(floorCoversTheReceiveTimeout) and not(invariant))
    .then(advance(10)).then(drive).expect(indexed(s.pair) == Set(10))

  run bugClockSwitchStaleReadingTest = init
    .then(reservePair(10)).then(advance(9)).then(switchClockDuringTickWith(0, ReadsTheOldClock))
    .expect(s.switchedTickFired and not(switchedTickMatchesRebasedDeadline) and not(invariant))

  // Any state at all, with one of the ticks and periods of the model. The proof
  // by induction starts here.
  action initAnywhere = {
    nondet now = Int.oneOf()
    nondet tick = Ticks.oneOf()
    nondet started = Bool.oneOf()
    nondet origin = Int.oneOf()
    nondet hasPair = Bool.oneOf()
    nondet delay = Int.oneOf()
    nondet schedulerFits = Bool.oneOf()
    nondet schedulerAt = Int.oneOf()
    nondet receiveFits = Bool.oneOf()
    nondet receiveAt = Int.oneOf()
    nondet timedOut = Bool.oneOf()
    nondet repeats = Bool.oneOf()
    nondet period = Periods.oneOf()
    nondet firstExpected = Int.oneOf()
    nondet nextExpected = Int.oneOf()
    nondet queued = Bool.oneOf()
    nondet tickAt = Int.oneOf()
    nondet sentBefore = Int.oneOf()
    nondet fired = Bool.oneOf()
    nondet expected = Bool.oneOf()
    nondet floor = Int.oneOf()
    s' = {
      now: now,
      tick: tick,
      phase: if (started) Started(origin) else Unstarted,
      pair: if (hasPair) Reserved({
        delay: delay,
        schedulerAt: if (schedulerFits) Accepted(schedulerAt) else Refused,
        receiveAt: if (receiveFits) Accepted(receiveAt) else Refused,
        timedOut: timedOut,
      }) else NoPair,
      repeat: if (repeats) Armed({
        period: period, firstExpected: firstExpected, nextExpected: nextExpected,
        place: if (queued) InQueue else AtTick(tickAt), sent: sentBefore,
      }) else Off,
      switchedTickFired: fired,
      switchedTickExpected: expected,
      floor: floor,
    }
  }

  // What `initAnywhere` takes for granted, so the proof has to show it as well.
  val ticksAndPeriodsAreOfTheModel = Ticks.contains(s.tick) and (match s.repeat {
    | Off => true
    | Armed(timer) => Periods.contains(timer.period)
  })
}

// The proof by induction, for walks of any length. A trace starts in one of the
// first states, or in any state at all. From such a state that keeps the
// invariant, the model takes one step of any of its walks.
module executor_timer_deadline_induction {
  import executor_timer_deadline as deadline

  // The trace has started in any state, and has not taken its step.
  var isAnywhere: bool

  action init = any {
    all { isAnywhere' = false, deadline::init },
    all { isAnywhere' = false, deadline::initSlowTick },
    all { isAnywhere' = true, deadline::initAnywhere },
  }

  action step = all {
    isAnywhere,
    deadline::invariant,
    isAnywhere' = false,
    any { deadline::step, deadline::repeatStep, deadline::limitStep, deadline::switchStep },
  }

  // `isAnywhere or ...`. The checker takes the parts of a `forall` one by one,
  // which is quicker.
  val invariant = (if (isAnywhere) Set() else Set(true)).forall(_ =>
    deadline::invariant and deadline::ticksAndPeriodsAreOfTheModel)
}
