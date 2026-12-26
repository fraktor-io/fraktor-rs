// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface

// When a task of the scheduler, a receive timeout and a fixed-rate timer of a
// machine come (#587, #588). Time is an integer. The clock readings only
// increase. The FSM lifecycle and mailbox delivery are covered by
// fsm_named_timers_contract.qnt and fsm_timing_contract.qnt. How the executor
// finds a due receive timeout is internal: ../impl/timer_floor_impl.qnt.
//
// `invariant` is proved by induction, for walks of any length
// (`executor_timer_deadline_induction`, below).
//
// Pekko v2.0.0, actor/src/main/scala/org/apache/pekko/actor:
// - the wheel counts its ticks from 0, when the scheduler is built:
//   LightArrayRevolverScheduler.scala:218 (`start`).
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
//   with no tick left runs in that look). Pekko's thread looks at the queue
//   before each sleep, and a drive is one such look. A task that runs in one look
//   and has no tick left again waits for the next look.
//
// The steps of `stepWith` with a defect are the negative controls of the replay.
// None of them is part of `step`.
module executor_timer_deadline {
  pure val DefaultTick = 10
  pure val SlowTick = 20
  pure val Ticks = Set(DefaultTick, SlowTick)
  pure val MaxTicks = 2147483647
  type Deadline = Refused | Accepted(int)
  // `timedOut` says whether the receive timeout has been delivered.
  type Pair = NoPair | Reserved({ delay: int, schedulerAt: Deadline, receiveAt: Deadline, timedOut: bool })
  // The wheel holds a repeating timer at a tick, or in its queue when the timer
  // has no whole tick left.
  type Place = AtTick(int) | InQueue
  type Timer = { period: int, firstExpected: int, nextExpected: int, place: Place, sent: int }
  type Repeat = Off | Armed(Timer)
  type State = {
    now: int,
    tick: int,
    pair: Pair,
    repeat: Repeat,
  }
  // The mistake of a negative control (#1905).
  type Defect =
    | NoDefect
    // The receive timeout takes its own phase instead of the wheel's.
    | ReceiveHasItsOwnPhase
    // The receive timeout is not rounded up to the tick.
    | ReceiveIsNotRounded
    // The receive timeout takes a delay that the wheel refuses.
    | ReceiveHasNoLimit
    // The longest delay ignores the configured tick.
    | LimitIgnoresTheTick
    // A timer with less than a tick left waits for the next tick, instead of the
    // next look at the wheel.
    | RoundsTheRestUp
    // The next occurrence drifts with the reading instead of the nominal grid.
    | DriftsWithTheClock
  var s: State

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

  pure def isDue(deadline: Deadline, now: int): bool =
    match deadline {
      | Refused => false
      | Accepted(at) => at <= now
    }

  action initWithTick(tick: int): bool =
    s' = {
      now: 0,
      tick: tick,
      pair: NoPair,
      repeat: Off,
    }

  action init = initWithTick(DefaultTick)

  action reservePairWith(delay: int, defect: Defect): bool = {
    val limitTick = if (defect == LimitIgnoresTheTick) DefaultTick else s.tick
    val fits = fitsOnWheel(delay, limitTick)
    val receiveOrigin = if (defect == ReceiveHasItsOwnPhase) s.now else 0
    val receiveAt =
      if (defect == ReceiveIsNotRounded) s.now + delay else wheelDeadline(receiveOrigin, s.now, delay, s.tick)
    s' = {
      ...s,
      pair: Reserved({
        delay: delay,
        schedulerAt: if (fits) Accepted(wheelDeadline(0, s.now, delay, s.tick)) else Refused,
        receiveAt: if (fits or defect == ReceiveHasNoLimit) Accepted(receiveAt) else Refused,
        timedOut: false,
      }),
    }
  }

  action reservePair(delay: int): bool = reservePairWith(delay, NoDefect)

  action armRepeat(period: int): bool = {
    val expected = s.now + period
    all {
      s.repeat == Off,
      period > 0,
      s' = { ...s, repeat: Armed({
        period: period, firstExpected: expected, nextExpected: expected,
        place: AtTick(wheelDeadline(0, s.now, period, s.tick)), sent: 0,
      }) },
    }
  }

  // The timer sends its message, and the wheel files it for the next one.
  pure def sendsAgain(timer: Timer, state: State, defect: Defect): Timer = {
    pure val expected = (if (defect == DriftsWithTheClock) state.now else timer.nextExpected) + timer.period
    pure val left = wholeTicks(maxInt(expected - state.now, 0), state.tick)
    pure val rest = if (defect == RoundsTheRestUp) maxInt(left, state.tick) else left
    pure val tickAt = tickFrom(0, state.now, state.tick) + rest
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

  // One drive of the system.
  action driveWith(defect: Defect): bool =
    s' = {
      ...s,
      pair: match s.pair {
        | NoPair => NoPair
        | Reserved(reserved) =>
            Reserved({ ...reserved, timedOut: reserved.timedOut or isDue(reserved.receiveAt, s.now) })
      },
      repeat: match s.repeat {
        | Off => Off
        | Armed(timer) => Armed(driven(timer, s, defect))
      },
    }

  action drive = driveWith(NoDefect)

  action cancel = all { s.repeat != Off, s' = { ...s, repeat: Off } }

  action advance(by: int): bool = s' = { ...s, now: s.now + by }

  // Periods below a tick, and one of more than a tick, whose nominal times
  // decide on which tick it goes on.
  pure val Periods = Set(1, 3, 9, 15)

  action step = any {
    { nondet delay = Set(1, 10, 11).oneOf(); reservePair(delay) },
    { nondet period = Periods.oneOf(); armRepeat(period) },
    { nondet by = Set(1, 3, 10, 35).oneOf(); advance(by) },
    drive,
    cancel,
  }

  // The walks of the replay that the general step seldom reaches: a repeating
  // timer over many drives, and the longest delay of a tick that is not the default
  // one.
  action repeatStep = any {
    { nondet period = Periods.oneOf(); armRepeat(period) },
    { nondet by = Set(1, 3, 10, 35).oneOf(); advance(by) },
    drive,
  }

  // The walks of the negative controls.
  action stepWith(defect: Defect): bool = any {
    { nondet delay = Set(1, 10, 11).oneOf(); reservePairWith(delay, defect) },
    { nondet period = Periods.oneOf(); armRepeat(period) },
    { nondet by = Set(1, 3, 10, 35).oneOf(); advance(by) },
    driveWith(defect),
    cancel,
  }

  action repeatStepWith(defect: Defect): bool = any {
    { nondet period = Periods.oneOf(); armRepeat(period) },
    { nondet by = Set(1, 3, 10, 35).oneOf(); advance(by) },
    driveWith(defect),
  }

  action limitStepWith(defect: Defect): bool = any {
    { nondet delay = Set(MaxTicks * SlowTick, (MaxTicks + 1) * SlowTick).oneOf(); reservePairWith(delay, defect) },
    driveWith(defect),
  }

  action stepReceiveOwnPhase = stepWith(ReceiveHasItsOwnPhase)
  action stepUnroundedReceiveTimeout = stepWith(ReceiveIsNotRounded)
  action repeatStepRestRoundedUp = repeatStepWith(RoundsTheRestUp)
  action repeatStepDriftingOccurrence = repeatStepWith(DriftsWithTheClock)
  action limitStepUnboundedReceiveTimeout = limitStepWith(ReceiveHasNoLimit)
  action limitStepDefaultTickLimit = limitStepWith(LimitIgnoresTheTick)

  action initSlowTick = initWithTick(SlowTick)

  action limitStep = any {
    { nondet delay = Set(MaxTicks * SlowTick, (MaxTicks + 1) * SlowTick).oneOf(); reservePair(delay) },
    drive,
  }

  pure def pairShares(state: State): bool = match state.pair {
    | NoPair => true
    | Reserved(pair) => pair.schedulerAt == pair.receiveAt
  }

  // `sent` times the period, written out for the solver like `wholeTicks`.
  pure def timesPeriod(sent: int, period: int): int =
    if (period == 1) sent else if (period == 3) sent * 3 else if (period == 9) sent * 9 else sent * 15

  pure def isOnTheNominalGrid(state: State): bool = match state.repeat {
    | Off => true
    | Armed(timer) => timer.nextExpected == timer.firstExpected + timesPeriod(timer.sent, timer.period)
  }

  // Once it has sent, a timer goes on less than a tick after its nominal time.
  pure def isLessThanATickLate(state: State): bool = match state.repeat {
    | Off => true
    | Armed(timer) => match timer.place {
      | AtTick(at) => timer.sent > 0 implies at < timer.nextExpected + state.tick
      | InQueue => true
    }
  }

  val sameDelayOnSameWheel = pairShares(s)
  val repeatKeepsNominalOccurrences = isOnTheNominalGrid(s)
  val repeatIsLessThanATickLate = isLessThanATickLate(s)

  val invariant =
    sameDelayOnSameWheel
    and repeatKeepsNominalOccurrences
    and repeatIsLessThanATickLate

  def reservedFor(delay: int, deadline: Deadline): bool =
    s.pair == Reserved({ delay: delay, schedulerAt: deadline, receiveAt: deadline, timedOut: false })
  val sent = match s.repeat {
    | Off => 0
    | Armed(timer) => timer.sent
  }
  val hasTimedOut = match s.pair {
    | NoPair => false
    | Reserved(pair) => pair.timedOut
  }
  val waitsFor = match s.repeat {
    | Off => Set()
    | Armed(timer) => Set(timer.place)
  }

  run sharedPhaseTest = init
    .then(advance(3)).then(reservePair(10))
    .expect(reservedFor(10, Accepted(20)) and invariant)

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

  run acceptsConfiguredLimitTest = initWithTick(20)
    .then(reservePair(MaxTicks * 20)).expect(reservedFor(MaxTicks * 20, Accepted(MaxTicks * 20)))

  run rejectsAboveConfiguredLimitTest = initWithTick(20)
    .then(reservePair((MaxTicks + 1) * 20)).expect(reservedFor((MaxTicks + 1) * 20, Refused))

  // The receive timeout comes in the first drive at or after its deadline.
  run receiveTimeoutComesAtItsDeadlineTest = init
    .then(reservePair(10)).then(advance(9)).then(drive).expect(not(hasTimedOut) and invariant)
    .then(advance(1)).then(drive).expect(hasTimedOut and invariant)

  run bugReceiveOwnPhaseTest = init
    .then(advance(3)).then(reservePairWith(10, ReceiveHasItsOwnPhase))
    .expect(not(sameDelayOnSameWheel) and not(invariant))

  run bugReceiveIsNotRoundedTest = init
    .then(reservePairWith(1, ReceiveIsNotRounded))
    .expect(not(sameDelayOnSameWheel) and not(invariant))

  run bugReceiveHasNoLimitTest = initSlowTick
    .then(reservePairWith((MaxTicks + 1) * SlowTick, ReceiveHasNoLimit))
    .expect(not(sameDelayOnSameWheel) and not(invariant))

  // Both of the pair are refused below the limit, which only a user can tell.
  run bugLimitIgnoresTheTickTest = initSlowTick
    .then(reservePairWith(MaxTicks * SlowTick, LimitIgnoresTheTick))
    .expect(reservedFor(MaxTicks * SlowTick, Refused))

  run bugRestIsRoundedUpTest = init
    .then(armRepeat(3)).then(advance(10)).then(driveWith(RoundsTheRestUp))
    .expect(sent == 1 and not(repeatIsLessThanATickLate) and not(invariant))

  run bugDriftingOccurrenceTest = init
    .then(armRepeat(15)).then(advance(35)).then(driveWith(DriftsWithTheClock))
    .expect(sent == 1 and not(repeatKeepsNominalOccurrences) and not(invariant))

  // Any state that keeps the invariant, with one of the ticks and periods of the
  // model. The proof by induction starts here.
  action initAnywhere = {
    nondet now = Int.oneOf()
    nondet tick = Ticks.oneOf()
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
    val anywhere: State = {
      now: now,
      tick: tick,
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
    }
    all {
      pairShares(anywhere),
      isOnTheNominalGrid(anywhere),
      isLessThanATickLate(anywhere),
      s' = anywhere,
    }
  }

  // What `initAnywhere` takes for granted, so the proof has to show it as well.
  val ticksAndPeriodsAreOfTheModel = Ticks.contains(s.tick) and (match s.repeat {
    | Off => true
    | Armed(timer) => Periods.contains(timer.period)
  })
}

// The proof by induction, for walks of any length. A trace starts in one of the
// first states, or in any state that keeps the invariant. From there the model
// takes one step of any of its walks.
module executor_timer_deadline_induction {
  import executor_timer_deadline as deadline

  action init = any { deadline::init, deadline::initSlowTick, deadline::initAnywhere }

  action step = any { deadline::step, deadline::repeatStep, deadline::limitStep }

  val invariant = deadline::invariant and deadline::ticksAndPeriodsAreOfTheModel
}
