// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// spec-version: 0.2.0
//
// One stage timer key, its scheduled deadlines and its delivered callbacks.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:1947-2103, stream/src/main/scala/org/apache/pekko/stream/Materializer.scala:132-145, actor/src/main/scala/org/apache/pekko/actor/Scheduler.scala:267-306, actor/src/main/scala/org/apache/pekko/actor/LightArrayRevolverScheduler.scala:143-146, actor/src/main/scala/org/apache/pekko/actor/LightArrayRevolverScheduler.scala:242-246
// spec: stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/GraphStageTimersSpec.scala:51-242, actor-tests/src/test/scala/org/apache/pekko/actor/SchedulerSpec.scala:704-722
// Differences: none.
// The invalid-period case covers an unused key as in SchedulerSpec.scala:704-722.
// GraphStage.scala:2028,2062 cancels an existing key before the scheduler sees the period.
// Preservation on a rejected Rust call is tested separately in graph_stage_timers_spec.rs.
module stage_timer_cadence_contract {
  // fraktor-added: bounded virtual time in nanoseconds.
  pure val MAX_CLOCK = 12
  // fraktor-added: period for both repeating modes.
  pure val INTERVAL = 2
  // fraktor-added: time until the first callback.
  pure val INITIAL = 2

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:1999-2084
  type Mode = NoTimer | OnceMode | FixedDelayMode | FixedRateMode

  // fraktor-added: steps observed by the replay driver.
  type Action = Init | ScheduleOnce | ScheduleFixedDelay | ScheduleFixedRate
    | ScheduleZeroDelay | ScheduleZeroRate | BugClampZeroDelay | BugClampZeroRate
    | AdvanceClock | FireDue | Cancel | Reschedule | ReplaceInFlight
    | BugFixedRateUsesNow | BugFixedDelayUsesDeadline
    | BugFixedRateDeactivatesOnFire | BugRescheduleKeepsOldDeadline

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:1952-1975
  type State = {
    clock: int, mode: Mode, generation: int, activeGen: int,
    nextDeadline: int, interval: int, invalidPeriod: bool, fires: int, lastFiredAt: int,
    previousMode: Mode, previousDeadline: int, previousFires: int,
  }

  // fraktor-added: state of the monitored key.
  var state: State
  // fraktor-added: replay action.
  var lastAction: Action

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:1999-2006
  pure def scheduled(s: State, mode: Mode): State = {
    ...s, mode: mode, generation: s.generation + 1, activeGen: s.generation + 1,
    nextDeadline: s.clock + INITIAL, interval: INTERVAL, invalidPeriod: false, fires: 0, lastFiredAt: 0,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:2086-2095
  pure def inactive(s: State): State = {
    ...s, mode: NoTimer, activeGen: 0, nextDeadline: 0,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/Scheduler.scala:267-283
  pure def fired(s: State): State = {
    val observed = { ...s, previousMode: s.mode, previousDeadline: s.nextDeadline, previousFires: s.fires }
    val delivered = { ...observed, fires: s.fires + 1, lastFiredAt: s.clock }
    if (s.activeGen == 0 or s.clock < s.nextDeadline) observed
    else if (s.mode == OnceMode) inactive(delivered)
    else if (s.mode == FixedRateMode) { ...delivered, nextDeadline: s.nextDeadline + s.interval }
    else { ...delivered, nextDeadline: s.clock + s.interval }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:1952-1957
  action init: bool = all {
    state' = {
      clock: 0, mode: NoTimer, generation: 0, activeGen: 0, nextDeadline: 0,
      interval: INTERVAL, invalidPeriod: false, fires: 0, lastFiredAt: 0, previousMode: NoTimer,
      previousDeadline: 0, previousFires: 0,
    },
    lastAction' = Init,
  }

  // fraktor-added: record the observed state and the action producing it.
  action record(a: Action, s: State): bool = all { lastAction' = a, state' = s }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:1999-2006
  action once = record(ScheduleOnce, scheduled(state, OnceMode))
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:2024-2036
  action delay = record(ScheduleFixedDelay, scheduled(state, FixedDelayMode))
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:2058-2070
  action rate = record(ScheduleFixedRate, scheduled(state, FixedRateMode))
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/LightArrayRevolverScheduler.scala:242-246
  action zeroDelay = all { state.activeGen == 0, record(ScheduleZeroDelay, { ...state, invalidPeriod: true }) }
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/LightArrayRevolverScheduler.scala:242-246
  action zeroRate = all { state.activeGen == 0, record(ScheduleZeroRate, { ...state, invalidPeriod: true }) }
  // fraktor-added: skip two deadlines to expose catch-up behavior.
  action advance = all {
    state.clock + 5 <= MAX_CLOCK,
    record(AdvanceClock, { ...state, clock: state.clock + 5 }),
  }
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:1965-1975
  action fire = record(FireDue, fired(state))
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:2086-2095
  action cancel = record(Cancel, inactive(state))
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:1999-2006
  action replace = all { state.mode == FixedRateMode, record(Reschedule, scheduled(state, OnceMode)) }
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:1965-1975
  // Take a due callback, replace the key, then deliver the old callback.
  action stale = all {
    state.mode == FixedRateMode, state.clock >= state.nextDeadline,
    record(ReplaceInFlight, scheduled(state, OnceMode)),
  }

  // fraktor-added: exercise the timer operations in arbitrary order.
  action step: bool = any { once, delay, rate, zeroDelay, zeroRate, advance, fire, cancel, replace, stale }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:1965-1975
  val delivered = Set(FireDue, BugFixedRateUsesNow, BugFixedDelayUsesDeadline, BugFixedRateDeactivatesOnFire).contains(lastAction) and state.fires > state.previousFires
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:1965-1975
  val onceDeactivatesAfterFire = (delivered and state.previousMode == OnceMode)
    implies (state.activeGen == 0 and state.mode == NoTimer)
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/Scheduler.scala:267-283
  val fixedRatePhaseLocked = (delivered and state.previousMode == FixedRateMode)
    implies (state.nextDeadline == state.previousDeadline + state.interval)
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:2024-2036
  val fixedDelayShiftsFromNow = (delivered and state.previousMode == FixedDelayMode)
    implies (state.nextDeadline == state.lastFiredAt + state.interval)
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:1965-1975
  val cancelledTimerNeverFires = (lastAction == FireDue and state.previousMode == NoTimer)
    implies (state.fires == state.previousFires)
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:2058-2070
  val repeatingStaysActive = (delivered and state.previousMode != OnceMode)
    implies (state.activeGen == state.generation and state.mode == state.previousMode)
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:1999-2006
  val replacementWins = (lastAction == Reschedule or lastAction == ReplaceInFlight or lastAction == BugRescheduleKeepsOldDeadline)
    implies (state.mode == OnceMode and state.nextDeadline == state.clock + INITIAL and state.fires == 0)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/LightArrayRevolverScheduler.scala:242-246
  val zeroDelayRejected = (lastAction == ScheduleZeroDelay or lastAction == BugClampZeroDelay)
    implies state.invalidPeriod

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/LightArrayRevolverScheduler.scala:242-246
  val zeroRateRejected = (lastAction == ScheduleZeroRate or lastAction == BugClampZeroRate)
    implies state.invalidPeriod

  // fraktor-added: check the same properties for mutations of the delivery and replacement steps.
  val invariant: bool = and {
    onceDeactivatesAfterFire, fixedRatePhaseLocked, fixedDelayShiftsFromNow,
    cancelledTimerNeverFires, repeatingStaysActive, replacementWins,
    zeroDelayRejected, zeroRateRejected,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:1999-2006
  run onceFiresOnceTest = init.then(once).then(fire).expect(state.fires == 0)
    .then(advance).then(fire).expect(invariant and state.mode == NoTimer)
    .then(fire).expect(invariant and state.fires == 1)
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:2024-2036
  run fixedDelayDriftsOnLateFireTest = init.then(delay).then(advance).then(fire)
    .expect(invariant and state.nextDeadline == 7).then(fire).expect(state.fires == 1)
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/Scheduler.scala:267-283
  run fixedRateCatchesUpOnLateFireTest = init.then(rate).then(advance).then(fire)
    .expect(invariant and state.nextDeadline == 4).then(fire)
    .expect(invariant and state.nextDeadline == 6 and state.fires == 2)
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:2086-2095
  run fixedRateCancelStopsRepeatsTest = init.then(rate).then(advance).then(fire)
    .then(cancel).then(advance).then(fire).expect(invariant and state.fires == 1)
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:1999-2006
  run rescheduleReplacesFixedRateWithOnceTest = init.then(rate).then(advance).then(replace)
    .expect(invariant and state.activeGen == 2).then(fire).expect(state.fires == 0)
    .then(advance).then(fire).expect(invariant and state.fires == 1)
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:1965-1975
  run staleInFlightFiringDroppedTest = init.then(rate).then(advance).then(stale)
    .expect(invariant and state.activeGen == 2).then(advance).then(fire).expect(state.fires == 1)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/actor/SchedulerSpec.scala:704-722
  run zeroRateRejectedTest = init.then(zeroRate)
    .expect(invariant and state.activeGen == 0 and state.generation == 0 and state.nextDeadline == 0)
    .then(advance).then(fire).expect(state.fires == 0)
    .then(once).then(advance)
    .then(fire).expect(invariant and state.fires == 1 and state.mode == NoTimer)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/LightArrayRevolverScheduler.scala:242-246
  run zeroDelayRejectedTest = init.then(zeroDelay)
    .expect(invariant and state.activeGen == 0 and state.generation == 0 and state.nextDeadline == 0)
    .then(advance).then(fire).expect(state.fires == 0)
    .then(delay).then(advance)
    .then(fire).expect(invariant and state.fires == 1 and state.mode == FixedDelayMode)

  // fraktor-added: incorrectly arm a one-nanosecond timer on a zero delay.
  run mutantClampZeroDelayTest = init
    .then(record(BugClampZeroDelay, { ...scheduled(state, FixedDelayMode), interval: 1 }))
    .expect(not(zeroDelayRejected) and state.activeGen == 1)

  // fraktor-added: incorrectly arm a one-nanosecond timer on a zero interval.
  run mutantClampZeroRateTest = init
    .then(record(BugClampZeroRate, { ...scheduled(state, FixedRateMode), interval: 1 }))
    .expect(not(zeroRateRejected) and state.activeGen == 1)

  // fraktor-added: introduce drift by using the late clock.
  run mutantRateTest = init.then(rate).then(advance)
    .then(record(BugFixedRateUsesNow, { ...fired(state), nextDeadline: state.clock + INTERVAL }))
    .expect(not(fixedRatePhaseLocked))
  // fraktor-added: introduce catch-up in a fixed-delay timer.
  run mutantDelayTest = init.then(delay).then(advance)
    .then(record(BugFixedDelayUsesDeadline, { ...fired(state), nextDeadline: state.nextDeadline + INTERVAL }))
    .expect(not(fixedDelayShiftsFromNow))
  // fraktor-added: lose the repeating registration.
  run mutantDeactivateTest = init.then(rate).then(advance)
    .then(record(BugFixedRateDeactivatesOnFire, inactive(fired(state))))
    .expect(not(repeatingStaysActive))
  // fraktor-added: ignore the replacement.
  run mutantReplaceTest = init.then(rate).then(advance)
    .then(record(BugRescheduleKeepsOldDeadline, state))
    .expect(not(replacementWins))
}
