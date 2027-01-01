// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// spec-version: 0.2.0
//
// The clock that an actor system keeps for the users of its `Clock` extension.
//
// - The first lookup makes the clock, and every later one gets the same.
// - `pekko.scheduled-clock-interval` decides which clock it is. An interval of a millisecond or more gives
//   a `ScheduledClock`. Zero gives a `NanoClock`, and so does less than a millisecond, because the setting
//   is read in whole milliseconds. Without the setting the interval is 1 second.
// - A `NanoClock` reads the real time at every call. A `ScheduledClock` takes the real time once in an
//   interval, and a call of `currentTime` in between adds one. `earlierTime` adds nothing.
// - The scheduler of the system runs the updates, so they end with the system. A clock that somebody still
//   has goes on to answer. A first lookup after the end cannot start the updates and fails, and the system
//   keeps that failure.
//
// | spec | Rust |
// |---|---|
// | `start` | a new `ActorSystem` whose setup has the `ScheduledClockInterval` |
// | `startWithDefault` | a new `ActorSystem` without one |
// | `lookUp` | `ClockExtensionId::get`, and `ClockExtension::get` at every second lookup |
// | `readTime` | `Clock::current_time` |
// | `readEarlierTime` | `Clock::earlier_time` |
// | `passShortTime`, `passLongTime` | the real clock moves, and the system is driven |
// | `terminate` | `ActorSystem::terminate` |
//
// The times are nanoseconds. `passLongTime` is longer than every interval here and a tick of the scheduler,
// so an update runs in it. `passShortTime` never brings the time since the last update up to the interval.
//
// The replay is crates/actor/bundle/tests/clock_extension_mbt_test.rs.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: actor/src/main/scala/org/apache/pekko/util/Clock.scala:36-121, actor/src/main/resources/reference.conf:978-980
// spec: cluster-sharding/src/test/scala/org/apache/pekko/cluster/sharding/passivation/EntityPassivationSpec.scala:46, cluster-sharding/src/test/scala/org/apache/pekko/cluster/sharding/passivation/EntityPassivationSpec.scala:67, cluster-sharding/src/test/scala/org/apache/pekko/cluster/sharding/passivation/EntityPassivationSpec.scala:105
// Differences: none.
module clock_extension_contract {
  // fraktor-added: the nanoseconds of a millisecond.
  pure val MILLI: int = 1000000

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/resources/reference.conf:980
  pure val DEFAULT_INTERVAL: int = 1000 * MILLI

  // fraktor-added: zero, the numbers around the shortest interval that counts, and the 100 ms of
  // `EntityPassivationSpec`.
  pure val INTERVALS: Set[int] = Set(0, 1, MILLI - 1, MILLI, MILLI + 1, 100 * MILLI)

  // fraktor-added: what `passShortTime` adds to the real time.
  pure val SHORT_TIME: int = 100000

  // fraktor-added: what `passLongTime` adds to the real time.
  pure val LONG_TIME: int = 3000 * MILLI

  // fraktor-added: how far back `readEarlierTime` asks.
  pure val WINDOW: int = 5 * MILLI

  // fraktor-added: the life of the system.
  type System = NotStarted | Running | Terminated

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/util/Clock.scala:43-49
  type Extension = NotAsked | NanoClock | ScheduledClock | Failed

  // `time` is what the clock counts from, `returned` the last answer, and `shared` whether every lookup got
  // the first clock. `interval` and `sinceUpdate` are the setting and the real time since the last update.
  // fraktor-added: one record for the system and what the users of the clock see.
  type State = {
    system: System, interval: int, extension: Extension,
    realTime: int, time: int, sinceUpdate: int, returned: int, shared: bool
  }

  // fraktor-added: the one state variable.
  var state: State

  // fraktor-added: no system runs.
  pure val initial: State = {
    system: NotStarted, interval: DEFAULT_INTERVAL, extension: NotAsked,
    realTime: 0, time: 0, sinceUpdate: 0, returned: 0, shared: true,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/util/Clock.scala:45-48
  pure def extensionFor(interval: int): Extension =
    if (interval / MILLI > 0) ScheduledClock else NanoClock

  // fraktor-added: whether somebody has a clock.
  pure def hasClock(s: State): bool = s.extension == NanoClock or s.extension == ScheduledClock

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/util/Clock.scala:82-83
  pure def made(s: State, extension: Extension): State =
    { ...s, extension: extension, time: s.realTime, sinceUpdate: 0 }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/util/Clock.scala:88-90
  pure def firstLookUp(s: State): State =
    if (extensionFor(s.interval) == ScheduledClock and s.system == Terminated) { ...s, extension: Failed }
    else made(s, extensionFor(s.interval))

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/util/Clock.scala:65
  pure def moved(s: State, nanos: int): State = {
    ...s,
    realTime: s.realTime + nanos,
    time: if (s.extension == NanoClock) s.realTime + nanos else s.time,
    sinceUpdate: if (s.extension == ScheduledClock) s.sinceUpdate + nanos else 0,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/util/Clock.scala:92-101
  pure def updated(s: State): State =
    { ...s, time: if (s.realTime >= s.time) s.realTime else s.time, sinceUpdate: 0 }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/util/Clock.scala:108-117
  pure def counted(s: State): State = { ...s, time: s.time + 1, returned: s.time + 1 }

  // fraktor-added: every walk starts without a system.
  action init: bool = state' = initial

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/util/Clock.scala:45
  action startWith(interval: int): bool = all {
    state.system == NotStarted,
    state' = { ...state, system: Running, interval: interval },
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f cluster-sharding/src/test/scala/org/apache/pekko/cluster/sharding/passivation/EntityPassivationSpec.scala:46
  action start: bool = {
    nondet interval = INTERVALS.oneOf()
    startWith(interval)
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/resources/reference.conf:980
  action startWithDefault: bool = startWith(DEFAULT_INTERVAL)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorSystem.scala:1226-1250
  action lookUp: bool = all {
    state.system != NotStarted,
    state' = if (state.extension == NotAsked) firstLookUp(state) else state,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/util/Clock.scala:55
  action readTime: bool = all {
    hasClock(state),
    state' = if (state.extension == NanoClock) { ...state, returned: state.time } else counted(state),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/util/Clock.scala:57
  action readEarlierTime: bool = all { hasClock(state), state' = { ...state, returned: state.time - WINDOW } }

  // fraktor-added: the real time goes on, but no update is due.
  action passShortTime: bool = all {
    state.system != NotStarted,
    state.extension == ScheduledClock implies state.sinceUpdate + SHORT_TIME < state.interval / MILLI * MILLI,
    state' = moved(state, SHORT_TIME),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/util/Clock.scala:88-90
  action passLongTime: bool = all {
    state.system != NotStarted,
    state' =
      if (state.system == Running and state.extension == ScheduledClock) updated(moved(state, LONG_TIME))
      else moved(state, LONG_TIME),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorSystem.scala:1093
  action terminate: bool = all { state.system == Running, state' = { ...state, system: Terminated } }

  // fraktor-added: next-state relation of the model.
  action step: bool = any {
    start, startWithDefault, lookUp, readTime, readEarlierTime, passShortTime, passLongTime, terminate
  }

  // fraktor-added: negative control, an interval that is too short still gives a scheduled clock.
  action mutantShortIntervalIsScheduled: bool = all {
    state.system == Running,
    state.extension == NotAsked,
    state.interval < MILLI,
    state' = made(state, ScheduledClock),
  }

  // fraktor-added: negative control, one millisecond is not enough for a scheduled clock.
  action mutantMillisecondIsTooShort: bool = all {
    state.system == Running,
    state.extension == NotAsked,
    state.interval == MILLI,
    state' = made(state, NanoClock),
  }

  // fraktor-added: negative control, a system without the setting reads the real time at every call.
  action mutantDefaultReadsTheRealTime: bool = all {
    state.system == Running,
    state.extension == NotAsked,
    state.interval == DEFAULT_INTERVAL,
    state' = made(state, NanoClock),
  }

  // fraktor-added: negative control, a second lookup makes a second clock.
  action mutantSecondLookUpMakesAClock: bool = all {
    hasClock(state),
    state.shared,
    state' = { ...state, shared: false },
  }

  // fraktor-added: negative control, `earlierTime` counts as a call of `currentTime` does.
  action mutantEarlierTimeCounts: bool = all {
    state.extension == ScheduledClock,
    state' = { ...state, time: state.time + 1, returned: state.time + 1 - WINDOW },
  }

  // fraktor-added: negative control, no update comes while the system runs.
  action mutantNoUpdateComes: bool = all {
    state.system == Running,
    state.extension == ScheduledClock,
    state' = moved(state, LONG_TIME),
  }

  // fraktor-added: negative control, the updates go on after the end of the system.
  action mutantUpdatesOutliveTheSystem: bool = all {
    state.system == Terminated,
    state.extension == ScheduledClock,
    state' = updated(moved(state, LONG_TIME)),
  }

  // fraktor-added: negative control, a first lookup after the end gives a clock that nobody updates.
  action mutantLateLookUpSucceeds: bool = all {
    state.system == Terminated,
    state.extension == NotAsked,
    extensionFor(state.interval) == ScheduledClock,
    state' = made(state, ScheduledClock),
  }

  // fraktor-added: the walks of `mutantShortIntervalIsScheduled`.
  action mutantStepShortIntervalIsScheduled: bool = any { step, mutantShortIntervalIsScheduled }

  // fraktor-added: the walks of `mutantMillisecondIsTooShort`.
  action mutantStepMillisecondIsTooShort: bool = any { step, mutantMillisecondIsTooShort }

  // fraktor-added: the walks of `mutantDefaultReadsTheRealTime`.
  action mutantStepDefaultReadsTheRealTime: bool = any { step, mutantDefaultReadsTheRealTime }

  // fraktor-added: the walks of `mutantSecondLookUpMakesAClock`.
  action mutantStepSecondLookUpMakesAClock: bool = any { step, mutantSecondLookUpMakesAClock }

  // fraktor-added: the walks of `mutantEarlierTimeCounts`.
  action mutantStepEarlierTimeCounts: bool = any { step, mutantEarlierTimeCounts }

  // fraktor-added: the walks of `mutantNoUpdateComes`.
  action mutantStepNoUpdateComes: bool = any { step, mutantNoUpdateComes }

  // fraktor-added: the walks of `mutantUpdatesOutliveTheSystem`.
  action mutantStepUpdatesOutliveTheSystem: bool = any { step, mutantUpdatesOutliveTheSystem }

  // fraktor-added: the walks of `mutantLateLookUpSucceeds`.
  action mutantStepLateLookUpSucceeds: bool = any { step, mutantLateLookUpSucceeds }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/util/Clock.scala:45-48
  val theIntervalDecides: bool = and {
    state.extension == ScheduledClock implies state.interval >= MILLI,
    state.extension == NanoClock implies state.interval < MILLI,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/util/Clock.scala:65
  val aNanoClockShowsTheRealTime: bool = state.extension == NanoClock implies state.time == state.realTime

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/util/Clock.scala:88-101
  val updatesComeWhileTheSystemRuns: bool =
    (state.system == Running and state.extension == ScheduledClock) implies and {
      state.sinceUpdate < state.interval,
      state.realTime - state.time <= state.sinceUpdate,
    }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/LightArrayRevolverScheduler.scala:188-213
  val onlyALateLookUpFails: bool =
    state.extension == Failed implies state.system == Terminated

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorSystem.scala:1226-1250
  val everyLookUpGetsTheSameClock: bool = state.shared

  // fraktor-added: every rule of the contract.
  val invariant: bool = and {
    theIntervalDecides,
    aNanoClockShowsTheRealTime,
    updatesComeWhileTheSystemRuns,
    onlyALateLookUpFails,
    everyLookUpGetsTheSameClock,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/util/Clock.scala:46-47
  run theDefaultIsAScheduledClockTest = init
    .then(startWithDefault).then(lookUp).expect(state.extension == ScheduledClock)
    .then(passShortTime).then(readTime).expect(state.returned == 1)
    .then(passLongTime).then(readTime).expect(state.returned == state.realTime + 1 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/util/Clock.scala:48
  run zeroGivesANanoClockTest = init
    .then(startWith(0)).then(lookUp).expect(state.extension == NanoClock)
    .then(passShortTime).then(readTime).expect(state.returned == SHORT_TIME and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/util/Clock.scala:45
  run lessThanAMillisecondGivesANanoClockTest = init
    .then(startWith(MILLI - 1)).then(lookUp)
    .expect(state.extension == NanoClock and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/util/Clock.scala:45
  run aMillisecondGivesAScheduledClockTest = init
    .then(startWith(MILLI)).then(lookUp)
    .expect(state.extension == ScheduledClock and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/util/Clock.scala:119-120
  run anEarlierTimeCountsNothingTest = init
    .then(startWithDefault).then(lookUp).then(readEarlierTime).then(readEarlierTime)
    .expect(state.returned == -WINDOW and state.time == 0 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorSystem.scala:1093
  run theUpdatesEndWithTheSystemTest = init
    .then(startWithDefault).then(lookUp).then(terminate).then(passLongTime).then(readTime)
    .expect(state.returned == 1 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/LightArrayRevolverScheduler.scala:185-186
  run aLateLookUpFailsTest = init
    .then(startWithDefault).then(terminate).then(lookUp).then(lookUp)
    .expect(state.extension == Failed and invariant)

  // fraktor-added: the negative control breaks the choice.
  run mutantShortIntervalIsScheduledTest = init
    .then(startWith(MILLI - 1)).then(mutantShortIntervalIsScheduled)
    .expect(not(theIntervalDecides))

  // fraktor-added: the negative control breaks the choice.
  run mutantMillisecondIsTooShortTest = init
    .then(startWith(MILLI)).then(mutantMillisecondIsTooShort)
    .expect(not(theIntervalDecides))

  // fraktor-added: the negative control breaks the choice.
  run mutantDefaultReadsTheRealTimeTest = init
    .then(startWithDefault).then(mutantDefaultReadsTheRealTime).expect(not(theIntervalDecides))

  // fraktor-added: the negative control breaks the sharing.
  run mutantSecondLookUpMakesAClockTest = init
    .then(startWithDefault).then(lookUp).then(mutantSecondLookUpMakesAClock)
    .expect(not(everyLookUpGetsTheSameClock))

  // fraktor-added: the negative control moves the time.
  run mutantEarlierTimeCountsTest = init
    .then(startWithDefault).then(lookUp).then(mutantEarlierTimeCounts).expect(state.time != 0)

  // fraktor-added: the negative control leaves the clock behind.
  run mutantNoUpdateComesTest = init
    .then(startWithDefault).then(lookUp).then(mutantNoUpdateComes)
    .expect(not(updatesComeWhileTheSystemRuns))

  // fraktor-added: the negative control moves the time of a system that has ended.
  run mutantUpdatesOutliveTheSystemTest = init
    .then(startWithDefault).then(lookUp).then(terminate).then(mutantUpdatesOutliveTheSystem)
    .expect(state.time == LONG_TIME)

  // fraktor-added: the negative control gives a clock in place of the failure.
  run mutantLateLookUpSucceedsTest = init
    .then(startWithDefault).then(terminate).then(mutantLateLookUpSucceeds)
    .expect(state.extension == ScheduledClock)
}
