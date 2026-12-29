// SPDX-License-Identifier: Apache-2.0
// spec-kind: boundary
// spec-version: 0.2.0
//
// What `ScheduledClock` promises to the code inside of the crate: a time that is cheap to read and never
// goes back.
//
// - Only the update that the scheduler runs reads the real clock. A call of `currentTime` in between adds
//   one, until the time is `MAX_INCREMENT` ahead of the last update. From there on it stays.
// - An update takes the real time, or keeps the time that the calls have reached when that is later.
// - A call may come while an update has read both times and not stored any. The update then starts again,
//   so no call is lost.
//
// The times are nanoseconds from the start of the walk. The replay starts just before the greatest `Long`,
// so they turn negative on the way, as `System.nanoTime` may.
//
// An update stores the time, the time of the update and the flag one after the other. That is one step
// here. A call in between can set the flag with the old time of the update, and then the time stays until
// the next update, which Pekko allows (Clock.scala:73-75).
//
// `ScheduledClock` is `private[pekko]` in Pekko and `pub(crate)` in the kernel, so the replay runs inside
// the crate: crates/actor/kernel/src/kernel/actor/scheduler/scheduled_clock_mbt_test.rs.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: actor/src/main/scala/org/apache/pekko/util/Clock.scala:69-121
// spec: actor-tests/src/test/scala/org/apache/pekko/util/ScheduledClockSpec.scala:24-75
// Differences: none.
module scheduled_clock_rules {
  // How far the calls may take the time from the last update, `maxIncrement`.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/util/Clock.scala:85
  pure val MAX_INCREMENT: int = 3

  // An update that has read the time `seen` and the real time `now`, or none.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/util/Clock.scala:92-97
  type Update = NotRunning | Reading({ seen: int, now: int })

  // `returned` is what the last `currentTime` gave. `highest` and `caughtUp` are ghosts: the latest time
  // so far, and the real time that the last update took.
  // fraktor-added: one record for the clock and what a caller sees.
  type Contract = {
    realTime: int, time: int, updatedTime: int, reached: bool, update: Update,
    returned: int, highest: int, caughtUp: int
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/util/Clock.scala:95-97
  pure def timeAfterUpdate(current: int, now: int): int = if (now >= current) now else current

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/util/Clock.scala:113
  pure def isReached(time: int, updatedTime: int): bool = time - updatedTime >= MAX_INCREMENT

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/util/Clock.scala:73
  pure def timeNeverGoesBack(c: Contract): bool = c.time == c.highest

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/util/Clock.scala:74-75
  pure def timeStaysNearTheUpdate(c: Contract): bool = and {
    c.updatedTime <= c.time,
    c.time <= c.updatedTime + MAX_INCREMENT,
    c.reached iff isReached(c.time, c.updatedTime),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/util/Clock.scala:99-101
  pure def anUpdateCatchesUp(c: Contract): bool = c.updatedTime >= c.caughtUp

  // fraktor-added: every rule of the contract.
  pure def contractHolds(c: Contract): bool = and {
    timeNeverGoesBack(c),
    timeStaysNearTheUpdate(c),
    anUpdateCatchesUp(c),
  }
}

module scheduled_clock_boundary {
  import scheduled_clock_rules.*

  // fraktor-added: how far the real clock goes in one step.
  pure val LONGEST_TICK: int = 5

  // fraktor-added: the state of the contract. The replay compares it without the ghosts.
  type State = {
    realTime: int, time: int, updatedTime: int, reached: bool, update: Update,
    returned: int, highest: int, caughtUp: int
  }

  // fraktor-added: the one state variable.
  var state: State

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/util/Clock.scala:82-86
  pure val initial: State = {
    realTime: 0, time: 0, updatedTime: 0, reached: false, update: NotRunning, returned: 0, highest: 0, caughtUp: 0,
  }

  // fraktor-added: the state with the time `time`, which the ghost `highest` follows.
  pure def withTime(s: State, time: int): State =
    { ...s, time: time, highest: if (time > s.highest) time else s.highest }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/util/Clock.scala:93-94
  pure def reading(s: State): State = { ...s, update: Reading({ seen: s.time, now: s.realTime }) }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/util/Clock.scala:99-101
  pure def updated(s: State, time: int, now: int): State =
    { ...withTime(s, time), updatedTime: time, reached: false, update: NotRunning, caughtUp: now }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/util/Clock.scala:112-115
  pure def incremented(s: State): State =
    { ...withTime(s, s.time + 1), reached: isReached(s.time + 1, s.updatedTime), returned: s.time + 1 }

  // fraktor-added: every walk starts with a clock that was just made.
  action init: bool = state' = initial

  // fraktor-added: the real clock goes on.
  action tick: bool = {
    nondet nanos = 1.to(LONGEST_TICK).oneOf()
    state' = { ...state, realTime: state.realTime + nanos }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/util/Clock.scala:108-117
  action currentTime: bool =
    state' = if (state.reached) { ...state, returned: state.time } else incremented(state)

  // The scheduler runs the update, which reads both times.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/util/Clock.scala:88-94
  action startUpdate: bool = all { state.update == NotRunning, state' = reading(state) }

  // No call came since the update has read the time.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/util/Clock.scala:95-101
  action finishUpdate: bool = match state.update {
    | Reading(read) => all {
        read.seen == state.time,
        state' = updated(state, timeAfterUpdate(read.seen, read.now), read.now),
      }
    | NotRunning => all { false, state' = state }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/util/Clock.scala:102-105
  action repeatUpdate: bool = match state.update {
    | Reading(read) => all { read.seen != state.time, state' = reading(state) }
    | NotRunning => all { false, state' = state }
  }

  // fraktor-added: next-state relation of the model.
  action step: bool = any { tick, currentTime, startUpdate, finishUpdate, repeatUpdate }

  // fraktor-added: negative control, an update takes a real time that is behind.
  action mutantTimeGoesBack: bool = match state.update {
    | Reading(read) => all {
        read.seen == state.time,
        read.now < read.seen,
        state' = updated(state, read.now, read.now),
      }
    | NotRunning => all { false, state' = state }
  }

  // fraktor-added: negative control, an update stores its time over that of a call in between.
  action mutantUpdateLosesACall: bool = match state.update {
    | Reading(read) => all {
        read.seen != state.time,
        read.now < state.time,
        state' = updated(state, timeAfterUpdate(read.seen, read.now), read.now),
      }
    | NotRunning => all { false, state' = state }
  }

  // fraktor-added: negative control, a call goes on past the limit.
  action mutantCountsPastTheLimit: bool = all { state.reached, state' = incremented(state) }

  // fraktor-added: negative control, the time still stays after an update.
  action mutantLimitOutlivesTheUpdate: bool = match state.update {
    | Reading(read) => all {
        read.seen == state.time,
        state.reached,
        state' = { ...updated(state, timeAfterUpdate(read.seen, read.now), read.now), reached: true },
      }
    | NotRunning => all { false, state' = state }
  }

  // fraktor-added: the walks of `mutantTimeGoesBack`.
  action mutantStepTimeGoesBack: bool = any { step, mutantTimeGoesBack }

  // fraktor-added: the walks of `mutantUpdateLosesACall`.
  action mutantStepUpdateLosesACall: bool = any { step, mutantUpdateLosesACall }

  // fraktor-added: the walks of `mutantCountsPastTheLimit`.
  action mutantStepCountsPastTheLimit: bool = any { step, mutantCountsPastTheLimit }

  // fraktor-added: the walks of `mutantLimitOutlivesTheUpdate`.
  action mutantStepLimitOutlivesTheUpdate: bool = any { step, mutantLimitOutlivesTheUpdate }

  // fraktor-added: the contract in every state.
  val invariant: bool = contractHolds(state)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/util/ScheduledClockSpec.scala:26-38
  run anUpdateTakesTheRealTimeTest = init
    .then(currentTime).then(5.reps(_ => tick)).then(startUpdate).then(finishUpdate)
    .expect(state.time == state.realTime and state.time > state.returned and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/util/ScheduledClockSpec.scala:40-48
  run eachCallAddsOneTest = init
    .then(currentTime).expect(state.returned == 1)
    .then(currentTime).expect(state.returned == 2 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/util/Clock.scala:108-117
  run theTimeStaysAtTheLimitTest = init
    .then((MAX_INCREMENT + 2).reps(_ => currentTime))
    .expect(state.returned == MAX_INCREMENT and state.reached and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/util/Clock.scala:95-97
  run anUpdateNeverGoesBackTest = init
    .then(currentTime).then(currentTime).then(startUpdate).then(finishUpdate)
    .expect(state.time == 2 and state.updatedTime == 2 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/util/Clock.scala:102-105
  run anUpdateRepeatsAfterACallTest = init
    .then(startUpdate).then(currentTime).then(repeatUpdate).then(finishUpdate)
    .expect(state.time == 1 and state.update == NotRunning and invariant)

  // fraktor-added: the negative control breaks the order of the times.
  run mutantTimeGoesBackTest = init
    .then(currentTime).then(startUpdate).then(mutantTimeGoesBack).expect(not(timeNeverGoesBack(state)))

  // fraktor-added: the negative control forgets the call.
  run mutantUpdateLosesACallTest = init
    .then(startUpdate).then(currentTime).then(mutantUpdateLosesACall).expect(not(timeNeverGoesBack(state)))

  // fraktor-added: the negative control leaves the limit behind.
  run mutantCountsPastTheLimitTest = init
    .then(MAX_INCREMENT.reps(_ => currentTime)).then(mutantCountsPastTheLimit)
    .expect(not(timeStaysNearTheUpdate(state)))

  // fraktor-added: the negative control keeps the flag.
  run mutantLimitOutlivesTheUpdateTest = init
    .then(MAX_INCREMENT.reps(_ => currentTime)).then(startUpdate).then(mutantLimitOutlivesTheUpdate)
    .expect(not(timeStaysNearTheUpdate(state)))
}
