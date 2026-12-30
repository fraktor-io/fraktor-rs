// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// spec-version: 0.2.0
//
// What the receiver of `Source.tick` and the holder of its `Cancellable` see while time passes.
//
// Time moves in units. The first tick comes INITIAL_DELAY units after the start, and each later one INTERVAL
// units after the one before. A tick that meets no demand is lost, and a later demand waits for the next tick.
// The holder ends the stream once. The end of the receiver does not count as a cancellation by the holder.
// An interval of zero fails the stream at the start, unless the holder has ended it before.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GraphStages.scala:244-283, stream/src/main/scala/org/apache/pekko/stream/scaladsl/Source.scala:465-473, stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:2024-2036, actor/src/main/scala/org/apache/pekko/actor/LightArrayRevolverScheduler.scala:242-246
// spec: stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/TickSourceSpec.scala:26-140
// Differences: none.
module tick_source_contract {
  // fraktor-added: the initial delay in units of time. It differs from the interval, so that a replay tells them apart.
  pure val INITIAL_DELAY = 3

  // fraktor-added: the interval in units of time.
  pure val INTERVAL = 2

  // fraktor-added: bound of the time in one run of the model.
  pure val MAX_NOW = 7

  // fraktor-added: bound of the calls of `cancel` in one run of the model.
  pure val MAX_CALLS = 2

  // fraktor-added: the times of all ticks until MAX_NOW, written out for the invariants.
  pure val TICK_TIMES = Set(3, 5, 7)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GraphStages.scala:263-274
  type Receiver = Receiving | GotCompletion | GotFailure | Left

  // `gotAt` has the time at which each tick reached the receiver. `accepted` and `refused` count the answers of
  // `cancel`, and `cancelled` is what `isCancelled` says. `zeroInterval` replaces INTERVAL by zero.
  // fraktor-added: one record for what the receiver and the holder see.
  type State = {
    zeroInterval: bool,
    now: int,
    wanted: bool,
    gotAt: List[int],
    receiver: Receiver,
    cancelled: bool,
    accepted: int,
    refused: int,
  }

  // `atOnce` says that the holder cancels before the start.
  // fraktor-added: the step that a replay plays.
  type Action = Begin({ atOnce: bool, zeroInterval: bool }) | TimePasses | ReceiverAsks | ReceiverLeaves | HolderCancels

  // fraktor-added: the one state variable.
  var state: State

  // fraktor-added: names the step for the replay.
  var lastAction: Action

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GraphStages.scala:252-255
  pure def materialized(zeroInterval: bool): State = {
    zeroInterval: zeroInterval,
    now: 0,
    wanted: false,
    gotAt: [],
    receiver: Receiving,
    cancelled: false,
    accepted: 0,
    refused: 0,
  }

  // The first call ends the stream, unless the receiver has left.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GraphStages.scala:268-272
  pure def cancelledByHolder(s: State): State =
    if (s.cancelled) { ...s, refused: s.refused + 1 }
    else {
      ...s,
      cancelled: true,
      accepted: s.accepted + 1,
      wanted: false,
      receiver: if (s.receiver == Receiving) GotCompletion else s.receiver,
    }

  // A cancellation that comes before the start ends the stream at the start, whatever the interval is. Otherwise the
  // start schedules the timer, and the scheduler throws for an interval of zero.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GraphStages.scala:255-261
  pure def begun(atOnce: bool, zeroInterval: bool): State = {
    val s = materialized(zeroInterval)
    if (atOnce) cancelledByHolder(s)
    else if (zeroInterval) { ...s, receiver: GotFailure }
    else s
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GraphStages.scala:260
  pure def isTickTime(now: int): bool = now >= INITIAL_DELAY and (now - INITIAL_DELAY) % INTERVAL == 0

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GraphStages.scala:265-266
  pure def ticked(before: State): State = {
    val s = { ...before, now: before.now + 1 }
    if (isTickTime(s.now) and s.wanted) { ...s, wanted: false, gotAt: s.gotAt.append(s.now) } else s
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GraphStages.scala:263
  pure def asked(s: State): State = { ...s, wanted: true }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GraphStages.scala:263
  pure def left(s: State): State = { ...s, wanted: false, receiver: Left }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/TickSourceSpec.scala:133-140
  action begin(atOnce: bool, zeroInterval: bool): bool = all {
    state' = begun(atOnce, zeroInterval),
    lastAction' = Begin({ atOnce: atOnce, zeroInterval: zeroInterval }),
  }

  // fraktor-added: with and without a cancellation before the start, and with a valid and an invalid interval.
  action init: bool = {
    nondet atOnce = Set(true, false).oneOf()
    nondet zeroInterval = Set(true, false).oneOf()
    begin(atOnce, zeroInterval)
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GraphStages.scala:260
  action timePasses: bool = all {
    state.now < MAX_NOW,
    state' = ticked(state),
    lastAction' = TimePasses,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GraphStages.scala:263
  action receiverAsks: bool = all {
    state.receiver == Receiving,
    not(state.wanted),
    state' = asked(state),
    lastAction' = ReceiverAsks,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GraphStages.scala:263
  action receiverLeaves: bool = all {
    state.receiver == Receiving,
    state' = left(state),
    lastAction' = ReceiverLeaves,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GraphStages.scala:268-272
  action holderCancels: bool = all {
    state.accepted + state.refused < MAX_CALLS,
    state' = cancelledByHolder(state),
    lastAction' = HolderCancels,
  }

  // fraktor-added: next-state relation of the model.
  action step: bool = any { timePasses, receiverAsks, receiverLeaves, holderCancels }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/Source.scala:466-470
  val ticksComeAtTheirTimes: bool = state.gotAt.indices().forall(i => and {
    TICK_TIMES.contains(state.gotAt[i]),
    i > 0 implies state.gotAt[i - 1] < state.gotAt[i],
  })

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/TickSourceSpec.scala:110-119
  val oneCallIsAccepted: bool = and {
    state.accepted <= 1,
    state.refused > 0 implies state.accepted == 1,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/TickSourceSpec.scala:121-131
  val onlyTheHolderCancels: bool = state.cancelled iff state.accepted > 0

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/TickSourceSpec.scala:133-140
  val aCancelledStreamHasEnded: bool = state.cancelled implies state.receiver != Receiving

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GraphStages.scala:256-272
  val onlyTheHolderCompletes: bool = state.receiver == GotCompletion implies state.cancelled

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/LightArrayRevolverScheduler.scala:242-246
  val aZeroIntervalNeverRuns: bool = state.zeroInterval implies (state.receiver != Receiving and state.gotAt == [])

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/LightArrayRevolverScheduler.scala:242-246
  val onlyAZeroIntervalFails: bool = state.receiver == GotFailure implies state.zeroInterval

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GraphStages.scala:259-260
  val aCancellationBeforeTheStartWins: bool = match lastAction {
    | Begin(start) => start.atOnce implies state.receiver == GotCompletion
    | _ => true
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GraphStages.scala:244-283
  val invariant: bool = and {
    ticksComeAtTheirTimes,
    oneCallIsAccepted,
    onlyTheHolderCancels,
    aCancelledStreamHasEnded,
    onlyTheHolderCompletes,
    aZeroIntervalNeverRuns,
    onlyAZeroIntervalFails,
    aCancellationBeforeTheStartWins,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/TickSourceSpec.scala:26-36
  run ticksAnswerTheDemandTest = begin(false, false)
    .then(receiverAsks).then(timePasses).then(timePasses).expect(state.gotAt == [] and invariant)
    .then(timePasses).expect(state.gotAt == [3] and invariant)
    .then(receiverAsks).then(timePasses).expect(state.gotAt == [3] and invariant)
    .then(timePasses).expect(state.gotAt == [3, 5] and invariant)
    .then(receiverLeaves).then(timePasses).then(timePasses)
    .expect(state.gotAt == [3, 5] and not(state.cancelled) and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/TickSourceSpec.scala:38-53
  run aTickWithoutADemandIsLostTest = begin(false, false)
    .then(timePasses).then(timePasses).then(timePasses).then(timePasses)
    .then(receiverAsks).expect(state.wanted and state.gotAt == [] and invariant)
    .then(timePasses).expect(state.gotAt == [5] and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/TickSourceSpec.scala:94-108
  run cancellationEndsADemandTest = begin(false, false)
    .then(receiverAsks).then(timePasses).then(timePasses).then(timePasses)
    .then(receiverAsks).then(timePasses).then(holderCancels)
    .expect(state.receiver == GotCompletion and state.cancelled and invariant)
    .then(timePasses).expect(state.gotAt == [3] and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/TickSourceSpec.scala:110-119
  run onlyTheFirstCancellationCountsTest = begin(false, false)
    .then(holderCancels).expect(state.accepted == 1 and state.receiver == GotCompletion and invariant)
    .then(holderCancels).expect(state.accepted == 1 and state.refused == 1 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/TickSourceSpec.scala:133-140
  run cancellationRightAfterTheMaterializationTest = begin(true, false)
    .expect(state.receiver == GotCompletion and state.cancelled and invariant)
    .then(holderCancels).expect(state.refused == 1 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GraphStages.scala:268-274
  run aLeaverDoesNotCancelTest = begin(false, false)
    .then(receiverAsks).then(receiverLeaves).expect(not(state.cancelled) and invariant)
    .then(holderCancels).expect(state.accepted == 1 and state.receiver == Left and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/LightArrayRevolverScheduler.scala:242-246
  run aZeroIntervalFailsAtTheStartTest = begin(false, true)
    .expect(state.receiver == GotFailure and not(state.cancelled) and invariant)
    .then(timePasses).then(timePasses).then(timePasses).expect(state.gotAt == [] and invariant)
    .then(holderCancels).expect(state.accepted == 1 and state.receiver == GotFailure and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GraphStages.scala:255-261
  run aCancellationHidesAZeroIntervalTest = begin(true, true)
    .expect(state.receiver == GotCompletion and state.cancelled and invariant)
    .then(holderCancels).expect(state.refused == 1 and invariant)
}
