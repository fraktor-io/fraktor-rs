// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// spec-version: 0.2.0
//
// What the sender and the receiver of `takeWithin` and `dropWithin` see while time passes.
//
// Time moves in ticks, and the window lasts WINDOW ticks from the start. `takeWithin` ends the stream
// when the window ends. `dropWithin` drops what comes until then, and what comes just at the end.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:2235-2251, stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:2256-2283
// spec: stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowTakeWithinSpec.scala:25-66, stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowDropWithinSpec.scala:25-62, stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowWithContextSpec.scala:128-174
// Differences: none.
module time_window_contract {
  // fraktor-added: the length of the window in ticks.
  pure val WINDOW = 2

  // fraktor-added: bound of the time in one run of the model.
  pure val MAX_NOW = 4

  // fraktor-added: bound of the elements that the sender gives in one run of the model.
  pure val MAX_GIVEN = 3

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:2235-2256
  type Operator = TakeWithin | DropWithin

  // fraktor-added: how the sender ended, by itself or not.
  type Sender = Sending | Completed | Cancelled

  // fraktor-added: what the receiver knows about the end.
  type Receiver = Receiving | GotCompletion

  // `times` has the tick of each element given. The elements are numbered from 1, and `got` has the
  // numbers that reached the receiver.
  // fraktor-added: one record for the operator and its two neighbours.
  type State = {
    operator: Operator,
    now: int,
    times: List[int],
    asked: bool,
    wanted: bool,
    got: List[int],
    sender: Sender,
    receiver: Receiver,
  }

  // fraktor-added: the step that a replay plays.
  type Action = Start({ operator: Operator }) | TimePasses | ReceiverAsks | SenderGives | SenderCompletes

  // fraktor-added: the one state variable.
  var state: State

  // fraktor-added: names the step for the replay.
  var lastAction: Action

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:2260
  pure def initialOf(operator: Operator): State = {
    operator: operator,
    now: 0,
    times: [],
    asked: false,
    wanted: false,
    got: [],
    sender: Sending,
    receiver: Receiving,
  }

  // fraktor-added: `completeStage` closes both neighbours.
  pure def ended(s: State): State = {
    ...s,
    asked: false,
    wanted: false,
    sender: if (s.sender == Sending) Cancelled else s.sender,
    receiver: GotCompletion,
  }

  // The timer of `takeWithin` fires when the window ends.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:2245-2247
  pure def ticked(before: State): State = {
    val s = { ...before, now: before.now + 1 }
    if (s.operator == TakeWithin and s.now == WINDOW and s.receiver == Receiving) ended(s) else s
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:2264
  pure def drops(s: State): bool = s.operator == DropWithin and s.now <= WINDOW

  // A dropped element leaves the demand with the sender.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:2263-2274
  pure def pushed(before: State): State = {
    val s = { ...before, times: before.times.append(before.now) }
    if (drops(s)) { ...s, asked: true }
    else { ...s, asked: false, wanted: false, got: s.got.append(s.times.length()) }
  }

  // fraktor-added: starts the stream of one operator.
  action start(operator: Operator): bool = all {
    state' = initialOf(operator),
    lastAction' = Start({ operator: operator }),
  }

  // fraktor-added: both operators.
  action init: bool = {
    nondet operator = Set(TakeWithin, DropWithin).oneOf()
    start(operator)
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:2245
  action timePasses: bool = all {
    state.now < MAX_NOW,
    state' = ticked(state),
    lastAction' = TimePasses,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:2276
  action receiverAsks: bool = all {
    state.receiver == Receiving,
    not(state.wanted),
    state' = { ...state, wanted: true, asked: true },
    lastAction' = ReceiverAsks,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:2263
  action senderGives: bool = all {
    state.asked,
    state.times.length() < MAX_GIVEN,
    state' = pushed(state),
    lastAction' = SenderGives,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowDropWithinSpec.scala:54-62
  action senderCompletes: bool = all {
    state.sender == Sending,
    state' = ended({ ...state, sender: Completed }),
    lastAction' = SenderCompletes,
  }

  // fraktor-added: next-state relation of the model.
  action step: bool = any { timePasses, receiverAsks, senderGives, senderCompletes }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowTakeWithinSpec.scala:43-52
  val takeEndsWithTheWindow: bool = state.operator == TakeWithin implies and {
    state.now >= WINDOW implies state.receiver == GotCompletion,
    state.got.length() == state.times.length(),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowDropWithinSpec.scala:42-48
  val dropLosesExactlyTheWindow: bool = state.operator == DropWithin implies
    state.times.indices().forall(i =>
      state.times[i] > WINDOW iff state.got.indices().exists(j => state.got[j] == i + 1))

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowDropWithinSpec.scala:50
  val onlyTakeCancels: bool = state.sender == Cancelled implies state.operator == TakeWithin

  // The demand of the receiver outlives a dropped element.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:2264-2265
  val demandReachesTheSender: bool = state.asked == state.wanted

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:2235-2283
  val invariant: bool = and {
    takeEndsWithTheWindow,
    dropLosesExactlyTheWindow,
    onlyTakeCancels,
    demandReachesTheSender,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowTakeWithinSpec.scala:25-53
  run takeGivesUntilTheWindowEndsTest = start(TakeWithin)
    .then(receiverAsks).then(senderGives)
    .then(timePasses).then(receiverAsks).then(senderGives)
    .expect(state.got == [1, 2] and state.receiver == Receiving and invariant)
    .then(timePasses).expect(state.receiver == GotCompletion and state.sender == Cancelled and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:2245
  run takeEndsWithADemandLeftTest = start(TakeWithin)
    .then(receiverAsks).then(timePasses).expect(state.asked and invariant)
    .then(timePasses).expect(state.receiver == GotCompletion and state.got == [] and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowTakeWithinSpec.scala:55-66
  run takeCompletesBeforeTheWindowEndsTest = start(TakeWithin)
    .then(receiverAsks).then(senderGives).then(senderCompletes)
    .expect(state.receiver == GotCompletion and state.sender == Completed and invariant)
    .then(timePasses).then(timePasses).expect(state.got == [1] and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:2264-2272
  run dropLosesTheEndOfTheWindowTest = start(DropWithin)
    .then(receiverAsks).then(senderGives).expect(state.asked and invariant)
    .then(timePasses).then(timePasses).then(senderGives).expect(state.got == [] and state.asked and invariant)
    .then(timePasses).then(senderGives).expect(state.got == [3] and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowDropWithinSpec.scala:46-51
  run dropGivesAllAfterTheWindowTest = start(DropWithin)
    .then(timePasses).then(timePasses).then(timePasses)
    .then(receiverAsks).then(senderGives).then(receiverAsks).then(senderGives)
    .expect(state.got == [1, 2] and invariant)
    .then(senderCompletes).expect(state.receiver == GotCompletion and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowDropWithinSpec.scala:54-62
  run dropCompletesBeforeTheWindowEndsTest = start(DropWithin)
    .then(senderCompletes).expect(state.receiver == GotCompletion and state.sender == Completed and invariant)
}
