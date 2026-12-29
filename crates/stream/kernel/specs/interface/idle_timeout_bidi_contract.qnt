// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// spec-version: 0.2.0
//
// What the senders and the receivers on both sides of `BidiFlow.bidirectionalIdleTimeout` see.
//
// Time moves in steps of half a second. The timeout is 2 seconds, so the operator looks at its deadline once a
// second. Each step leaves the stream at rest.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: stream/src/main/scala/org/apache/pekko/stream/impl/Timers.scala:44-52, stream/src/main/scala/org/apache/pekko/stream/impl/Timers.scala:168-208, stream/src/main/scala/org/apache/pekko/stream/scaladsl/BidiFlow.scala:314-324
// spec: stream-tests/src/test/scala/org/apache/pekko/stream/impl/TimeoutsSpec.scala:297-442
// Differences: none.
module idle_timeout_bidi_contract {
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/impl/TimeoutsSpec.scala:333-381
  // The timeout, in half seconds.
  pure val TIMEOUT = 4

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/Timers.scala:44-52
  // The time between two looks at the deadline, in half seconds.
  pure val INTERVAL = 2

  // fraktor-added: bound of the elements that a sender gives in one run of the model.
  pure val MAX_GIVEN = 3

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/Timers.scala:168-173
  pure val DIRECTIONS = Set(Upper, Lower)

  // The deadline counts from the start of the stream.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/Timers.scala:189-192
  pure val STARTED: State = {
    idle: 0,
    untilCheck: INTERVAL,
    channels: DIRECTIONS.mapBy(_ => { asked: false, got: 0, sender: Sending, receiver: Receiving }),
  }

  // `Upper` leads from `in1` to `out1`, and `Lower` from `in2` to `out2`.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/Timers.scala:168-173
  type Direction = Upper | Lower

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/impl/TimeoutsSpec.scala:374-376
  type Failure = TimedOut | SenderFailed

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/Timers.scala:200-202
  type Sender = Sending | Completed | Failed | Cancelled

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/Timers.scala:200-202
  type Receiver = Receiving | GotCompletion | GotFailure(Failure) | Left

  // `asked` is a demand that has reached the sender.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/Timers.scala:194-203
  type Channel = { asked: bool, got: int, sender: Sender, receiver: Receiver }

  // `idle` is the time since the last element of either direction, and `untilCheck` that until the next look.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/Timers.scala:177-192
  type State = { idle: int, untilCheck: int, channels: Direction -> Channel }

  // fraktor-added: the step that a replay plays.
  type Action =
    | Start
    | TimePasses
    | ReceiverAsks({ direction: Direction })
    | SenderGives({ direction: Direction })
    | SenderCompletes({ direction: Direction })
    | SenderFails({ direction: Direction })
    | ReceiverCancels({ direction: Direction })
    | Idle

  // fraktor-added: the one state variable.
  var state: State

  // fraktor-added: names the step for the replay.
  var lastAction: Action

  // The operator runs until both directions have ended.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/Timers.scala:200-202
  pure def runs(s: State): bool = DIRECTIONS.exists(d => s.channels.get(d).receiver == Receiving)

  // An end of the operator that reaches everybody who has not ended yet.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/impl/TimeoutsSpec.scala:374-380
  pure def failsAll(s: State, failure: Failure): State = {
    ...s,
    channels: DIRECTIONS.mapBy(d => {
      val one = s.channels.get(d)
      {
        ...one,
        asked: false,
        sender: if (one.sender == Sending) Cancelled else one.sender,
        receiver: if (one.receiver == Receiving) GotFailure(failure) else one.receiver,
      }
    }),
  }

  // The operator fails at the first look after the deadline. The deadline itself is not too late.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/Timers.scala:185-192
  pure def afterHalfASecond(s: State): State = {
    val later = { ...s, idle: s.idle + 1, untilCheck: s.untilCheck - 1 }
    if (later.untilCheck > 0) later
    else if (later.idle > TIMEOUT) failsAll({ ...later, untilCheck: INTERVAL }, TimedOut)
    else { ...later, untilCheck: INTERVAL }
  }

  // An element of either direction moves the one deadline.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/Timers.scala:194-198
  pure def passesElement(s: State, d: Direction): State = {
    ...s,
    idle: 0,
    channels: s.channels.setBy(d, one => { ...one, asked: false, got: one.got + 1 }),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/Timers.scala:201
  pure def completes(s: State, d: Direction): State = {
    ...s,
    channels: s.channels.setBy(d, one => { ...one, asked: false, sender: Completed, receiver: GotCompletion }),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/Timers.scala:202
  pure def cancels(s: State, d: Direction): State = {
    ...s,
    channels: s.channels.setBy(d, one => { ...one, asked: false, sender: Cancelled, receiver: Left }),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/impl/TimeoutsSpec.scala:383-409
  pure def fails(s: State, d: Direction): State =
    failsAll({ ...s, channels: s.channels.setBy(d, one => { ...one, sender: Failed }) }, SenderFailed)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/Timers.scala:189-192
  action init: bool = all {
    state' = STARTED,
    lastAction' = Start,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/Timers.scala:185-187
  action timePasses: bool = all {
    runs(state),
    state' = afterHalfASecond(state),
    lastAction' = TimePasses,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/Timers.scala:200
  action receiverAsks(d: Direction): bool = all {
    state.channels.get(d).receiver == Receiving,
    not(state.channels.get(d).asked),
    state' = { ...state, channels: state.channels.setBy(d, one => { ...one, asked: true }) },
    lastAction' = ReceiverAsks({ direction: d }),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/Timers.scala:195-198
  action senderGives(d: Direction): bool = all {
    state.channels.get(d).asked,
    state.channels.get(d).got < MAX_GIVEN,
    state' = passesElement(state, d),
    lastAction' = SenderGives({ direction: d }),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/Timers.scala:201
  action senderCompletes(d: Direction): bool = all {
    state.channels.get(d).sender == Sending,
    state' = completes(state, d),
    lastAction' = SenderCompletes({ direction: d }),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/impl/TimeoutsSpec.scala:402-408
  action senderFails(d: Direction): bool = all {
    state.channels.get(d).sender == Sending,
    state' = fails(state, d),
    lastAction' = SenderFails({ direction: d }),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/Timers.scala:202
  action receiverCancels(d: Direction): bool = all {
    state.channels.get(d).receiver == Receiving,
    state' = cancels(state, d),
    lastAction' = ReceiverCancels({ direction: d }),
  }

  // fraktor-added: terminal stutter once both directions have ended, so that Apalache reports no deadlock there.
  action idle: bool = all {
    not(runs(state)),
    state' = state,
    lastAction' = Idle,
  }

  // fraktor-added: next-state relation of the model. `luck` lets a simulation live until the timeout.
  action step: bool = {
    nondet d = DIRECTIONS.oneOf()
    nondet luck = 1.to(8).oneOf()
    any {
      timePasses,
      receiverAsks(d),
      all { luck < 5, senderGives(d) },
      all { luck == 1, senderCompletes(d) },
      all { luck == 2, receiverCancels(d) },
      all { luck == 3, senderFails(d) },
      idle,
    }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/impl/TimeoutsSpec.scala:411-442
  val onlyIdlenessTimesOut: bool = DIRECTIONS.forall(d =>
    state.channels.get(d).receiver == GotFailure(TimedOut) implies state.idle > TIMEOUT)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/impl/TimeoutsSpec.scala:333-381
  val idlenessEndsInTime: bool = runs(state) implies state.idle < TIMEOUT + INTERVAL

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/Timers.scala:194-198
  val everyElementMovesTheDeadline: bool = match lastAction {
    | SenderGives(_) => state.idle == 0
    | _ => true
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/impl/TimeoutsSpec.scala:374-408
  val aFailureReachesBothDirections: bool =
    DIRECTIONS.exists(d => match state.channels.get(d).receiver {
      | GotFailure(_) => true
      | _ => false
    }) implies DIRECTIONS.forall(d =>
      state.channels.get(d).receiver != Receiving and state.channels.get(d).sender != Sending)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/Timers.scala:201-202
  val completionAndCancelStayInTheirDirection: bool = DIRECTIONS.forall(d => {
    val one = state.channels.get(d)
    and {
      one.receiver == GotCompletion iff one.sender == Completed,
      one.receiver == Left implies one.sender == Cancelled,
      one.receiver == Receiving iff one.sender == Sending,
    }
  })

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/impl/TimeoutsSpec.scala:402-408
  val aFailureHasItsCause: bool = DIRECTIONS.forall(d =>
    state.channels.get(d).receiver == GotFailure(SenderFailed) implies
      DIRECTIONS.exists(other => state.channels.get(other).sender == Failed))

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/impl/TimeoutsSpec.scala:297-442
  val invariant: bool = and {
    onlyIdlenessTimesOut,
    idlenessEndsInTime,
    everyElementMovesTheDeadline,
    aFailureReachesBothDirections,
    completionAndCancelStayInTheirDirection,
    aFailureHasItsCause,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/impl/TimeoutsSpec.scala:299-304
  run elementsPassInBothDirectionsTest = init
    .then(receiverAsks(Lower)).then(receiverAsks(Upper)).then(senderGives(Upper)).then(senderGives(Lower))
    .expect(DIRECTIONS.forall(d => state.channels.get(d).got == 1) and invariant)
    .then(senderCompletes(Upper)).expect(state.channels.get(Lower).receiver == Receiving and invariant)
    .then(receiverAsks(Lower)).then(senderGives(Lower)).then(senderCompletes(Lower)).expect(not(runs(state)) and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/impl/TimeoutsSpec.scala:306-331
  run oneWayTrafficIsEnoughTest = init
    .then(receiverAsks(Upper)).then(receiverAsks(Lower)).then(senderGives(Upper)).then(2.reps(_ => timePasses))
    .then(receiverAsks(Upper)).then(senderGives(Upper)).then(2.reps(_ => timePasses))
    .then(receiverAsks(Upper)).then(senderGives(Upper)).then(2.reps(_ => timePasses)).expect(runs(state) and invariant)
    .then(senderCompletes(Upper)).then(senderCompletes(Lower))
    .expect(DIRECTIONS.forall(d => state.channels.get(d).receiver == GotCompletion) and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/impl/TimeoutsSpec.scala:333-381
  run eitherDirectionPostponesTheTimeoutTest = init
    .then(receiverAsks(Upper)).then(receiverAsks(Lower)).then(senderGives(Upper)).then(3.reps(_ => timePasses))
    .then(senderGives(Lower)).then(3.reps(_ => timePasses)).then(receiverAsks(Upper)).then(senderGives(Upper))
    .then(2.reps(_ => timePasses)).then(receiverAsks(Lower)).then(senderGives(Lower))
    .then(5.reps(_ => timePasses)).expect(runs(state) and invariant)
    .then(timePasses).expect(DIRECTIONS.forall(d => state.channels.get(d).receiver == GotFailure(TimedOut)))
    .expect(DIRECTIONS.forall(d => state.channels.get(d).sender == Cancelled) and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/impl/TimeoutsSpec.scala:383-409
  run aFailureOfTheUpperSenderReachesAllTest = init
    .then(senderFails(Upper)).expect(DIRECTIONS.forall(d => state.channels.get(d).receiver == GotFailure(SenderFailed)))
    .expect(state.channels.get(Lower).sender == Cancelled and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/impl/TimeoutsSpec.scala:383-409
  run aFailureOfTheLowerSenderReachesAllTest = init
    .then(receiverAsks(Upper)).then(senderFails(Lower)).expect(state.channels.get(Upper).sender == Cancelled and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/impl/TimeoutsSpec.scala:411-442
  run theDeadlineCountsFromTheStartTest = init
    .then(receiverAsks(Lower)).then(receiverAsks(Upper)).then(5.reps(_ => timePasses)).expect(runs(state) and invariant)
    .then(timePasses).expect(not(runs(state)) and state.idle == TIMEOUT + INTERVAL and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/impl/TimeoutsSpec.scala:411-442
  run bothSendersCompleteBeforeTheTimeoutTest = init
    .then(receiverAsks(Lower)).then(receiverAsks(Upper)).then(timePasses)
    .then(senderCompletes(Upper)).then(senderCompletes(Lower)).expect(not(runs(state)) and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/Timers.scala:185-202
  run oneOpenDirectionTimesOutTest = init
    .then(senderCompletes(Upper)).then(6.reps(_ => timePasses))
    .expect(state.channels.get(Lower).receiver == GotFailure(TimedOut) and invariant)
    .expect(state.channels.get(Upper).receiver == GotCompletion)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/Timers.scala:202
  run aCancelLeavesTheOtherDirectionTest = init
    .then(receiverAsks(Upper)).then(receiverCancels(Lower)).then(senderGives(Upper))
    .expect(state.channels.get(Lower).sender == Cancelled and state.channels.get(Upper).got == 1 and invariant)
    .then(receiverCancels(Upper)).expect(not(runs(state)) and invariant)
}
