// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// spec-version: 0.2.0
//
// What the sender and two subscribers of a `Sink.asPublisher(fanout = true)` see.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: stream/src/main/scala/org/apache/pekko/stream/scaladsl/Sink.scala:307-309, stream/src/main/scala/org/apache/pekko/stream/impl/FanoutPublisherBridgeStage.scala:45-246, stream/src/main/scala/org/apache/pekko/stream/impl/SubscriberManagement.scala:67-320, stream/src/main/scala/org/apache/pekko/stream/impl/ResizableMultiReaderRingBuffer.scala:30-185, stream/src/main/scala/org/apache/pekko/stream/impl/fusing/ActorGraphInterpreter.scala:98-296
// spec: stream-tests/src/test/scala/org/apache/pekko/stream/impl/FanoutPublisherBehaviorSpec.scala:43-285, stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowFromFutureSpec.scala:67-125
// Differences: none.
//
// Every step runs until the graph rests. The buffers of the asynchronous boundaries in front of the stage
// take elements before the stage asks for them, so the sender sees the demand of these buffers. Element `n`
// is the n-th one that the sender gives.
module fanout_publisher_sink_contract {
  // The largest size of the buffer, which is also the one of the boundaries.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/FanoutPublisherBridgeStage.scala:62
  pure val MAX_BUFFER = 2

  // `Flow.async` runs in an island of its own, so there is one boundary before it and one behind it.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/Sink.scala:308
  pure val BOUNDARIES = 2

  // fraktor-added: bound of the elements in one run of the model.
  pure val MAX_GIVEN = 6

  // fraktor-added: bound of the demand of one subscriber.
  pure val MAX_DEMAND = 4

  // fraktor-added: a subscriber that has not subscribed.
  pure val ABSENT: Seen = { phase: Absent, got: 0, last: 0 }

  // fraktor-added: the places of the two subscribers of the model. A new subscriber may take a place that is free again.
  type Who = First | Second

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreter.scala:920-935
  type Sender = Sending | Finished | Broke | Cancelled

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/SubscriberManagement.scala:23-45
  type Phase = Absent | Reading | GotCompletion | GotFailure | GotShutdown | GotTimeout | GotRefusal | Gone

  // `Draining` is `Completed` while a subscriber has not read everything. The others say with what a
  // publisher that has shut down answers.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/FanoutPublisherBridgeStage.scala:216-246
  type Publisher = Accepting | Draining | ClosedByCompletion | ClosedByFailure | ClosedByLeaving | ClosedByTimeout

  // fraktor-added: what a replay compares for one subscriber.
  type Seen = { phase: Phase, got: int, last: int }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/SubscriberManagement.scala:49-61
  type Cursor = { at: int, demand: int }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/SubscriberManagement.scala:92-99
  type State = {
    // fraktor-added: what a replay compares.
    sender: Sender, asked: bool, first: Seen, second: Seen,
    // The elements that the sender has given, that the stage has written, and that it still waits for.
    given: int, written: int, wanted: int,
    firstCursor: Cursor, secondCursor: Cursor,
    publisher: Publisher, warns: bool, everSubscribed: bool,
  }

  // fraktor-added: the step that a replay plays.
  type Action =
    | Begin({ warns: bool })
    | Subscribe({ who: Who })
    | Request({ who: Who, elements: int })
    | RequestNothing({ who: Who })
    | Leave({ who: Who })
    | SenderGives
    | SenderFinishes
    | SenderFails
    | WaitLong

  // fraktor-added: the one state variable.
  var state: State

  // fraktor-added: names the step for the replay.
  var lastAction: Action

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/FanoutPublisherBridgeStage.scala:86-89
  pure def initial(warns: bool): State = {
    sender: Sending, asked: true, first: ABSENT, second: ABSENT,
    given: 0, written: 0, wanted: 0,
    firstCursor: { at: 0, demand: 0 }, secondCursor: { at: 0, demand: 0 },
    publisher: Accepting, warns: warns, everSubscribed: false,
  }

  // fraktor-added: the smaller of two numbers.
  pure def least(a: int, b: int): int = if (a < b) a else b

  // fraktor-added: the larger of two numbers.
  pure def most(a: int, b: int): int = if (a < b) b else a

  // fraktor-added: what one subscriber has seen.
  pure def seenBy(s: State, who: Who): Seen = match who { | First => s.first | Second => s.second }

  // fraktor-added: the cursor of one subscriber.
  pure def cursorOf(s: State, who: Who): Cursor = match who { | First => s.firstCursor | Second => s.secondCursor }

  // fraktor-added: one subscriber has seen something.
  pure def withSeen(s: State, who: Who, seen: Seen): State =
    match who { | First => { ...s, first: seen } | Second => { ...s, second: seen } }

  // fraktor-added: the cursor of one subscriber has moved.
  pure def withCursor(s: State, who: Who, cursor: Cursor): State =
    match who { | First => { ...s, firstCursor: cursor } | Second => { ...s, secondCursor: cursor } }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/SubscriberManagement.scala:89-99
  pure def reads(s: State, who: Who): bool = seenBy(s, who).phase == Reading

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/SubscriberManagement.scala:89-99
  pure def hasReader(s: State): bool = reads(s, First) or reads(s, Second)

  // fraktor-added: a predicate that holds for both subscribers.
  pure def ofBoth(s: State, holds: (Seen, Cursor) => bool): bool =
    holds(s.first, s.firstCursor) and holds(s.second, s.secondCursor)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/ResizableMultiReaderRingBuffer.scala:145-165
  pure def oldest(s: State): int =
    least(if (reads(s, First)) s.firstCursor.at else s.written, if (reads(s, Second)) s.secondCursor.at else s.written)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/SubscriberManagement.scala:173-180
  pure def highestDemand(s: State): int =
    most(if (reads(s, First)) s.firstCursor.demand else 0, if (reads(s, Second)) s.secondCursor.demand else 0)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/SubscriberManagement.scala:172-187
  pure def moreWanted(s: State): State = {
    val room = MAX_BUFFER - (s.written - oldest(s))
    val desired = least(highestDemand(s), room) - s.wanted
    if (s.publisher == Accepting and desired > 0) { ...s, wanted: s.wanted + desired } else s
  }

  // Gives a subscriber the elements that are there and that it asked for.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/SubscriberManagement.scala:140-157
  pure def served(s: State, who: Who): State = {
    val cursor = cursorOf(s, who)
    val seen = seenBy(s, who)
    val count = if (seen.phase == Reading) least(cursor.demand, s.written - cursor.at) else 0
    if (count == 0) s
    else withSeen(
      withCursor(s, who, { at: cursor.at + count, demand: cursor.demand - count }),
      who, { ...seen, got: seen.got + count, last: cursor.at + count })
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreter.scala:920-935
  pure def senderCancelled(s: State): State = if (s.sender == Sending) { ...s, sender: Cancelled } else s

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/SubscriberManagement.scala:304-320
  pure def unregistered(s: State, who: Who, phase: Phase): State = {
    val left = withSeen(s, who, { ...seenBy(s, who), phase: phase })
    if (hasReader(left)) moreWanted(left)
    else senderCancelled({ ...left, publisher: ClosedByLeaving })
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/SubscriberManagement.scala:220-245
  pure def completedIfDone(s: State, who: Who): State =
    if (reads(s, who) and cursorOf(s, who).at == s.written) withSeen(s, who, { ...seenBy(s, who), phase: GotCompletion })
    else s

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/SubscriberManagement.scala:220-245
  pure def upstreamCompleted(s: State): State = {
    val first = completedIfDone(s, First)
    val both = completedIfDone(first, Second)
    if (hasReader(both)) { ...both, publisher: Draining } else { ...both, publisher: ClosedByCompletion }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/SubscriberManagement.scala:195-218
  pure def written(s: State): State = {
    val someoneAsks = highestDemand(s) > 0
    val stored = { ...s, wanted: s.wanted - 1, written: s.written + 1 }
    val first = served(stored, First)
    val both = served(first, Second)
    if (someoneAsks) moreWanted(both) else both
  }

  // The stage takes one element from the boundary, or learns that there will be none.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/ActorGraphInterpreter.scala:98-296
  pure def pumped(s: State): State =
    if (s.publisher != Accepting) s
    else if (s.given > s.written) (if (s.wanted > 0) written(s) else s)
    else if (s.sender == Finished) upstreamCompleted(s)
    else s

  // fraktor-added: the graph rests, and the sender sees the demand of the boundaries.
  pure def rested(s: State): State = {
    val pumpedOut = 0.to(MAX_GIVEN).fold(s, (now, _) => pumped(now))
    { ...pumpedOut, asked: pumpedOut.sender == Sending
        and pumpedOut.given - pumpedOut.written < BOUNDARIES * MAX_BUFFER }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/SubscriberManagement.scala:259-279
  pure def joined(s: State, who: Who): State = {
    val seen = ABSENT
    match s.publisher {
      | Accepting => withCursor(withSeen({ ...s, everSubscribed: true }, who, { ...seen, phase: Reading }), who,
          { at: oldest(s), demand: 0 })
      | Draining => withCursor(withSeen(s, who, { ...seen, phase: Reading }), who, { at: oldest(s), demand: 0 })
      | ClosedByCompletion => withSeen(s, who, { ...seen, phase: GotCompletion })
      | ClosedByFailure => withSeen(s, who, { ...seen, phase: GotFailure })
      | ClosedByLeaving => withSeen(s, who, { ...seen, phase: GotShutdown })
      | ClosedByTimeout => withSeen(s, who, { ...seen, phase: GotTimeout })
    }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/SubscriberManagement.scala:117-170
  pure def requested(s: State, who: Who, elements: int): State = {
    val cursor = cursorOf(s, who)
    val asking = withCursor(s, who, { ...cursor, demand: cursor.demand + elements })
    val answered = served(asking, who)
    if (s.publisher == Draining and cursorOf(answered, who).at == s.written) unregistered(answered, who, GotCompletion)
    else moreWanted(answered)
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/SubscriberManagement.scala:250-254
  pure def failedReader(s: State, who: Who): State =
    if (reads(s, who)) withSeen(s, who, { ...seenBy(s, who), phase: GotFailure }) else s

  // A failure passes the elements that wait in the boundaries.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/FanoutPublisherBridgeStage.scala:152-157
  pure def upstreamFailed(s: State): State =
    if (s.publisher == Accepting) { ...failedReader(failedReader(s, First), Second), publisher: ClosedByFailure } else s

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/FanoutPublisherBridgeStage.scala:91-108
  pure def timedOut(s: State): State =
    if (s.publisher == Accepting and not(s.everSubscribed) and not(s.warns))
      senderCancelled({ ...s, publisher: ClosedByTimeout })
    else s

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/Sink.scala:307-309
  action begin(warns: bool): bool = all { state' = initial(warns), lastAction' = Begin({ warns: warns }) }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/Sink.scala:307-309
  action init: bool = {
    nondet warns = Set(true, false).oneOf()
    begin(warns)
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/FanoutPublisherBridgeStage.scala:193-206
  action subscribe(who: Who): bool = all {
    not(reads(state, who)),
    state' = rested(joined(state, who)), lastAction' = Subscribe({ who: who }),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/FanoutPublisherBridgeStage.scala:179-180
  action request(who: Who, elements: int): bool = all {
    reads(state, who), cursorOf(state, who).demand + elements <= MAX_DEMAND,
    state' = rested(requested(state, who, elements)), lastAction' = Request({ who: who, elements: elements }),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/SubscriberManagement.scala:120-123
  action requestNothing(who: Who): bool = all {
    reads(state, who),
    state' = rested(unregistered(state, who, GotRefusal)), lastAction' = RequestNothing({ who: who }),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/FanoutPublisherBridgeStage.scala:182-183
  action leave(who: Who): bool = all {
    reads(state, who),
    state' = rested(unregistered(state, who, Gone)), lastAction' = Leave({ who: who }),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/FanoutPublisherBridgeStage.scala:141-147
  action senderGives: bool = all {
    state.asked, state.given < MAX_GIVEN,
    state' = rested({ ...state, given: state.given + 1 }), lastAction' = SenderGives,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/FanoutPublisherBridgeStage.scala:149-150
  action senderFinishes: bool = all {
    state.sender == Sending,
    state' = rested({ ...state, sender: Finished }), lastAction' = SenderFinishes,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/FanoutPublisherBridgeStage.scala:152-157
  action senderFails: bool = all {
    state.sender == Sending,
    state' = rested(upstreamFailed({ ...state, sender: Broke })), lastAction' = SenderFails,
  }

  // The clock passes the subscription timeout.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/FanoutPublisherBridgeStage.scala:86-108
  action waitLong: bool = all { state' = rested(timedOut(state)), lastAction' = WaitLong }

  // fraktor-added: one of the subscribers acts.
  action subscriberActs: bool = {
    nondet who = Set(First, Second).oneOf()
    nondet elements = Set(1, 3).oneOf()
    any { subscribe(who), request(who, elements), requestNothing(who), leave(who) }
  }

  // fraktor-added: next-state relation of the model.
  action step: bool = any { subscriberActs, senderGives, senderFinishes, senderFails, waitLong }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/ResizableMultiReaderRingBuffer.scala:98-123
  val theFastestIsNotTooFarAhead: bool = state.written - oldest(state) <= MAX_BUFFER

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/SubscriberManagement.scala:195-218
  val aSubscriberMissesNothing: bool =
    ofBoth(state, (seen, cursor) => seen.phase == Reading implies (seen.got > 0 implies seen.last == cursor.at))

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/SubscriberManagement.scala:117-170
  val aDemandIsServedAtOnce: bool = ofBoth(state, (seen, cursor) =>
    seen.phase == Reading implies (cursor.demand == 0 or cursor.at == state.written))

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/SubscriberManagement.scala:172-187
  val theStageWantsWhatIsMissing: bool = and {
    state.wanted >= 0,
    state.publisher == Accepting implies
      state.wanted >= least(highestDemand(state), MAX_BUFFER - (state.written - oldest(state))),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/SubscriberManagement.scala:172-187
  val theBufferHasRoomForWhatIsWanted: bool =
    state.publisher == Accepting implies state.wanted + state.written - oldest(state) <= MAX_BUFFER

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/SubscriberManagement.scala:220-245
  val aCompletedSubscriberHasEverything: bool = and {
    ofBoth(state, (seen, _) => (seen.phase == GotCompletion and seen.got > 0) implies seen.last == state.given),
    state.publisher == Draining implies state.written == state.given and hasReader(state),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/SubscriberManagement.scala:304-320
  val theLastToLeaveCancelsTheSender: bool = and {
    state.sender == Cancelled implies (state.publisher.in(Set(ClosedByLeaving, ClosedByTimeout)) and not(hasReader(state))),
    state.publisher.in(Set(ClosedByLeaving, ClosedByTimeout)) implies state.sender != Sending,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/SubscriberManagement.scala:220-245
  val whoStaysToTheEndHasSomethingToRead: bool = state.publisher == Draining implies
    ofBoth(state, (seen, cursor) => seen.phase == Reading implies cursor.at < state.written)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/FanoutPublisherBridgeStage.scala:152-157
  val aFailureReachesEverySubscriber: bool = and {
    state.publisher == ClosedByFailure implies not(hasReader(state)),
    (state.sender == Broke) == (state.publisher == ClosedByFailure),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/FanoutPublisherBridgeStage.scala:91-108
  val onlyAnUnusedPublisherTimesOut: bool =
    state.publisher == ClosedByTimeout implies (not(state.everSubscribed) and not(state.warns))

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/FanoutPublisherBridgeStage.scala:45-246
  val invariant: bool = and {
    theFastestIsNotTooFarAhead,
    aSubscriberMissesNothing,
    aDemandIsServedAtOnce,
    theStageWantsWhatIsMissing,
    theBufferHasRoomForWhatIsWanted,
    aCompletedSubscriberHasEverything,
    theLastToLeaveCancelsTheSender,
    whoStaysToTheEndHasSomethingToRead,
    aFailureReachesEverySubscriber,
    onlyAnUnusedPublisherTimesOut,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowFromFutureSpec.scala:79-95
  run everySubscriberGetsTheElementTest = begin(false)
    .then(subscribe(First)).then(subscribe(Second)).then(request(First, 1)).then(senderGives)
    .expect(state.first.got == 1 and state.second.got == 0 and invariant)
    .then(senderFinishes).expect(state.first.phase == GotCompletion and state.second.phase == Reading and invariant)
    .then(request(Second, 3)).expect(state.second.last == 1 and state.second.phase == GotCompletion and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowFromFutureSpec.scala:97-110
  run aSubscriberThatLeftGetsNothingTest = begin(false)
    .then(subscribe(First)).then(subscribe(Second)).then(request(Second, 1)).then(leave(Second))
    .then(senderGives).expect(state.second.got == 0 and state.written == 1 and invariant)
    .then(senderFinishes).expect(state.first.phase == Reading and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowFromFutureSpec.scala:67-77
  run anElementWaitsForTheRequestTest = begin(false)
    .then(subscribe(First)).then(senderGives).then(senderFinishes)
    .expect(state.first.got == 0 and state.publisher == Accepting and invariant)
    .then(request(First, 1)).expect(state.first.got == 1 and state.first.phase == GotCompletion and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/impl/FanoutPublisherBehaviorSpec.scala:156-187
  run theSlowestHoldsTheFastestBackTest = begin(false)
    .then(subscribe(First)).then(subscribe(Second)).then(request(First, 3))
    .then(senderGives).then(senderGives).then(senderGives)
    .expect(state.first.got == 2 and state.second.got == 0 and invariant)
    .then(request(Second, 1)).expect(state.first.got == 3 and state.second.last == 1 and invariant)
    .then(request(First, 1)).then(senderGives).expect(state.first.got == 3 and invariant)
    .then(leave(Second)).expect(state.first.got == 4 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/impl/FanoutPublisherBehaviorSpec.scala:156-187
  run aSubscriberJoinsAtTheOldestElementTest = begin(false)
    .then(subscribe(First)).then(request(First, 3)).then(senderGives).then(senderGives)
    .then(subscribe(Second)).then(senderGives).then(request(Second, 1))
    .expect(state.first.got == 3 and state.second.last == 3 and state.second.got == 1 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/impl/FanoutPublisherBehaviorSpec.scala:82-90
  run aDrainedPublisherShutsDownNormallyTest = begin(false)
    .then(subscribe(First)).then(senderGives).then(request(First, 1)).then(senderFinishes)
    .expect(state.first.phase == GotCompletion and state.publisher == ClosedByCompletion and invariant)
    .then(subscribe(Second)).expect(state.second.phase == GotCompletion and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/SubscriberManagement.scala:259-279
  run aSubscriberJoinsTheRestTest = begin(false)
    .then(subscribe(First)).then(subscribe(Second)).then(request(First, 1)).then(senderGives).then(senderFinishes)
    .expect(state.publisher == Draining and invariant)
    .then(subscribe(First)).then(request(First, 1))
    .expect(state.first.last == 1 and state.first.phase == GotCompletion and state.second.phase == Reading and invariant)
    .then(leave(Second)).expect(state.publisher == ClosedByLeaving and state.sender == Finished and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/impl/FanoutPublisherBehaviorSpec.scala:218-230
  run theLastToLeaveCancelsTest = begin(false)
    .then(subscribe(First)).then(request(First, 1)).then(senderGives).then(leave(First))
    .expect(state.sender == Cancelled and invariant)
    .then(subscribe(Second)).expect(state.second.phase == GotShutdown and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/impl/FanoutPublisherBehaviorSpec.scala:45-73
  run aFailureReachesEveryoneTest = begin(false)
    .then(subscribe(First)).then(senderGives).then(senderFails)
    .expect(state.first.phase == GotFailure and state.first.got == 0 and invariant)
    .then(subscribe(Second)).expect(state.second.phase == GotFailure and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/SubscriberManagement.scala:120-123
  run aRequestOfNothingEndsOnlyItsSubscriberTest = begin(false)
    .then(subscribe(First)).then(subscribe(Second)).then(request(Second, 1)).then(requestNothing(First))
    .expect(state.first.phase == GotRefusal and state.sender == Sending and invariant)
    .then(senderGives).expect(state.second.got == 1 and invariant)
    .then(requestNothing(Second)).expect(state.sender == Cancelled and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/impl/FanoutPublisherBehaviorSpec.scala:232-245
  run anUnusedPublisherTimesOutTest = begin(false)
    .then(waitLong).expect(state.sender == Cancelled and invariant)
    .then(subscribe(First)).expect(state.first.phase == GotTimeout and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/impl/FanoutPublisherBehaviorSpec.scala:247-265
  run aWarningKeepsThePublisherTest = begin(true)
    .then(waitLong).then(subscribe(First)).then(request(First, 1)).then(senderGives)
    .expect(state.first.got == 1 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/FanoutPublisherBridgeStage.scala:128-132
  run aUsedPublisherDoesNotTimeOutTest = begin(false)
    .then(subscribe(First)).then(waitLong).then(request(First, 1)).then(senderGives)
    .expect(state.first.got == 1 and state.sender == Sending and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/impl/FanoutPublisherBehaviorSpec.scala:75-80
  run anEmptyPublisherCompletesTest = begin(false)
    .then(senderFinishes).then(subscribe(First)).then(subscribe(Second))
    .expect(state.first.phase == GotCompletion and state.second.phase == GotCompletion and invariant)
}
