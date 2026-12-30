// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// spec-version: 0.2.0
//
// `Source.asSubscriber`: a source that is materialized as a subscriber. A publisher and the consumer of
// the stream meet there, in either order.
//
// The consumer is a stage of an island, whose input buffer has one slot here, or a subscriber that
// `Sink.fromSubscriber` puts next to the source, so that no actor stands between it and the publisher.
//
// The contract does not say what happens to a publisher that subscribes the source of an island that a
// shutdown has stopped, and not what an element does that breaks a demand once both sides have met.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: stream/src/main/scala/org/apache/pekko/stream/scaladsl/Source.scala:712-713, stream/src/main/scala/org/apache/pekko/stream/impl/Modules.scala:59-65, stream/src/main/scala/org/apache/pekko/stream/impl/StreamLayout.scala:131-453, stream/src/main/scala/org/apache/pekko/stream/impl/fusing/ActorGraphInterpreter.scala:182, stream/src/main/scala/org/apache/pekko/stream/impl/fusing/ActorGraphInterpreter.scala:231-318
// spec: stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/PublisherSinkSpec.scala:51-55, stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/SubscriberSourceSpec.scala:27-35, stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/HeadSinkSpec.scala:52-64, stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowPublisherSinkSpec.scala:26-32
// Differences: none.
module source_as_subscriber_contract {
  // fraktor-added: bound of the elements in one run of the model.
  pure val MAX_ELEMENTS = 2

  // fraktor-added: bound of the further publishers in one run of the model.
  pure val MAX_OTHERS = 1

  // The stage reads through the input boundary of its island. The other consumer is the subscriber itself.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/Modules.scala:59-65
  type Consumer = NotMaterialized | Stage | Direct

  // The two last ones are what the source itself objects to.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/StreamLayout.scala:385-419
  type Reason = Cause | AbruptTermination | NoDemand | NonPositiveDemand

  // How the stream ends for its consumer. `Left` is a consumer that cancels.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/StreamLayout.scala:256-323
  type Outcome = Open | Left | Completed | Failed(Reason)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/StreamLayout.scala:78-105
  type Publisher = NoPublisher | Subscribed | Finished(Outcome)

  // What happens while the subscriber still handles `onSubscribe`.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/StreamLayout.scala:207-254
  type Handshake = Calm | Asks | AsksForNothing | Leaves | PublisherCompletes | PublisherFails

  // `connected` tells whether the consumer has subscribed, `asks` how many elements it asked for, and
  // `requested`, `sent` and `cancelled` what the publisher sees. `others` further publishers came, and
  // `refusals` of them were cancelled.
  // fraktor-added: one record for what the two sides see.
  type State = {
    consumer: Consumer,
    connected: bool,
    publisher: Publisher,
    requested: int,
    requestedInHandshake: bool,
    sent: int,
    cancelled: bool,
    complained: bool,
    others: int,
    refusals: int,
    asks: int,
    got: int,
    outcome: Outcome,
  }

  // fraktor-added: the step that a replay plays.
  type Action =
    | Init
    | Materialize({ consumer: Consumer })
    | IslandStarts
    | PublisherSubscribes({ handshake: Handshake })
    | OtherPublisherSubscribes
    | PublisherSends
    | PublisherSendsTooEarly
    | PublisherEnds({ outcome: Outcome })
    | ConsumerAsks
    | ConsumerAsksForNothing
    | ConsumerLeaves
    | ShutDown
    | Idle

  // fraktor-added: the one state variable.
  var state: State

  // fraktor-added: names the step for the replay.
  var lastAction: Action

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/Modules.scala:62-65
  pure val initial: State = {
    consumer: NotMaterialized,
    connected: false,
    publisher: NoPublisher,
    requested: 0,
    requestedInHandshake: false,
    sent: 0,
    cancelled: false,
    complained: false,
    others: 0,
    refusals: 0,
    asks: 0,
    got: 0,
    outcome: Open,
  }

  // Whoever comes last finds the other one. An end that came before the island is still there.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/StreamLayout.scala:138-159
  pure def islandStarted(s: State): State = match s.publisher {
    | NoPublisher => { ...s, connected: true }
    | Subscribed => { ...s, connected: true, requested: 1 }
    | Finished(end) => { ...s, connected: true, outcome: end }
  }

  // The demand of a subscriber waits until its `onSubscribe` has returned, and so does an end.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/StreamLayout.scala:207-254
  pure def shookHands(s: State, handshake: Handshake): State = match handshake {
    | Calm => s
    | Asks => { ...s, asks: 1, requested: 1, requestedInHandshake: false }
    | AsksForNothing => { ...s, cancelled: true, outcome: Failed(NonPositiveDemand) }
    | Leaves => { ...s, cancelled: true, outcome: Left }
    | PublisherCompletes => { ...s, publisher: Finished(Completed), outcome: Completed }
    | PublisherFails => { ...s, publisher: Finished(Failed(Cause)), outcome: Failed(Cause) }
  }

  // The source keeps the subscription for an island that has not started. A stage prefetches its buffer.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/StreamLayout.scala:168-205
  pure def publisherSubscribed(s: State, handshake: Handshake): State =
    if (s.outcome == Left) { ...s, publisher: Subscribed, cancelled: true }
    else if (s.consumer == Direct) shookHands({ ...s, publisher: Subscribed }, handshake)
    else if (s.connected) { ...s, publisher: Subscribed, requested: s.requested + 1 }
    else { ...s, publisher: Subscribed }

  // A source has one publisher. It cancels the subscription of each further one.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/StreamLayout.scala:193-196
  pure def otherRefused(s: State): State = { ...s, others: s.others + 1, refusals: s.refusals + 1 }

  // An element goes to a stage that waits for it, and else to the slot of the input buffer. A stage that
  // takes an element frees the slot, which asks the publisher for the next one.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/StreamLayout.scala:347-383
  pure def elementSent(s: State): State =
    if (s.cancelled) s
    else if (s.consumer == Direct) { ...s, sent: s.sent + 1, got: s.got + 1 }
    else if (s.asks > s.got) { ...s, sent: s.sent + 1, got: s.got + 1, requested: s.requested + 1 }
    else { ...s, sent: s.sent + 1 }

  // An element before both sides have met breaks the rules. The publisher hears it, and the stream fails.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/StreamLayout.scala:362-379
  pure def elementRefused(s: State): State = {
    val reason = Failed(NoDemand)
    { ...s, complained: true, publisher: Finished(reason), outcome: if (s.connected) reason else s.outcome }
  }

  // Only a completion waits for the element that is still in the input buffer.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/StreamLayout.scala:256-323
  pure def publisherEnded(s: State, end: Outcome): State = {
    val ended = { ...s, publisher: Finished(end) }
    if (not(s.connected) or s.outcome != Open) ended
    else if (end == Completed and s.sent > s.got) ended
    else { ...ended, outcome: end }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/ActorGraphInterpreter.scala:304-318
  pure def consumerAsked(s: State): State = {
    val asked = { ...s, asks: s.asks + 1 }
    if (s.consumer == Direct) { ...asked, requested: s.requested + 1 }
    else if (s.sent == s.got) asked
    else match s.publisher {
      | Finished(end) => { ...asked, got: s.got + 1, outcome: end }
      | _ => { ...asked, got: s.got + 1, requested: s.requested + 1 }
    }
  }

  // The end of the stream on the side of the consumer cancels the publisher, if there is one.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/StreamLayout.scala:446-451
  pure def consumerEnded(s: State, end: Outcome): State =
    { ...s, outcome: end, cancelled: s.publisher == Subscribed }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/Modules.scala:62-65
  action init: bool = all { state' = initial, lastAction' = Init }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/Modules.scala:62-65
  action materialize(consumer: Consumer): bool = all {
    state.consumer == NotMaterialized,
    state' = { ...state, consumer: consumer, connected: consumer == Direct },
    lastAction' = Materialize({ consumer: consumer }),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/ActorGraphInterpreter.scala:182
  action islandStarts: bool = all {
    state.consumer == Stage,
    not(state.connected),
    state' = islandStarted(state),
    lastAction' = IslandStarts,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/StreamLayout.scala:168-205
  action publisherSubscribes(handshake: Handshake): bool = all {
    state.consumer != NotMaterialized,
    state.consumer == Stage implies handshake == Calm,
    state.publisher == NoPublisher,
    state.outcome == Open or state.outcome == Left,
    state' = publisherSubscribed(state, handshake),
    lastAction' = PublisherSubscribes({ handshake: handshake }),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/StreamLayout.scala:193-196
  action otherPublisherSubscribes: bool = all {
    state.publisher != NoPublisher,
    state.others < MAX_OTHERS,
    state' = otherRefused(state),
    lastAction' = OtherPublisherSubscribes,
  }

  // The publisher keeps to the demand. It may not have heard of a cancellation yet.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/StreamLayout.scala:347-383
  action publisherSends: bool = all {
    state.publisher == Subscribed,
    state.connected,
    state.sent < MAX_ELEMENTS,
    state.cancelled or state.sent < state.requested,
    state' = elementSent(state),
    lastAction' = PublisherSends,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/StreamLayout.scala:362-379
  action publisherSendsTooEarly: bool = all {
    state.consumer != NotMaterialized,
    state.outcome == Open,
    state.publisher == NoPublisher or (state.publisher == Subscribed and not(state.connected)),
    state' = elementRefused(state),
    lastAction' = PublisherSendsTooEarly,
  }

  // Also a publisher that never subscribed the source may end it.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/StreamLayout.scala:256-323
  action publisherEnds(end: Outcome): bool = all {
    state.consumer != NotMaterialized,
    state.publisher == NoPublisher or state.publisher == Subscribed,
    state.outcome != Failed(AbruptTermination),
    state' = publisherEnded(state, end),
    lastAction' = PublisherEnds({ outcome: end }),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/ActorGraphInterpreter.scala:304-318
  action consumerAsks: bool = all {
    state.connected,
    state.outcome == Open,
    state.asks < MAX_ELEMENTS,
    if (state.consumer == Direct) state.publisher == Subscribed else state.asks == state.got,
    state' = consumerAsked(state),
    lastAction' = ConsumerAsks,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/StreamLayout.scala:412-422
  action consumerAsksForNothing: bool = all {
    state.consumer == Direct,
    state.outcome == Open,
    state.publisher == Subscribed,
    state' = consumerEnded(state, Failed(NonPositiveDemand)),
    lastAction' = ConsumerAsksForNothing,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/StreamLayout.scala:446-451
  action consumerLeaves: bool = all {
    state.connected,
    state.outcome == Open,
    state.consumer == Direct implies state.publisher == Subscribed,
    state' = consumerEnded(state, Left),
    lastAction' = ConsumerLeaves,
  }

  // The materializer stops the actor of the island, and the actor runs its last turn.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/ActorGraphInterpreter.scala:272-277
  action shutDown: bool = all {
    state.consumer == Stage,
    state.connected,
    state.outcome == Open,
    state' = consumerEnded(state, Failed(AbruptTermination)),
    lastAction' = ShutDown,
  }

  // fraktor-added: nothing happens behind the end of the stream, so a run of the model never blocks.
  action idle: bool = all {
    state.outcome != Open,
    state' = state,
    lastAction' = Idle,
  }

  // fraktor-added: next-state relation of the model.
  action step: bool = {
    nondet consumer = Set(Stage, Direct).oneOf()
    nondet handshake = Set(Calm, Asks, AsksForNothing, Leaves, PublisherCompletes, PublisherFails).oneOf()
    nondet end = Set(Completed, Failed(Cause)).oneOf()
    any {
      materialize(consumer),
      islandStarts,
      publisherSubscribes(handshake),
      otherPublisherSubscribes,
      publisherSends,
      publisherSendsTooEarly,
      publisherEnds(end),
      consumerAsks,
      consumerAsksForNothing,
      consumerLeaves,
      shutDown,
      idle,
    }
  }

  // The order in which the two sides come makes no difference to the demand.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/ActorGraphInterpreter.scala:285-300
  val demandReachesThePublisher: bool =
    (state.connected and state.publisher == Subscribed and state.outcome == Open) implies
      state.requested == (if (state.consumer == Stage) state.got + 1 else state.asks)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/StreamLayout.scala:401-410
  val demandWaitsForTheHandshake: bool = not(state.requestedInHandshake)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/StreamLayout.scala:347-383
  val everyElementArrives: bool = and {
    state.got <= state.sent,
    state.sent <= state.requested,
    state.outcome == Completed implies state.got == state.sent,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/StreamLayout.scala:256-323
  val everyEndArrives: bool = match state.publisher {
    | Finished(end) => or {
        not(state.connected),
        state.outcome != Open,
        end == Completed and state.sent > state.got,
      }
    | _ => state.outcome != Completed and state.outcome != Failed(Cause)
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/StreamLayout.scala:446-451
  val cancellationReachesThePublisher: bool =
    (state.publisher == Subscribed and state.outcome != Open) implies state.cancelled

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/StreamLayout.scala:193-196
  val onlyOnePublisherStays: bool = state.others == state.refusals

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/StreamLayout.scala:362-379
  val publisherHearsOfAnEarlyElement: bool = state.complained iff state.publisher == Finished(Failed(NoDemand))

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/StreamLayout.scala:107-129
  val invariant: bool = and {
    demandReachesThePublisher,
    demandWaitsForTheHandshake,
    everyElementArrives,
    everyEndArrives,
    cancellationReachesThePublisher,
    onlyOnePublisherStays,
    publisherHearsOfAnEarlyElement,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/HeadSinkSpec.scala:52-64
  run headOfAPublisherTest = init
    .then(materialize(Stage)).then(islandStarts).then(consumerAsks).then(publisherSubscribes(Calm))
    .expect(state.requested == 1 and invariant)
    .then(publisherSends)
    .expect(state.got == 1 and state.outcome == Open and invariant)
    .then(consumerLeaves)
    .expect(state.cancelled and state.outcome == Left and invariant)
    .then(publisherSends).then(publisherEnds(Completed))
    .expect(state.got == 1 and state.outcome == Left and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/SubscriberSourceSpec.scala:27-35
  run publisherComesBeforeTheIslandTest = init
    .then(materialize(Stage)).then(publisherSubscribes(Calm))
    .expect(state.requested == 0 and invariant)
    .then(islandStarts)
    .expect(state.requested == 1 and invariant)
    .then(publisherSends).then(consumerAsks)
    .expect(state.got == 1 and state.requested == 2 and invariant)
    .then(consumerAsks).then(publisherSends).then(publisherEnds(Completed))
    .expect(state.got == 2 and state.outcome == Completed and not(state.cancelled) and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/PublisherSinkSpec.scala:51-55
  run directSubscriberTest = init
    .then(materialize(Direct)).then(publisherSubscribes(Calm))
    .expect(state.requested == 0 and invariant)
    .then(consumerAsks).then(publisherSends).then(consumerAsks).then(publisherSends)
    .then(publisherEnds(Completed))
    .expect(state.got == 2 and state.outcome == Completed and invariant)
    .then(otherPublisherSubscribes).then(idle)
    .expect(state.refusals == 1 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/ActorGraphInterpreter.scala:304-318
  run completionWaitsForTheBufferTest = init
    .then(materialize(Stage)).then(islandStarts).then(publisherSubscribes(Calm)).then(publisherSends)
    .then(publisherEnds(Completed))
    .expect(state.outcome == Open and invariant)
    .then(consumerAsks)
    .expect(state.got == 1 and state.outcome == Completed and state.requested == 1 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/StreamLayout.scala:262-276
  run failureReachesTheStageTest = init
    .then(materialize(Stage)).then(islandStarts).then(publisherSubscribes(Calm)).then(publisherSends)
    .then(publisherEnds(Failed(Cause)))
    .expect(state.got == 0 and state.outcome == Failed(Cause) and not(state.cancelled) and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/StreamLayout.scala:150-153
  run completesBeforeTheIslandTest = init
    .then(materialize(Stage)).then(publisherSubscribes(Calm)).then(publisherEnds(Completed))
    .expect(state.outcome == Open and invariant)
    .then(islandStarts)
    .expect(state.outcome == Completed and state.requested == 0 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/StreamLayout.scala:268-271
  run failsBeforeTheIslandTest = init
    .then(materialize(Stage)).then(publisherSubscribes(Calm)).then(publisherEnds(Failed(Cause)))
    .then(otherPublisherSubscribes)
    .expect(state.refusals == 1 and state.outcome == Open and invariant)
    .then(islandStarts)
    .expect(state.outcome == Failed(Cause) and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/StreamLayout.scala:311-314
  run endsWithoutSubscribingTest = init
    .then(materialize(Stage)).then(islandStarts).then(publisherEnds(Completed))
    .expect(state.outcome == Completed and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/StreamLayout.scala:277-282
  run failsADirectSubscriberWithoutSubscribingTest = init
    .then(materialize(Direct)).then(publisherEnds(Failed(Cause)))
    .expect(state.outcome == Failed(Cause) and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/StreamLayout.scala:374-379
  run elementBeforeTheIslandTest = init
    .then(materialize(Stage)).then(publisherSubscribes(Calm)).then(publisherSendsTooEarly)
    .expect(state.complained and state.outcome == Open and not(state.cancelled) and invariant)
    .then(islandStarts)
    .expect(state.outcome == Failed(NoDemand) and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/StreamLayout.scala:362-370
  run elementBeforeThePublisherTest = init
    .then(materialize(Stage)).then(islandStarts).then(publisherSendsTooEarly)
    .expect(state.complained and state.outcome == Failed(NoDemand) and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/ActorGraphInterpreter.scala:285-289
  run stageLeavesBeforeThePublisherTest = init
    .then(materialize(Stage)).then(islandStarts).then(consumerLeaves)
    .expect(not(state.cancelled) and invariant)
    .then(publisherSubscribes(Calm))
    .expect(state.cancelled and state.requested == 0 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/StreamLayout.scala:446-451
  run stageLeavesAnEarlyPublisherTest = init
    .then(materialize(Stage)).then(publisherSubscribes(Calm)).then(islandStarts)
    .expect(state.requested == 1 and invariant)
    .then(consumerLeaves)
    .expect(state.cancelled and state.got == 0 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/StreamLayout.scala:193-196
  run otherPublisherIsRefusedTest = init
    .then(materialize(Stage)).then(publisherSubscribes(Calm)).then(otherPublisherSubscribes)
    .expect(state.refusals == 1 and not(state.cancelled) and invariant)
    .then(islandStarts).then(consumerAsks).then(publisherSends)
    .expect(state.got == 1 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/ActorGraphInterpreter.scala:272-277
  run shutdownFailsTheStageTest = init
    .then(materialize(Stage)).then(islandStarts).then(publisherSubscribes(Calm)).then(shutDown)
    .expect(state.outcome == Failed(AbruptTermination) and state.cancelled and invariant)
    .then(publisherSends).then(idle)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/ActorGraphInterpreter.scala:272-277
  run shutdownWithoutAPublisherTest = init
    .then(materialize(Stage)).then(islandStarts).then(shutDown)
    .expect(state.outcome == Failed(AbruptTermination) and not(state.cancelled) and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/StreamLayout.scala:401-410
  run demandInTheHandshakeTest = init
    .then(materialize(Direct)).then(publisherSubscribes(Asks))
    .expect(state.requested == 1 and not(state.requestedInHandshake) and invariant)
    .then(publisherSends).then(publisherEnds(Failed(Cause)))
    .expect(state.got == 1 and state.outcome == Failed(Cause) and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/StreamLayout.scala:412-422
  run emptyDemandInTheHandshakeTest = init
    .then(materialize(Direct)).then(publisherSubscribes(AsksForNothing))
    .expect(state.outcome == Failed(NonPositiveDemand) and state.cancelled and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/StreamLayout.scala:412-422
  run emptyDemandTest = init
    .then(materialize(Direct)).then(publisherSubscribes(Calm)).then(consumerAsksForNothing)
    .expect(state.outcome == Failed(NonPositiveDemand) and state.cancelled and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/StreamLayout.scala:239-240
  run leavesInTheHandshakeTest = init
    .then(materialize(Direct)).then(publisherSubscribes(Leaves))
    .expect(state.outcome == Left and state.cancelled and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/StreamLayout.scala:232-237
  run completesInTheHandshakeTest = init
    .then(materialize(Direct)).then(publisherSubscribes(PublisherCompletes))
    .expect(state.outcome == Completed and not(state.cancelled) and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/StreamLayout.scala:225-230
  run failsInTheHandshakeTest = init
    .then(materialize(Direct)).then(publisherSubscribes(PublisherFails))
    .expect(state.outcome == Failed(Cause) and not(state.cancelled) and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/StreamLayout.scala:446-451
  run directSubscriberLeavesTest = init
    .then(materialize(Direct)).then(publisherSubscribes(Asks)).then(consumerLeaves)
    .expect(state.outcome == Left and state.cancelled and invariant)
}
