// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// spec-version: 0.2.0
//
// What a `Sink.asPublisher(fanout = true)` does when one of its subscribers throws from `onNext`, and when a
// subscriber asks from inside `onSubscribe`.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: stream/src/main/scala/org/apache/pekko/stream/scaladsl/Sink.scala:307-309, stream/src/main/scala/org/apache/pekko/stream/impl/FanoutPublisherBridgeStage.scala:72-158, stream/src/main/scala/org/apache/pekko/stream/impl/SubscriberManagement.scala:114-280, stream/src/main/scala/org/apache/pekko/stream/impl/ReactiveStreamsCompliance.scala:108-114
// spec: stream-tests/src/test/scala/org/apache/pekko/stream/impl/FanoutPublisherBehaviorSpec.scala:128-154, stream-tests/src/test/scala/org/apache/pekko/stream/impl/FanoutPublisherBehaviorSpec.scala:218-230, stream-tests/src/test/scala/org/apache/pekko/stream/impl/FanoutPublisherBehaviorSpec.scala:269-282
// Differences: none.
//
// Every step runs until the graph rests. A subscriber asks for one element at a time, and the sender gives only
// what somebody has asked for, so no element waits in front of the stage. The subscribers that keep the rules,
// the completion, the failure, and the timeout are in `fanout_publisher_sink_contract.qnt`.
//
// `kept` is inductive: a step from any state that satisfies it ends in one that does. So `step` asserts it for the
// state that it starts from, and the solver need not derive it from the history. That hides nothing, because
// `invariant` is checked at init and after every step.
module fanout_rejection_contract {
  // fraktor-added: the subscribers of the model. They subscribe in this order.
  pure val SUBSCRIBERS = Set(0, 1, 2)

  // fraktor-added: bound of the elements in one run of the model. The buffer has room for them.
  pure val MAX_GIVEN = 2

  // What a subscriber does in its callbacks: nothing of its own, ask from inside `onSubscribe`, or throw from `onNext`.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/ReactiveStreamsCompliance.scala:108-121
  type Manner = Patient | AsksAtOnce | Throws

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/SubscriberManagement.scala:262-279
  type Sender = Sending | Cancelled

  // The last signal about the subscription: none, `onSubscribe`, its own `cancel`, or the error of a stage that
  // stopped or of a publisher that has shut down.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/FanoutPublisherBridgeStage.scala:153-158
  type Phase = Absent | Subscribed | Left | GotStop | GotShutdown

  // With what the publisher answers a new subscriber.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/FanoutPublisherBridgeStage.scala:223-246
  type Publisher = Accepting | ClosedByStop | ClosedByLeaving

  // fraktor-added: what a replay compares for one subscriber. `early` counts the elements inside `onSubscribe`.
  type Seen = { phase: Phase, got: int, threw: bool, early: int }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/SubscriberManagement.scala:49-61
  type Cursor = { manner: Manner, registered: bool, at: int, demand: int }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/SubscriberManagement.scala:96-109
  type State = {
    // fraktor-added: what a replay compares.
    sender: Sender, seen: int -> Seen,
    // The elements that the stage has written, the subscribers so far, and what the stage knows about each.
    written: int, joined: int, cursors: int -> Cursor, publisher: Publisher,
  }

  // fraktor-added: the step that a replay plays.
  type Action =
    | Begin
    | Subscribe({ who: int, manner: Manner })
    | Request({ who: int })
    | Leave({ who: int })
    | SenderGives
    | Idle

  // fraktor-added: the one state variable.
  var state: State

  // fraktor-added: names the step for the replay.
  var lastAction: Action

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/FanoutPublisherBridgeStage.scala:92-95
  pure val initial: State = {
    sender: Sending,
    seen: SUBSCRIBERS.mapBy(_ => { phase: Absent, got: 0, threw: false, early: 0 }),
    written: 0,
    joined: 0,
    cursors: SUBSCRIBERS.mapBy(_ => { manner: Patient, registered: false, at: 0, demand: 0 }),
    publisher: Accepting,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/SubscriberManagement.scala:100-101
  pure def registered(s: State, who: int): bool = s.cursors.get(who).registered

  // fraktor-added: somebody is still registered.
  pure def anybody(s: State): bool = SUBSCRIBERS.exists(who => registered(s, who))

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/ResizableMultiReaderRingBuffer.scala:89-92
  pure def oldest(s: State): int =
    SUBSCRIBERS.fold(s.written, (at, who) =>
      if (registered(s, who) and s.cursors.get(who).at < at) s.cursors.get(who).at else at)

  // An exception that leaves a callback of the stage fails the stage, and `postStop` tells everybody who is registered.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/FanoutPublisherBridgeStage.scala:153-158
  pure def stopped(s: State): State = {
    ...s,
    sender: Cancelled,
    seen: SUBSCRIBERS.mapBy(who => if (registered(s, who)) { ...s.seen.get(who), phase: GotStop } else s.seen.get(who)),
    cursors: SUBSCRIBERS.mapBy(who => { ...s.cursors.get(who), registered: false, demand: 0 }),
    publisher: ClosedByStop,
  }

  // The last one that goes cancels the sender, and the publisher shuts down normally.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/SubscriberManagement.scala:262-280
  pure def unregistered(s: State, who: int): State = {
    val rest = { ...s, cursors: s.cursors.set(who, { ...s.cursors.get(who), registered: false, demand: 0 }) }
    if (anybody(rest)) rest else { ...rest, sender: Cancelled, publisher: ClosedByLeaving }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/SubscriberManagement.scala:133-137
  pure def received(s: State, who: int): State = {
    ...s,
    seen: s.seen.set(who, { ...s.seen.get(who), got: s.seen.get(who).got + 1 }),
    cursors: s.cursors.set(who, { ...s.cursors.get(who), at: s.cursors.get(who).at + 1, demand: 0 }),
  }

  // fraktor-added: the subscriber notes that it has thrown.
  pure def threw(s: State, who: int): State =
    { ...s, seen: s.seen.set(who, { ...s.seen.get(who), threw: true }) }

  // The subscriber that throws hears nothing more, and then the end of the stream that is not reached throws as well.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/SubscriberManagement.scala:133-151
  pure def refusedFromBuffer(s: State, who: int): State = {
    val noted = threw(s, who)
    val rest = unregistered(noted, who)
    if (anybody(rest)) stopped(rest) else rest
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/SubscriberManagement.scala:114-159
  pure def requested(s: State, who: int): State =
    if (s.cursors.get(who).at == s.written)
      { ...s, cursors: s.cursors.set(who, { ...s.cursors.get(who), demand: 1 }) }
    else if (s.cursors.get(who).manner == Throws) refusedFromBuffer(s, who)
    else received(s, who)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/SubscriberManagement.scala:243-252
  pure def added(s: State, who: int, manner: Manner): State = {
    ...s,
    seen: s.seen.set(who, { phase: Subscribed, got: 0, threw: false, early: 0 }),
    joined: who + 1,
    cursors: s.cursors.set(who, { manner: manner, registered: true, at: oldest(s), demand: 0 }),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/FanoutPublisherBridgeStage.scala:233-242
  pure def turnedAway(s: State, who: int): State = {
    val phase = if (s.publisher == ClosedByStop) GotStop else GotShutdown
    { ...s, seen: s.seen.set(who, { phase: phase, got: 0, threw: false, early: 0 }), joined: who + 1 }
  }

  // The request from inside `onSubscribe` is an asynchronous callback, so the stage looks at it behind `onSubscribe`.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/FanoutPublisherBridgeStage.scala:72-88
  pure def subscribed(s: State, who: int, manner: Manner): State =
    if (s.publisher != Accepting) turnedAway(s, who)
    else {
      val there = added(s, who, manner)
      if (manner == AsksAtOnce) requested(there, who) else there
    }

  // fraktor-added: the newest subscriber that throws when the next element comes, or -1.
  pure def newestThrower(s: State): int =
    SUBSCRIBERS.fold(-1, (found, who) =>
      if (who > found and s.cursors.get(who).demand > 0 and s.cursors.get(who).manner == Throws) who else found)

  // fraktor-added: the subscriber has asked for the next element, and nobody throws before its turn.
  pure def isServed(s: State, thrower: int, who: int): bool = who > thrower and s.cursors.get(who).demand > 0

  // The newest subscriber is the head of the list, so it gets the element first. An exception ends the round.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/SubscriberManagement.scala:178-199
  pure def pushed(s: State): State = {
    val thrower = newestThrower(s)
    val served = {
      ...s,
      written: s.written + 1,
      seen: SUBSCRIBERS.mapBy(who =>
        if (isServed(s, thrower, who)) { ...s.seen.get(who), got: s.seen.get(who).got + 1 } else s.seen.get(who)),
      cursors: SUBSCRIBERS.mapBy(who =>
        if (isServed(s, thrower, who)) { ...s.cursors.get(who), at: s.cursors.get(who).at + 1, demand: 0 }
        else s.cursors.get(who)),
    }
    if (thrower < 0) served
    else {
      val noted = threw(served, thrower)
      stopped(noted)
    }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/FanoutPublisherBridgeStage.scala:92-95
  action init: bool = all { state' = initial, lastAction' = Begin }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/FanoutPublisherBridgeStage.scala:199-210
  action subscribe(who: int, manner: Manner): bool = all {
    who == state.joined,
    state' = subscribed(state, who, manner),
    lastAction' = Subscribe({ who: who, manner: manner }),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/FanoutPublisherBridgeStage.scala:179-180
  action request(who: int): bool = all {
    registered(state, who),
    state.cursors.get(who).demand == 0,
    state' = requested(state, who),
    lastAction' = Request({ who: who }),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/FanoutPublisherBridgeStage.scala:78-81
  action leave(who: int): bool = {
    val rest = unregistered(state, who)
    all {
      registered(state, who),
      state.cursors.get(who).demand == 0,
      state' = { ...rest, seen: rest.seen.set(who, { ...rest.seen.get(who), phase: Left }) },
      lastAction' = Leave({ who: who }),
    }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/FanoutPublisherBridgeStage.scala:135-141
  action senderGives: bool = all {
    state.written < MAX_GIVEN,
    SUBSCRIBERS.exists(who => state.cursors.get(who).demand > 0),
    state' = pushed(state),
    lastAction' = SenderGives,
  }

  // fraktor-added: nobody does anything, so the model never runs out of steps.
  action idle: bool = all { state' = state, lastAction' = Idle }

  // The assertion repeats what the check of the state before has established.
  // fraktor-added: next-state relation of the model.
  action step: bool = {
    nondet who = oneOf(SUBSCRIBERS)
    nondet manner = oneOf(Set(Patient, AsksAtOnce, Throws))
    all {
      assert(kept),
      any { subscribe(who, manner), request(who), leave(who), senderGives, idle },
    }
  }

  // fraktor-added: negative control, the stage serves the request while `onSubscribe` still runs.
  action mutantServesInsideTheSubscription(who: int): bool = {
    val joins = subscribed(state, who, AsksAtOnce)
    all {
      who == state.joined,
      state' = { ...joins, seen: joins.seen.set(who, { ...joins.seen.get(who), early: joins.seen.get(who).got }) },
      lastAction' = Subscribe({ who: who, manner: AsksAtOnce }),
    }
  }

  // fraktor-added: negative control, the subscriber that throws leaves, and the stage goes on with the others.
  action mutantRefusalSparesTheOthers(who: int): bool = all {
    registered(state, who),
    state' = unregistered(threw(state, who), who),
    lastAction' = Request({ who: who }),
  }

  // fraktor-added: negative control, the publisher stops as if somebody was left to tell.
  action mutantTheLastRefusalStops(who: int): bool = all {
    registered(state, who),
    state' = { ...unregistered(threw(state, who), who), publisher: ClosedByStop },
    lastAction' = Request({ who: who }),
  }

  // fraktor-added: negative control, the subscriber that throws at a pushed element hears nothing more.
  action mutantAPushedRefusalIsSilent(who: int): bool = {
    val rest = pushed(state)
    all {
      who == newestThrower(state),
      state' = { ...rest, seen: rest.seen.set(who, { ...rest.seen.get(who), phase: Subscribed }) },
      lastAction' = SenderGives,
    }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/FanoutPublisherBridgeStage.scala:72-88
  val theSubscriptionComesFirst: bool = SUBSCRIBERS.forall(who => state.seen.get(who).early == 0)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/SubscriberManagement.scala:133-151
  val aRefusalEndsTheStream: bool =
    SUBSCRIBERS.forall(who => state.seen.get(who).threw implies state.sender == Cancelled)

  // Only a subscriber that has thrown waits for a signal that never comes.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/FanoutPublisherBridgeStage.scala:153-158
  val nobodyElseWaitsForever: bool = SUBSCRIBERS.forall(who =>
    (state.seen.get(who).phase == Subscribed and not(registered(state, who))) implies state.seen.get(who).threw)

  // A subscriber that throws at an element of a push is still registered when the stage stops.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/SubscriberManagement.scala:178-199
  val aPushLeavesNobodySilent: bool = lastAction == SenderGives implies
    SUBSCRIBERS.forall(who => state.seen.get(who).phase == Subscribed implies registered(state, who))

  // Nobody has heard of a stop when the last subscriber throws, so the publisher has shut down normally.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/SubscriberManagement.scala:272-277
  val aStopHasAWitness: bool =
    state.publisher == ClosedByStop implies SUBSCRIBERS.exists(who => state.seen.get(who).phase == GotStop)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/SubscriberManagement.scala:272-277
  val aClosedPublisherHasCancelled: bool = and {
    (state.publisher == Accepting) == (state.sender == Sending),
    state.publisher != Accepting implies not(anybody(state)),
  }

  // fraktor-added: the counts of the model stay within its bounds.
  val countsStayInBounds: bool = and {
    0 <= state.written and state.written <= MAX_GIVEN,
    state.joined.in(Set(0, 1, 2, 3)),
  }

  // fraktor-added: nobody is known before it has subscribed, and everybody has heard something after that.
  val theyComeInOrder: bool = SUBSCRIBERS.forall(who =>
    if (who < state.joined) state.seen.get(who).phase != Absent
    else state.seen.get(who).phase == Absent and not(state.seen.get(who).threw) and not(registered(state, who)))

  // Only who has read everything waits for an element, and who is registered has heard of no end.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/SubscriberManagement.scala:114-159
  val cursorsFitTheStage: bool = SUBSCRIBERS.forall(who => and {
    registered(state, who) implies (state.seen.get(who).phase == Subscribed and not(state.seen.get(who).threw)),
    0 <= state.cursors.get(who).at and state.cursors.get(who).at <= state.written,
    state.cursors.get(who).demand.in(Set(0, 1)),
    state.cursors.get(who).demand == 1 implies
      (registered(state, who) and state.cursors.get(who).at == state.written),
  })

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/SubscriberManagement.scala:262-280
  val anOpenPublisherHasASubscriber: bool =
    (state.publisher == Accepting and state.joined > 0) implies anybody(state)

  // fraktor-added: what holds whatever the last step was. The last four rules close it under every action.
  val kept: bool = and {
    theSubscriptionComesFirst,
    aRefusalEndsTheStream,
    nobodyElseWaitsForever,
    aStopHasAWitness,
    aClosedPublisherHasCancelled,
    countsStayInBounds,
    theyComeInOrder,
    cursorsFitTheStage,
    anOpenPublisherHasASubscriber,
  }

  // This is `kept` and the rule about the last step, once for an open publisher and once for a closed one. Apalache
  // asks the solver once for each part of a conjunction, so it does not ask for every rule.
  // fraktor-added: everything that the model promises.
  val invariant: bool = and {
    state.publisher == Accepting implies (kept and aPushLeavesNobodySilent),
    state.publisher != Accepting implies (kept and aPushLeavesNobodySilent),
  }

  // The subscriber throws at an element that has waited for it. The others get the end of the stage.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/SubscriberManagement.scala:133-151
  run aRefusedBufferedElementStopsTheOthersTest = init
    .then(subscribe(0, Throws)).then(subscribe(1, Patient)).then(request(1)).then(senderGives)
    .expect(state.seen.get(1).got == 1 and state.sender == Sending and invariant)
    .then(request(0))
    .expect(and {
      state.seen.get(0) == { phase: Subscribed, got: 0, threw: true, early: 0 },
      state.seen.get(1).phase == GotStop,
      state.sender == Cancelled,
      invariant,
    })
    .then(subscribe(2, Patient)).expect(state.seen.get(2).phase == GotStop and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/SubscriberManagement.scala:262-280
  run theLastSubscriberThatThrowsShutsDownTest = init
    .then(subscribe(0, Throws)).then(subscribe(1, Patient)).then(request(1)).then(senderGives).then(leave(1))
    .expect(state.sender == Sending and invariant)
    .then(request(0)).expect(state.seen.get(0).phase == Subscribed and state.sender == Cancelled and invariant)
    .then(subscribe(2, Patient)).expect(state.seen.get(2).phase == GotShutdown and invariant)

  // The newest subscriber has the element before the next one throws, and the oldest one never gets it.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/SubscriberManagement.scala:178-199
  run aRefusedPushStopsEverybodyTest = init
    .then(subscribe(0, Patient)).then(subscribe(1, Throws)).then(subscribe(2, Patient))
    .then(request(0)).then(request(1)).then(request(2)).then(senderGives)
    .expect(and {
      SUBSCRIBERS.forall(who => state.seen.get(who).phase == GotStop),
      state.seen.get(0).got == 0,
      state.seen.get(1).threw,
      state.seen.get(2).got == 1,
      state.sender == Cancelled,
      invariant,
    })

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/FanoutPublisherBridgeStage.scala:72-88
  run aRequestInsideTheSubscriptionIsServedBehindItTest = init
    .then(subscribe(0, Patient)).then(subscribe(1, AsksAtOnce)).expect(state.cursors.get(1).demand == 1 and invariant)
    .then(senderGives).expect(state.seen.get(1).got == 1 and invariant)
    .then(subscribe(2, AsksAtOnce))
    .expect(state.seen.get(2) == { phase: Subscribed, got: 1, threw: false, early: 0 } and invariant)
    .then(request(0)).expect(state.seen.get(0).got == 1 and state.sender == Sending and invariant)

  // fraktor-added: the element comes before `onSubscribe` has returned.
  run mutantServesInsideTheSubscriptionTest = init
    .then(subscribe(0, Patient)).then(subscribe(1, AsksAtOnce)).then(senderGives)
    .then(mutantServesInsideTheSubscription(2)).expect(not(theSubscriptionComesFirst))

  // fraktor-added: the stage goes on without the subscriber that has thrown.
  run mutantRefusalSparesTheOthersTest = init
    .then(subscribe(0, Throws)).then(subscribe(1, Patient)).then(request(1)).then(senderGives)
    .then(mutantRefusalSparesTheOthers(0)).expect(not(aRefusalEndsTheStream))

  // fraktor-added: a late subscriber hears of a stop that nobody else has heard of.
  run mutantTheLastRefusalStopsTest = init
    .then(subscribe(0, Throws)).then(subscribe(1, Patient)).then(request(1)).then(senderGives).then(leave(1))
    .then(mutantTheLastRefusalStops(0)).expect(not(aStopHasAWitness))
    .then(subscribe(2, Patient))

  // fraktor-added: the subscriber that has thrown is forgotten, although it is still registered.
  run mutantAPushedRefusalIsSilentTest = init
    .then(subscribe(0, Patient)).then(subscribe(1, Throws)).then(request(0)).then(request(1))
    .then(mutantAPushedRefusalIsSilent(1)).expect(not(aPushLeavesNobodySilent))
}
