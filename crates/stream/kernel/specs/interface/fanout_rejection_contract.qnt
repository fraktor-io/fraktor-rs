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
//
// Each subscriber has a field of its own in `State`. A map from the subscribers would cost the solver a relation for
// every state of the history.
module fanout_rejection_contract {
  // fraktor-added: the subscribers of the model. They subscribe in this order.
  pure val SUBSCRIBERS = Set(0, 1, 2)

  // fraktor-added: bound of the elements in one run of the model. The buffer has room for them.
  pure val MAX_GIVEN = 2

  // fraktor-added: a subscriber that has not come yet.
  pure val ABSENT: Subscriber = {
    phase: Absent, got: 0, threw: false, early: 0, manner: Patient, registered: false, at: 0, waits: false,
  }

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

  // A subscriber. `waits` says that it has asked for the next element, which is not there yet.
  // fraktor-added: a replay compares the first four fields. `early` counts the elements inside `onSubscribe`.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/SubscriberManagement.scala:49-61
  type Subscriber = {
    phase: Phase, got: int, threw: bool, early: int, manner: Manner, registered: bool, at: int, waits: bool,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/SubscriberManagement.scala:96-109
  type State = {
    sender: Sender, first: Subscriber, second: Subscriber, third: Subscriber,
    // The elements that the stage has written, and the subscribers so far.
    written: int, joined: int, publisher: Publisher,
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
    sender: Sending, first: ABSENT, second: ABSENT, third: ABSENT, written: 0, joined: 0, publisher: Accepting,
  }

  // fraktor-added: one of the subscribers.
  pure def subscriber(s: State, who: int): Subscriber =
    if (who == 0) s.first else if (who == 1) s.second else s.third

  // fraktor-added: the state in which one of the subscribers is `it`.
  pure def withSubscriber(s: State, who: int, it: Subscriber): State = {
    ...s,
    first: if (who == 0) it else s.first,
    second: if (who == 1) it else s.second,
    third: if (who == 2) it else s.third,
  }

  // fraktor-added: every subscriber keeps the rule.
  pure def everybody(s: State, keeps: Subscriber => bool): bool =
    and { keeps(s.first), keeps(s.second), keeps(s.third) }

  // fraktor-added: somebody is still registered.
  pure def anybody(s: State): bool = or { s.first.registered, s.second.registered, s.third.registered }

  // fraktor-added: the smaller of two numbers.
  pure def least(a: int, b: int): int = if (a < b) a else b

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/ResizableMultiReaderRingBuffer.scala:150-164
  pure def oldest(s: State): int = {
    val first = if (s.first.registered) s.first.at else s.written
    val second = if (s.second.registered) s.second.at else s.written
    val third = if (s.third.registered) s.third.at else s.written
    val older = least(first, second)
    least(older, third)
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/FanoutPublisherBridgeStage.scala:153-158
  pure def told(it: Subscriber): Subscriber =
    if (it.registered) { ...it, phase: GotStop, registered: false, waits: false } else it

  // An exception that leaves a callback of the stage fails the stage, and `postStop` tells everybody who is registered.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/FanoutPublisherBridgeStage.scala:153-158
  pure def stopped(s: State): State = {
    ...s, sender: Cancelled, first: told(s.first), second: told(s.second), third: told(s.third),
    publisher: ClosedByStop,
  }

  // The last one that goes cancels the sender, and the publisher shuts down normally.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/SubscriberManagement.scala:262-280
  pure def unregistered(s: State, who: int): State = {
    val gone = { ...subscriber(s, who), registered: false, waits: false }
    val rest = withSubscriber(s, who, gone)
    val goesOn = anybody(rest)
    {
      ...rest,
      sender: if (goesOn) rest.sender else Cancelled,
      publisher: if (goesOn) rest.publisher else ClosedByLeaving,
    }
  }

  // fraktor-added: the subscriber notes that it has thrown.
  pure def threw(s: State, who: int): State = {
    val noted = { ...subscriber(s, who), threw: true }
    withSubscriber(s, who, noted)
  }

  // The subscriber that throws hears nothing more, and then the end of the stream that is not reached throws as well.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/SubscriberManagement.scala:133-151
  pure def refusedFromBuffer(s: State, who: int): State = {
    val noted = threw(s, who)
    val rest = unregistered(noted, who)
    if (anybody(rest)) stopped(rest) else rest
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/SubscriberManagement.scala:133-137
  pure def received(it: Subscriber): Subscriber = { ...it, got: it.got + 1, at: it.at + 1, waits: false }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/SubscriberManagement.scala:114-159
  pure def requested(s: State, who: int): State = {
    val it = subscriber(s, who)
    val answered = if (it.at == s.written) { ...it, waits: true } else received(it)
    if (it.at != s.written and it.manner == Throws) refusedFromBuffer(s, who) else withSubscriber(s, who, answered)
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/SubscriberManagement.scala:243-252
  pure def added(s: State, who: int, manner: Manner): State = {
    val newest = { ...ABSENT, phase: Subscribed, manner: manner, registered: true, at: oldest(s) }
    { ...withSubscriber(s, who, newest), joined: who + 1 }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/FanoutPublisherBridgeStage.scala:233-242
  pure def turnedAway(s: State, who: int): State = {
    val newest = { ...ABSENT, phase: if (s.publisher == ClosedByStop) GotStop else GotShutdown }
    { ...withSubscriber(s, who, newest), joined: who + 1 }
  }

  // The request from inside `onSubscribe` is an asynchronous callback, so the stage looks at it behind `onSubscribe`.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/FanoutPublisherBridgeStage.scala:72-88
  pure def subscribed(s: State, who: int, manner: Manner): State =
    if (s.publisher != Accepting) turnedAway(s, who)
    else {
      val there = added(s, who, manner)
      if (manner == AsksAtOnce) requested(there, who) else there
    }

  // fraktor-added: the subscriber throws when the next element comes.
  pure def refuses(it: Subscriber): bool = it.waits and it.manner == Throws

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/SubscriberManagement.scala:133-137
  pure def offered(it: Subscriber): Subscriber =
    if (not(it.waits)) it else if (it.manner == Throws) { ...it, threw: true } else received(it)

  // The newest subscriber is the head of the list, so it gets the element first. An exception ends the round.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/SubscriberManagement.scala:178-199
  pure def pushed(s: State): State = {
    val endsAtThird = refuses(s.third)
    val endsAtSecond = endsAtThird or refuses(s.second)
    val served = {
      ...s,
      written: s.written + 1,
      first: if (endsAtSecond) s.first else offered(s.first),
      second: if (endsAtThird) s.second else offered(s.second),
      third: offered(s.third),
    }
    if (endsAtSecond or refuses(s.first)) stopped(served) else served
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
    subscriber(state, who).registered,
    not(subscriber(state, who).waits),
    state' = requested(state, who),
    lastAction' = Request({ who: who }),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/FanoutPublisherBridgeStage.scala:78-81
  action leave(who: int): bool = {
    val left = { ...subscriber(state, who), phase: Left }
    val rest = withSubscriber(state, who, left)
    all {
      subscriber(state, who).registered,
      not(subscriber(state, who).waits),
      state' = unregistered(rest, who),
      lastAction' = Leave({ who: who }),
    }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/FanoutPublisherBridgeStage.scala:135-141
  action senderGives: bool = all {
    state.written < MAX_GIVEN,
    or { state.first.waits, state.second.waits, state.third.waits },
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
    val served = { ...subscriber(joins, who), early: subscriber(joins, who).got }
    all {
      who == state.joined,
      state' = withSubscriber(joins, who, served),
      lastAction' = Subscribe({ who: who, manner: AsksAtOnce }),
    }
  }

  // fraktor-added: negative control, the subscriber that throws leaves, and the stage goes on with the others.
  action mutantRefusalSparesTheOthers(who: int): bool = all {
    subscriber(state, who).registered,
    state' = unregistered(threw(state, who), who),
    lastAction' = Request({ who: who }),
  }

  // fraktor-added: negative control, the publisher stops as if somebody was left to tell.
  action mutantTheLastRefusalStops(who: int): bool = all {
    subscriber(state, who).registered,
    state' = { ...unregistered(threw(state, who), who), publisher: ClosedByStop },
    lastAction' = Request({ who: who }),
  }

  // fraktor-added: negative control, the subscriber that throws at a pushed element hears nothing more.
  action mutantAPushedRefusalIsSilent(who: int): bool = {
    val rest = pushed(state)
    val silent = { ...subscriber(rest, who), phase: Subscribed }
    all {
      refuses(subscriber(state, who)),
      silent.threw,
      state' = withSubscriber(rest, who, silent),
      lastAction' = SenderGives,
    }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/FanoutPublisherBridgeStage.scala:72-88
  val theSubscriptionComesFirst: bool = everybody(state, it => it.early == 0)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/SubscriberManagement.scala:133-151
  val aRefusalEndsTheStream: bool = everybody(state, it => it.threw implies state.sender == Cancelled)

  // Only a subscriber that has thrown waits for a signal that never comes.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/FanoutPublisherBridgeStage.scala:153-158
  val nobodyElseWaitsForever: bool =
    everybody(state, it => (it.phase == Subscribed and not(it.registered)) implies it.threw)

  // A subscriber that throws at an element of a push is still registered when the stage stops.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/SubscriberManagement.scala:178-199
  val aPushLeavesNobodySilent: bool = lastAction == SenderGives implies
    everybody(state, it => it.phase == Subscribed implies it.registered)

  // Nobody has heard of a stop when the last subscriber throws, so the publisher has shut down normally.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/SubscriberManagement.scala:272-277
  val aStopHasAWitness: bool = state.publisher == ClosedByStop implies
    or { state.first.phase == GotStop, state.second.phase == GotStop, state.third.phase == GotStop }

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
  val theyComeInOrder: bool = and {
    if (state.joined > 0) state.first.phase != Absent else state.first == ABSENT,
    if (state.joined > 1) state.second.phase != Absent else state.second == ABSENT,
    if (state.joined > 2) state.third.phase != Absent else state.third == ABSENT,
  }

  // Only who has read everything waits for an element, and who is registered has heard of no end.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/SubscriberManagement.scala:114-159
  val cursorsFitTheStage: bool = everybody(state, it => and {
    it.registered implies (it.phase == Subscribed and not(it.threw)),
    0 <= it.at and it.at <= state.written,
    it.waits implies (it.registered and it.at == state.written),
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
    .expect(state.second.got == 1 and state.sender == Sending and invariant)
    .then(request(0))
    .expect(and {
      state.first == { ...ABSENT, phase: Subscribed, threw: true, manner: Throws },
      state.second.phase == GotStop,
      state.sender == Cancelled,
      invariant,
    })
    .then(subscribe(2, Patient)).expect(state.third.phase == GotStop and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/SubscriberManagement.scala:262-280
  run theLastSubscriberThatThrowsShutsDownTest = init
    .then(subscribe(0, Throws)).then(subscribe(1, Patient)).then(request(1)).then(senderGives).then(leave(1))
    .expect(state.sender == Sending and invariant)
    .then(request(0)).expect(state.first.phase == Subscribed and state.sender == Cancelled and invariant)
    .then(subscribe(2, Patient)).expect(state.third.phase == GotShutdown and invariant)

  // The newest subscriber has the element before the next one throws, and the oldest one never gets it.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/SubscriberManagement.scala:178-199
  run aRefusedPushStopsEverybodyTest = init
    .then(subscribe(0, Patient)).then(subscribe(1, Throws)).then(subscribe(2, Patient))
    .then(request(0)).then(request(1)).then(request(2)).then(senderGives)
    .expect(and {
      everybody(state, it => it.phase == GotStop),
      state.first.got == 0,
      state.second.threw,
      state.third.got == 1,
      state.sender == Cancelled,
      invariant,
    })

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/FanoutPublisherBridgeStage.scala:72-88
  run aRequestInsideTheSubscriptionIsServedBehindItTest = init
    .then(subscribe(0, Patient)).then(subscribe(1, AsksAtOnce)).expect(state.second.waits and invariant)
    .then(senderGives).expect(state.second.got == 1 and invariant)
    .then(subscribe(2, AsksAtOnce))
    .expect(state.third.phase == Subscribed and state.third.got == 1 and state.third.early == 0 and invariant)
    .then(request(0)).expect(state.first.got == 1 and state.sender == Sending and invariant)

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
