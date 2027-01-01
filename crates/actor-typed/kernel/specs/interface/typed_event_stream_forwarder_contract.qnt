// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// spec-version: 0.2.0
//
// Which events reach a typed actor that subscribes to the event stream and unsubscribes from it, also
// while another thread is publishing (#431, #3957).
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/adapter/EventStreamAdapter.scala:35-45, actor/src/main/scala/org/apache/pekko/event/EventBus.scala:156-187, actor/src/main/scala/org/apache/pekko/event/EventStream.scala:44-54
// spec: actor-typed-tests/src/test/scala/org/apache/pekko/actor/typed/eventstream/EventStreamSpec.scala:36-57, actor-typed-tests/src/test/scala/org/apache/pekko/actor/typed/eventstream/EventStreamSpec.scala:136-154, actor-tests/src/test/scala/org/apache/pekko/event/EventStreamSpec.scala:84-106
// Differences: the class of an event and its superclasses are declared, not read from the JVM.
//
// The typed stream subscribes the typed actor itself to the classic stream. A publication reads the
// subscribers of the class of its event once, and then tells each of them. A subscriber that it has
// picked gets the event, whatever the subscriptions are by then, and nobody else does.
//
// A command of the typed stream runs in the one actor of that stream, so `publish` picks and tells
// without another command in between. Another thread publishes on the classic stream itself, as the
// system does with a dead letter, so commands may run between `pick` and `tell`.
//
// The classic stream keeps a set of actors for each class. An actor that is subscribed there by its
// classic reference as well is in the set once, whichever subscription came first. It gets an event
// once and can read it, and the typed `Unsubscribe` ends both subscriptions.
//
// CAUTION (2026-12-18, #570): Rust has no class hierarchy at run time, so the stream only knows that
// `DeadLetter` and `Dropped` are `AllDeadLetters` because the typed stream declares it, and a
// subscriber gets the event as the type that it subscribed to.
// See docs/pekko-differences/570-event-stream-declare-subclass.yaml.
module typed_event_stream_forwarder_contract {
  // fraktor-added: two typed actors that subscribe.
  type Who = First | Second

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorRef.scala:551-594
  type Event = DeadLetter | Dropped

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorRef.scala:551-564
  type Topic = AnyDeadLetter | OnlyDeadLetter

  // Whether the actor is subscribed to `DeadLetter` by its classic reference too, before or after the typed subscription.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/adapter/EventStreamAdapter.scala:40-42
  type Classic = NoClassic | ClassicFirst | ClassicLast

  // Whether one actor listens to `AllDeadLetters` and to `DeadLetter`, what it has received, and how many events it was picked for.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/event/EventBus.scala:156-172
  type Subscriber = { wide: bool, narrow: bool, received: List[Event], picked: int }

  // The event of the other thread, and whom it was picked for: `val recv`.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/event/EventBus.scala:174-186
  type Publication = Idle | Picked({ event: Event, first: bool, second: bool })

  // fraktor-added: one record for the two subscribers and the publication of the other thread.
  type State = { first: Subscriber, second: Subscriber, publication: Publication }

  // fraktor-added: the one state variable.
  var state: State

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed-tests/src/test/scala/org/apache/pekko/actor/typed/eventstream/EventStreamSpec.scala:38-40
  pure val initial: State = {
    first: { wide: false, narrow: false, received: [], picked: 0 },
    second: { wide: false, narrow: false, received: [], picked: 0 },
    publication: Idle,
  }

  // A subscriber of a class gets the events of that class and of its subclasses.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/event/EventStream.scala:44-47
  pure def listens(s: Subscriber, event: Event): bool =
    s.wide or (s.narrow and event == DeadLetter)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/event/EventBus.scala:156-160
  pure def subscribed(s: Subscriber, topic: Topic): Subscriber =
    if (topic == AnyDeadLetter) { ...s, wide: true } else { ...s, narrow: true }

  // `eventStream.subscribe(actor, classOf[DeadLetter])`, if there is a classic subscription.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/event/EventBus.scala:156-160
  pure def besideClassic(s: Subscriber, classic: Classic): Subscriber =
    if (classic == NoClassic) s else subscribed(s, OnlyDeadLetter)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/event/EventBus.scala:170-172
  pure def unsubscribed(s: Subscriber): Subscriber = { ...s, wide: false, narrow: false }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/event/EventBus.scala:174-185
  pure def pickedIf(s: Subscriber, isPicked: bool): Subscriber =
    if (isPicked) { ...s, picked: s.picked + 1 } else s

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/event/EventStream.scala:51-54
  pure def toldIf(s: Subscriber, isPicked: bool, event: Event): Subscriber =
    if (isPicked) { ...s, received: s.received.append(event) } else s

  // fraktor-added: the events that the subscriber was picked for and has not been told yet.
  pure def waiting(isPicked: bool): int = if (isPicked) 1 else 0

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed-tests/src/test/scala/org/apache/pekko/actor/typed/eventstream/EventStreamSpec.scala:38-40
  action init: bool = state' = initial

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/adapter/EventStreamAdapter.scala:40-42
  action subscribeTo(who: Who, topic: Topic): bool =
    if (who == First) state' = { ...state, first: subscribed(state.first, topic) }
    else state' = { ...state, second: subscribed(state.second, topic) }

  // `eventStream.subscribe(actor, classOf[DeadLetter])` beside the typed subscription. The set of a class
  // holds the actor once, so the order makes no difference. The typed subscription comes with it because
  // a typed actor reads the event in the form of that one (#570).
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/event/EventBus.scala:156-160
  action subscribeWith(who: Who, topic: Topic, classic: Classic): bool = {
    if (who == First) state' = { ...state, first: subscribed(besideClassic(state.first, classic), topic) }
    else state' = { ...state, second: subscribed(besideClassic(state.second, classic), topic) }
  }

  // fraktor-added: picks the subscriber, the class, and the classic subscription beside it.
  action subscribe: bool = {
    nondet who = Set(First, Second).oneOf()
    nondet topic = Set(AnyDeadLetter, OnlyDeadLetter).oneOf()
    nondet classic = Set(NoClassic, ClassicFirst, ClassicLast).oneOf()
    subscribeWith(who, topic, classic)
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/adapter/EventStreamAdapter.scala:43-45
  action unsubscribeOf(who: Who): bool =
    if (who == First) state' = { ...state, first: unsubscribed(state.first) }
    else state' = { ...state, second: unsubscribed(state.second) }

  // fraktor-added: picks the subscriber.
  action unsubscribe: bool = {
    nondet who = Set(First, Second).oneOf()
    unsubscribeOf(who)
  }

  // `EventStream.Publish`: the actor of the typed stream picks the subscribers and tells them.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/adapter/EventStreamAdapter.scala:37-39
  action publishOf(event: Event): bool = {
    val first = listens(state.first, event)
    val second = listens(state.second, event)
    state' = {
      ...state,
      first: toldIf(pickedIf(state.first, first), first, event),
      second: toldIf(pickedIf(state.second, second), second, event),
    }
  }

  // fraktor-added: picks the event.
  action publish: bool = {
    nondet event = Set(DeadLetter, Dropped).oneOf()
    publishOf(event)
  }

  // The other thread reads the subscribers of the event.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/event/EventBus.scala:175-185
  action pickFor(event: Event): bool = {
    val first = listens(state.first, event)
    val second = listens(state.second, event)
    all {
      state.publication == Idle,
      state' = {
        first: pickedIf(state.first, first),
        second: pickedIf(state.second, second),
        publication: Picked({ event: event, first: first, second: second }),
      },
    }
  }

  // fraktor-added: picks the event.
  action pick: bool = {
    nondet event = Set(DeadLetter, Dropped).oneOf()
    pickFor(event)
  }

  // The other thread tells those that it has read, and no one else.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/event/EventBus.scala:186
  action tell: bool = match state.publication {
    | Idle => all { false, state' = state }
    | Picked(p) => state' = {
        first: toldIf(state.first, p.first, p.event),
        second: toldIf(state.second, p.second, p.event),
        publication: Idle,
      }
  }

  // fraktor-added: next-state relation of the model.
  action step: bool = any { subscribe, unsubscribe, publish, pick, tell }

  // fraktor-added: negative control, the defect of #3957: whoever unsubscribes loses the event picked for it.
  action mutantUnsubscribeLosesThePicked: bool = {
    nondet loser = Set(First, Second).oneOf()
    match state.publication {
      | Idle => all { false, state' = state }
      | Picked(p) =>
        if (loser == First) all {
          p.first,
          state' = { ...state, first: unsubscribed(state.first), publication: Picked({ ...p, first: false }) },
        } else all {
          p.second,
          state' = { ...state, second: unsubscribed(state.second), publication: Picked({ ...p, second: false }) },
        }
    }
  }

  // fraktor-added: negative control, a publication that reads the subscribers again to tell them.
  action mutantTellsTheLaterSubscribers: bool = match state.publication {
    | Idle => all { false, state' = state }
    | Picked(p) => all {
        listens(state.first, p.event) != p.first or listens(state.second, p.event) != p.second,
        state' = {
          first: toldIf(state.first, listens(state.first, p.event), p.event),
          second: toldIf(state.second, listens(state.second, p.event), p.event),
          publication: Idle,
        },
      }
  }

  // fraktor-added: negative control, an actor that gets an event once for each of its subscriptions.
  action mutantTellsPerTopic: bool = all {
    state.first.wide and state.first.narrow,
    state' = {
      ...state,
      first: toldIf(toldIf(pickedIf(state.first, true), true, DeadLetter), true, DeadLetter),
      second: {
        val second = listens(state.second, DeadLetter)
        toldIf(pickedIf(state.second, second), second, DeadLetter)
      },
    },
  }

  // fraktor-added: negative control, a classic subscription that stands in the way of the later typed one, so the actor cannot read the event of the other thread.
  action mutantClassicHidesTheEvent: bool = all {
    state.publication == Idle,
    not(listens(state.first, DeadLetter)),
    state' = {
      ...state,
      first: pickedIf(subscribed(state.first, OnlyDeadLetter), true),
      second: {
        val second = listens(state.second, DeadLetter)
        toldIf(pickedIf(state.second, second), second, DeadLetter)
      },
    },
  }

  // fraktor-added: walks that may take the mutant.
  action mutantStepUnsubscribeLosesThePicked: bool = any { step, mutantUnsubscribeLosesThePicked }

  // fraktor-added: walks that may take the mutant.
  action mutantStepTellsTheLaterSubscribers: bool = any { step, mutantTellsTheLaterSubscribers }

  // fraktor-added: walks that may take the mutant.
  action mutantStepTellsPerTopic: bool = any { step, mutantTellsPerTopic }

  // fraktor-added: walks that may take the mutant.
  action mutantStepClassicHidesTheEvent: bool = any { step, mutantClassicHidesTheEvent }

  // Who was picked is told, once for each time, and nobody else is told.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/event/EventBus.scala:174-187
  val everyPickIsToldOnce: bool = match state.publication {
    | Idle => and {
        state.first.received.length() == state.first.picked,
        state.second.received.length() == state.second.picked,
      }
    | Picked(p) => and {
        state.first.received.length() + waiting(p.first) == state.first.picked,
        state.second.received.length() + waiting(p.second) == state.second.picked,
      }
  }

  // fraktor-added: conjunction of the observable guarantees.
  val invariant: bool = everyPickIsToldOnce

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed-tests/src/test/scala/org/apache/pekko/actor/typed/eventstream/EventStreamSpec.scala:36-57
  run unsubscribeRemovesEverySubscriptionTest = init
    .then(subscribeTo(First, AnyDeadLetter))
    .then(subscribeTo(First, OnlyDeadLetter))
    .then(publishOf(DeadLetter))
    .then(publishOf(Dropped))
    .then(unsubscribeOf(First))
    .then(publishOf(DeadLetter))
    .expect(state.first.received == [DeadLetter, Dropped] and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed-tests/src/test/scala/org/apache/pekko/actor/typed/eventstream/EventStreamSpec.scala:136-154
  run subscribersGetTheSubclassesTest = init
    .then(subscribeTo(First, AnyDeadLetter))
    .then(subscribeTo(Second, OnlyDeadLetter))
    .then(publishOf(Dropped))
    .then(publishOf(DeadLetter))
    .expect(state.first.received == [Dropped, DeadLetter] and state.second.received == [DeadLetter] and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/event/EventBus.scala:170-187
  run unsubscribeKeepsThePickedEventTest = init
    .then(subscribeTo(First, AnyDeadLetter))
    .then(pickFor(Dropped))
    .then(unsubscribeOf(First))
    .then(publishOf(DeadLetter))
    .then(tell)
    .expect(state.first.received == [Dropped] and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/event/EventBus.scala:156-187
  run resubscribeKeepsThePickedEventTest = init
    .then(subscribeTo(First, AnyDeadLetter))
    .then(pickFor(Dropped))
    .then(unsubscribeOf(First))
    .then(subscribeTo(First, OnlyDeadLetter))
    .then(tell)
    .then(publishOf(DeadLetter))
    .expect(state.first.received == [Dropped, DeadLetter] and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/event/EventBus.scala:156-187
  run lateSubscriberMissesThePickedEventTest = init
    .then(subscribeTo(First, OnlyDeadLetter))
    .then(pickFor(DeadLetter))
    .then(subscribeTo(Second, OnlyDeadLetter))
    .then(tell)
    .expect(state.first.received == [DeadLetter] and state.second.received == [] and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/event/EventBus.scala:156-172
  run classicSubscriptionCountsOnceTest = init
    .then(subscribeWith(First, OnlyDeadLetter, ClassicFirst))
    .then(subscribeWith(Second, AnyDeadLetter, ClassicLast))
    .then(pickFor(DeadLetter))
    .then(tell)
    .then(pickFor(Dropped))
    .then(tell)
    .then(unsubscribeOf(First))
    .then(pickFor(DeadLetter))
    .then(tell)
    .expect(and {
      state.first.received == [DeadLetter],
      state.second.received == [DeadLetter, Dropped, DeadLetter],
      invariant,
    })

  // fraktor-added: the negative control breaks the invariant.
  run bugUnsubscribeLosesThePickedTest = init
    .then(subscribeTo(First, OnlyDeadLetter))
    .then(pickFor(DeadLetter))
    .then(mutantUnsubscribeLosesThePicked)
    .then(tell)
    .expect(state.first.received == [] and not(everyPickIsToldOnce))

  // fraktor-added: the negative control breaks the invariant.
  run bugTellsTheLaterSubscribersTest = init
    .then(pickFor(DeadLetter))
    .then(subscribeTo(First, OnlyDeadLetter))
    .then(mutantTellsTheLaterSubscribers)
    .expect(state.first.received == [DeadLetter] and not(everyPickIsToldOnce))

  // fraktor-added: the negative control breaks the invariant.
  run bugTellsPerTopicTest = init
    .then(subscribeTo(First, AnyDeadLetter))
    .then(subscribeTo(First, OnlyDeadLetter))
    .then(mutantTellsPerTopic)
    .expect(state.first.received == [DeadLetter, DeadLetter] and not(everyPickIsToldOnce))

  // fraktor-added: the negative control breaks the invariant.
  run bugClassicHidesTheEventTest = init
    .then(subscribeTo(Second, OnlyDeadLetter))
    .then(mutantClassicHidesTheEvent)
    .expect(state.first.received == [] and state.second.received == [DeadLetter] and not(everyPickIsToldOnce))
}
