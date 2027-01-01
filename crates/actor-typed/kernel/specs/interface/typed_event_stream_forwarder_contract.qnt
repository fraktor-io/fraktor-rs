// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// spec-version: 0.2.0
//
// Which events reach a typed actor that subscribes to the event stream and unsubscribes from it, also
// while another thread is publishing, and what becomes of an event that its mailbox turns away (#431,
// #3957).
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/adapter/EventStreamAdapter.scala:35-45, actor/src/main/scala/org/apache/pekko/event/EventBus.scala:156-187, actor/src/main/scala/org/apache/pekko/event/EventStream.scala:44-54, actor/src/main/scala/org/apache/pekko/dispatch/Mailboxes.scala:69-72, actor/src/main/scala/org/apache/pekko/dispatch/Mailbox.scala:436-450, actor/src/main/scala/org/apache/pekko/actor/ActorRef.scala:705-714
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
// A mailbox that does not take an event makes a `DeadLetter` of it, and the dead letters publish that. The
// mailbox of an actor that has stopped drops a `DeadLetter` instead, because its actor may be subscribed
// to `DeadLetter`. A full mailbox does not look at what it refuses, so a `DeadLetter` becomes the message
// of another one. The model counts these letters, and leaves out that they are published in turn.
//
// So an actor that listens to `DeadLetter` with a full mailbox gets letters about letters without end,
// which no walk can replay. Here an actor unsubscribes before its mailbox fills or it stops, and what it
// does not take is the event that it was picked for before that.
//
// CAUTION (2026-12-18, #570): Rust has no class hierarchy at run time, so the stream only knows that
// `DeadLetter` and `Dropped` are `AllDeadLetters` because the typed stream declares it, and a
// subscriber gets the event as the type that it subscribed to.
// See docs/pekko-differences/570-event-stream-declare-subclass.yaml.
module typed_event_stream_forwarder_contract {
  // An actor that is subscribed to nothing yet.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed-tests/src/test/scala/org/apache/pekko/actor/typed/eventstream/EventStreamSpec.scala:38-40
  pure val NEWCOMER: Subscriber =
    { wide: false, narrow: false, received: [], picked: 0, mailbox: Takes, turnedAway: { full: 0, closedForDeadLetters: 0, closedForOthers: 0 } }

  // fraktor-added: two typed actors that subscribe.
  type Who = First | Second

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorRef.scala:551-594
  type Event = DeadLetter | Dropped

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorRef.scala:551-564
  type Topic = AnyDeadLetter | OnlyDeadLetter

  // Whether the actor is subscribed to `DeadLetter` by its classic reference too, before or after the typed subscription.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/adapter/EventStreamAdapter.scala:40-42
  type Classic = NoClassic | ClassicFirst | ClassicLast

  // Whether the mailbox has room, has none, or is the one of an actor that has stopped.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/dispatch/Mailbox.scala:436-450
  type Mailbox = Takes | Full | Closed

  // How many events the mailbox has turned away while it was full, and how many of each class once it was closed.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/dispatch/Mailboxes.scala:69-72
  type TurnedAway = { full: int, closedForDeadLetters: int, closedForOthers: int }

  // Whether one actor listens to `AllDeadLetters` and to `DeadLetter`, what it has received, how many events it was picked for,
  // what its mailbox does with them, and what it has turned away.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/event/EventBus.scala:156-172
  type Subscriber = { wide: bool, narrow: bool, received: List[Event], picked: int, mailbox: Mailbox, turnedAway: TurnedAway }

  // The event of the other thread, and whom it was picked for: `val recv`.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/event/EventBus.scala:174-186
  type Publication = Idle | Picked({ event: Event, first: bool, second: bool })

  // fraktor-added: one record for the two subscribers, the publication of the other thread, and the number of dead letters about events.
  type State = { first: Subscriber, second: Subscriber, publication: Publication, letters: int }

  // fraktor-added: the one state variable.
  var state: State

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed-tests/src/test/scala/org/apache/pekko/actor/typed/eventstream/EventStreamSpec.scala:38-40
  pure val initial: State = { first: NEWCOMER, second: NEWCOMER, publication: Idle, letters: 0 }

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
    if (not(isPicked)) s
    else match s.mailbox {
      | Takes => { ...s, received: s.received.append(event) }
      | Full => { ...s, turnedAway: { ...s.turnedAway, full: s.turnedAway.full + 1 } }
      | Closed =>
        if (event == DeadLetter)
          { ...s, turnedAway: { ...s.turnedAway, closedForDeadLetters: s.turnedAway.closedForDeadLetters + 1 } }
        else { ...s, turnedAway: { ...s.turnedAway, closedForOthers: s.turnedAway.closedForOthers + 1 } }
    }

  // The dead letters that come of telling the event to a full mailbox: `if (!add(handle))`, whatever the event is.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/dispatch/Mailbox.scala:436-450
  pure def lettersOfFull(event: Event): int = 1

  // The dead letters that come of telling the event to a closed mailbox: `case _: DeadLetter => // actor subscribing to DeadLetter, drop it`.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/dispatch/Mailboxes.scala:69-72
  pure def lettersOfClosed(event: Event): int = if (event == DeadLetter) 0 else 1

  // The dead letters publish what either mailbox makes of the event, also when its message is a `DeadLetter`.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorRef.scala:705-714
  pure def lettersOf(s: Subscriber, isPicked: bool, event: Event): int =
    if (not(isPicked)) 0
    else match s.mailbox {
      | Takes => 0
      | Full => lettersOfFull(event)
      | Closed => lettersOfClosed(event)
    }

  // fraktor-added: how many events the subscriber was told, whether its mailbox took them or not.
  pure def told(s: Subscriber): int =
    s.received.length() + s.turnedAway.full + s.turnedAway.closedForDeadLetters + s.turnedAway.closedForOthers

  // fraktor-added: the events that the subscriber was picked for and has not been told yet.
  pure def waiting(isPicked: bool): int = if (isPicked) 1 else 0

  // fraktor-added: the mailbox of one of the two actors.
  pure def mailboxOf(s: State, who: Who): Mailbox = if (who == First) s.first.mailbox else s.second.mailbox

  // The other thread has read the subscribers of the event.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/event/EventBus.scala:175-185
  pure def picking(s: State, event: Event): State = {
    val first = listens(s.first, event)
    val second = listens(s.second, event)
    {
      ...s,
      first: pickedIf(s.first, first),
      second: pickedIf(s.second, second),
      publication: Picked({ event: event, first: first, second: second }),
    }
  }

  // fraktor-added: whether the other thread still has an event for the actor.
  pure def awaitsTheEvent(s: State, who: Who): bool = match s.publication {
    | Idle => false
    | Picked(p) => if (who == First) p.first else p.second
  }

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

  // fraktor-added: picks the subscriber, the class, and the classic subscription beside it. Nobody subscribes an actor that takes no messages.
  action subscribe: bool = {
    nondet who = Set(First, Second).oneOf()
    nondet topic = Set(AnyDeadLetter, OnlyDeadLetter).oneOf()
    nondet classic = Set(NoClassic, ClassicFirst, ClassicLast).oneOf()
    all { mailboxOf(state, who) == Takes, subscribeWith(who, topic, classic) }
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

  // fraktor-added: the actor unsubscribes, and its mailbox fills or closes while the other thread still has an event for it. That thread picks the event first if it has none. No other event comes to a mailbox that does not take it.
  action leaveWith(who: Who, event: Event, mailbox: Mailbox): bool = {
    val s = if (state.publication == Idle) picking(state, event) else state
    all {
      awaitsTheEvent(s, who),
      mailboxOf(state, who) == Takes,
      if (who == First) state' = { ...s, first: { ...unsubscribed(s.first), mailbox: mailbox } }
      else state' = { ...s, second: { ...unsubscribed(s.second), mailbox: mailbox } },
    }
  }

  // fraktor-added: picks the actor that unsubscribes and whose mailbox fills.
  action fillUp: bool = {
    nondet who = Set(First, Second).oneOf()
    nondet event = Set(DeadLetter, Dropped).oneOf()
    leaveWith(who, event, Full)
  }

  // `cleanUp`: picks the actor that unsubscribes and stops.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/dispatch/Mailbox.scala:349-368
  action stop: bool = {
    nondet who = Set(First, Second).oneOf()
    nondet event = Set(DeadLetter, Dropped).oneOf()
    leaveWith(who, event, Closed)
  }

  // The actor takes what fills its mailbox.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/dispatch/Mailbox.scala:452-454
  action takeAgainFrom(who: Who): bool = all {
    mailboxOf(state, who) == Full,
    if (who == First) state' = { ...state, first: { ...state.first, mailbox: Takes } }
    else state' = { ...state, second: { ...state.second, mailbox: Takes } },
  }

  // fraktor-added: picks the actor whose mailbox has room again.
  action takeAgain: bool = {
    nondet who = Set(First, Second).oneOf()
    takeAgainFrom(who)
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
      letters: state.letters + lettersOf(state.first, first, event) + lettersOf(state.second, second, event),
    }
  }

  // fraktor-added: picks the event.
  action publish: bool = {
    nondet event = Set(DeadLetter, Dropped).oneOf()
    publishOf(event)
  }

  // The other thread reads the subscribers of the event.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/event/EventBus.scala:175-185
  action pickFor(event: Event): bool = all { state.publication == Idle, state' = picking(state, event) }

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
        letters: state.letters + lettersOf(state.first, p.first, p.event) + lettersOf(state.second, p.second, p.event),
      }
  }

  // fraktor-added: next-state relation of the model.
  action step: bool = any { subscribe, unsubscribe, fillUp, stop, takeAgain, publish, pick, tell }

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
          letters: state.letters + lettersOf(state.first, listens(state.first, p.event), p.event)
            + lettersOf(state.second, listens(state.second, p.event), p.event),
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
    state.first.mailbox == Takes,
    state' = {
      ...state,
      first: pickedIf(subscribed(state.first, OnlyDeadLetter), true),
      second: {
        val second = listens(state.second, DeadLetter)
        toldIf(pickedIf(state.second, second), second, DeadLetter)
      },
    },
  }

  // fraktor-added: the other thread tells a `DeadLetter` to an actor whose mailbox is in the given state, and the number of letters about it is not that of `lettersOf`.
  action tellsADeadLetterWith(mailbox: Mailbox, letters: int): bool = match state.publication {
    | Idle => all { false, state' = state }
    | Picked(p) => all {
        p.event == DeadLetter,
        (p.first and state.first.mailbox == mailbox) or (p.second and state.second.mailbox == mailbox),
        state' = {
          first: toldIf(state.first, p.first, DeadLetter),
          second: toldIf(state.second, p.second, DeadLetter),
          publication: Idle,
          letters: state.letters
            + (if (state.first.mailbox == mailbox) waiting(p.first) * letters else lettersOf(state.first, p.first, DeadLetter))
            + (if (state.second.mailbox == mailbox) waiting(p.second) * letters else lettersOf(state.second, p.second, DeadLetter)),
        },
      }
  }

  // fraktor-added: negative control, a full mailbox that drops a `DeadLetter` as a closed one does.
  action mutantFullMailboxDropsTheDeadLetter: bool = tellsADeadLetterWith(Full, 0)

  // fraktor-added: negative control, a closed mailbox that makes another dead letter of a `DeadLetter` as a full one does.
  action mutantClosedMailboxKeepsTheDeadLetter: bool = tellsADeadLetterWith(Closed, 1)

  // fraktor-added: walks that may take the mutant.
  action mutantStepUnsubscribeLosesThePicked: bool = any { step, mutantUnsubscribeLosesThePicked }

  // fraktor-added: walks that may take the mutant.
  action mutantStepTellsTheLaterSubscribers: bool = any { step, mutantTellsTheLaterSubscribers }

  // fraktor-added: walks that may take the mutant.
  action mutantStepTellsPerTopic: bool = any { step, mutantTellsPerTopic }

  // fraktor-added: walks that may take the mutant.
  action mutantStepClassicHidesTheEvent: bool = any { step, mutantClassicHidesTheEvent }

  // fraktor-added: walks that may take the mutant.
  action mutantStepFullMailboxDropsTheDeadLetter: bool = any { step, mutantFullMailboxDropsTheDeadLetter }

  // fraktor-added: walks that may take the mutant.
  action mutantStepClosedMailboxKeepsTheDeadLetter: bool = any { step, mutantClosedMailboxKeepsTheDeadLetter }

  // Who was picked is told, once for each time, and nobody else is told.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/event/EventBus.scala:174-187
  val everyPickIsToldOnce: bool = match state.publication {
    | Idle => and {
        told(state.first) == state.first.picked,
        told(state.second) == state.second.picked,
      }
    | Picked(p) => and {
        told(state.first) + waiting(p.first) == state.first.picked,
        told(state.second) + waiting(p.second) == state.second.picked,
      }
  }

  // One dead letter follows on whatever a full mailbox turns away, and on what a closed one turns away unless it is a `DeadLetter`.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/dispatch/Mailboxes.scala:69-72
  val onlyAClosedMailboxDropsADeadLetter: bool =
    state.letters == state.first.turnedAway.full + state.first.turnedAway.closedForOthers
      + state.second.turnedAway.full + state.second.turnedAway.closedForOthers

  // fraktor-added: conjunction of the observable guarantees.
  val invariant: bool = everyPickIsToldOnce and onlyAClosedMailboxDropsADeadLetter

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

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/dispatch/Mailbox.scala:436-450
  run aFullMailboxMakesALetterOfADeadLetterTest = init
    .then(subscribeTo(First, AnyDeadLetter))
    .then(subscribeTo(Second, OnlyDeadLetter))
    .then(leaveWith(First, DeadLetter, Full))
    .then(tell)
    .expect(state.letters == 1 and state.first.received == [] and state.second.received == [DeadLetter] and invariant)
    .then(takeAgainFrom(First))
    .then(subscribeTo(First, AnyDeadLetter))
    .then(publishOf(DeadLetter))
    .expect(state.letters == 1 and state.first.received == [DeadLetter] and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/dispatch/Mailbox.scala:436-450
  run aFullMailboxMakesALetterOfAnyOtherEventTest = init
    .then(subscribeTo(First, AnyDeadLetter))
    .then(leaveWith(First, Dropped, Full))
    .then(tell)
    .expect(state.letters == 1 and state.first.received == [] and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/dispatch/Mailboxes.scala:69-72
  run aClosedMailboxDropsADeadLetterTest = init
    .then(subscribeTo(First, OnlyDeadLetter))
    .then(subscribeTo(Second, AnyDeadLetter))
    .then(leaveWith(First, DeadLetter, Closed))
    .then(tell)
    .expect(state.letters == 0 and state.first.received == [] and state.second.received == [DeadLetter] and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/dispatch/Mailboxes.scala:69-72
  run aClosedMailboxMakesALetterOfAnyOtherEventTest = init
    .then(subscribeTo(First, AnyDeadLetter))
    .then(leaveWith(First, Dropped, Closed))
    .then(tell)
    .expect(state.letters == 1 and state.first.received == [] and invariant)

  // fraktor-added: the negative control breaks the invariant.
  run bugFullMailboxDropsTheDeadLetterTest = init
    .then(subscribeTo(First, OnlyDeadLetter))
    .then(leaveWith(First, DeadLetter, Full))
    .then(mutantFullMailboxDropsTheDeadLetter)
    .expect(everyPickIsToldOnce and not(onlyAClosedMailboxDropsADeadLetter))

  // fraktor-added: the negative control breaks the invariant.
  run bugClosedMailboxKeepsTheDeadLetterTest = init
    .then(subscribeTo(First, OnlyDeadLetter))
    .then(leaveWith(First, DeadLetter, Closed))
    .then(mutantClosedMailboxKeepsTheDeadLetter)
    .expect(everyPickIsToldOnce and not(onlyAClosedMailboxDropsADeadLetter))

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
