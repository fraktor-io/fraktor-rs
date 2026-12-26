// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// Pekko v2.0.0: EventBus.scala:117-126, 244-263, 304-430 and
// EventBusSpec.scala:61-159, 201-279, 301-311, 331-342.
// Each transition describes a completed operation. A subscriber stop includes
// the unsubscriber handling the termination notice. Classifiers and subscribers
// are distinct actors in the managed scenarios, as in EventBusSpec.
module event_bus_classification {
  type Pair = (int, int) // (classifier, subscriber)
  type Bus = {
    kind: str,
    members: Set[Pair],
    watched: Set[int],
    stoppedSubscribers: Set[int],
    stoppedClassifiers: Set[int],
  }
  type Call = { verb: str, subscriber: int, channel: int }
  type Outcome = { changed: bool, deliveries: Set[Pair], deadLetters: Set[Pair] }

  pure val CHANNELS = Set(0, 1)
  pure val SUBSCRIBERS = Set(0, 1)
  pure val PAIRS = tuples(CHANNELS, SUBSCRIBERS)
  pure val noOutcome: Outcome = { changed: false, deliveries: Set(), deadLetters: Set() }

  var bus: Bus
  var before: Bus
  var call: Call
  var outcome: Outcome

  action initBus(kind: str): bool = {
    val empty: Bus = {
      kind: kind, members: Set(), watched: Set(),
      stoppedSubscribers: Set(), stoppedClassifiers: Set(),
    }
    all {
      bus' = empty,
      before' = empty,
      call' = { verb: "init", subscriber: 0, channel: 0 },
      outcome' = noOutcome,
    }
  }

  action initLookup = initBus("lookup")
  action initScanning = initBus("scanning")
  action initManaged = initBus("managed")
  action init = any { initLookup, initScanning, initManaged }

  action complete(updated: Bus, verb: str, s: int, c: int, result: Outcome): bool = all {
    before' = bus,
    bus' = updated,
    call' = { verb: verb, subscriber: s, channel: c },
    outcome' = result,
  }

  pure def removeSubscriber(members: Set[Pair], s: int): Set[Pair] = members.filter(p => p._2 != s)

  action subscribe(s: int, c: int): bool = {
    val added = not(bus.members.contains((c, s)))
    val terminated = bus.stoppedSubscribers.contains(s)
    val updated = if (not(added)) bus
      else if (terminated) { ...bus, members: removeSubscriber(bus.members, s) }
      else {
        ...bus,
        members: bus.members.union(Set((c, s))),
        watched: if (bus.kind == "managed") bus.watched.union(Set(s)) else bus.watched,
      }
    complete(updated, "subscribe", s, c, { ...noOutcome, changed: added })
  }

  // A successful per-channel removal requests Unregister even when other
  // pairs remain. EventBusSpec.scala:265-272 asserts the remaining delivery
  // and eventually observes a log, without locating when the watch ended.
  action unsubscribe(s: int, c: int): bool = {
    val removed = bus.members.contains((c, s))
    val updated = {
      ...bus,
      members: bus.members.exclude(Set((c, s))),
      watched: if (removed) bus.watched.exclude(Set(s)) else bus.watched,
    }
    complete(updated, "unsubscribe", s, c, { ...noOutcome, changed: removed })
  }

  action stopSubscriber(s: int): bool = all {
    bus.kind == "managed",
    not(bus.stoppedSubscribers.contains(s)),
    val updated = {
      ...bus,
      members: if (bus.watched.contains(s)) removeSubscriber(bus.members, s) else bus.members,
      watched: bus.watched.exclude(Set(s)),
      stoppedSubscribers: bus.stoppedSubscribers.union(Set(s)),
    }
    complete(updated, "stopSubscriber", s, 0, noOutcome),
  }

  action stopClassifier(c: int): bool = all {
    bus.kind == "managed",
    not(bus.stoppedClassifiers.contains(c)),
    val updated = { ...bus, stoppedClassifiers: bus.stoppedClassifiers.union(Set(c)) }
    complete(updated, "stopClassifier", 0, c, noOutcome),
  }

  // Event 2 exercises two matching ScanningClassification predicates. Each
  // matching pair delivers once, including two deliveries to the same subscriber.
  action publish(event: int): bool = all {
    bus.kind != "managed" or CHANNELS.contains(event),
    val matchesAll = bus.kind == "scanning" and event == 2
    val routed = bus.members.filter(p => matchesAll or p._1 == event)
    val dead = routed.filter(p => bus.stoppedSubscribers.contains(p._2))
    complete(bus, "publish", 0, event, { ...noOutcome, deliveries: routed.exclude(dead), deadLetters: dead }),
  }

  action step = {
    nondet s = SUBSCRIBERS.oneOf()
    nondet c = CHANNELS.oneOf()
    nondet event = Set(0, 1, 2).oneOf()
    any { subscribe(s, c), unsubscribe(s, c), publish(event), stopSubscriber(s), stopClassifier(c) }
  }

  // Negative-control mutant (EARS-ES-032): subscribe always reports `changed = true`,
  // even when `(c, s)` is already registered (Pekko EventBus.scala:117-119, 244-246, 366-383).
  action bugSubscribeReturnsTrue(s: int, c: int): bool = {
    val added = not(bus.members.contains((c, s)))
    val terminated = bus.stoppedSubscribers.contains(s)
    val updated = if (not(added)) bus
      else if (terminated) { ...bus, members: removeSubscriber(bus.members, s) }
      else {
        ...bus,
        members: bus.members.union(Set((c, s))),
        watched: if (bus.kind == "managed") bus.watched.union(Set(s)) else bus.watched,
      }
    complete(updated, "subscribe", s, c, { ...noOutcome, changed: true })
  }

  // Negative-control mutant (EARS-ES-032): unsubscribe always reports `changed = true`,
  // even when `(c, s)` is not registered (Pekko EventBus.scala:117-119, 244-246, 366-383).
  action bugUnsubscribeReturnsTrue(s: int, c: int): bool = {
    val removed = bus.members.contains((c, s))
    val updated = {
      ...bus,
      members: bus.members.filter(p => p != (c, s)),
      watched: if (removed) bus.watched.filter(x => x != s) else bus.watched,
    }
    complete(updated, "unsubscribe", s, c, { ...noOutcome, changed: true })
  }

  // Negative-control mutant (EARS-ES-033): publish drops delivery to matching live
  // classifier/subscriber pairs (Pekko EventBus.scala:123-126, 256-263, 395-400).
  action bugPublishDropsDelivery(event: int): bool = all {
    bus.kind != "managed" or CHANNELS.contains(event),
    val matchesAll = bus.kind == "scanning" and event == 2
    val routed = bus.members.filter(p => matchesAll or p._1 == event)
    val dead = routed.filter(p => bus.stoppedSubscribers.contains(p._2))
    complete(bus, "publish", 0, event, { ...noOutcome, deliveries: Set(), deadLetters: dead }),
  }

  action stepBugSubscribeReturnsTrue = {
    nondet s = SUBSCRIBERS.oneOf()
    nondet c = CHANNELS.oneOf()
    any { subscribe(s, c), bugSubscribeReturnsTrue(s, c) }
  }

  action stepBugUnsubscribeReturnsTrue = {
    nondet s = SUBSCRIBERS.oneOf()
    nondet c = CHANNELS.oneOf()
    any { subscribe(s, c), bugUnsubscribeReturnsTrue(s, c) }
  }

  action stepBugPublishDropsDelivery = {
    nondet s = SUBSCRIBERS.oneOf()
    nondet c = CHANNELS.oneOf()
    nondet event = Set(0, 1, 2).oneOf()
    any { subscribe(s, c), bugPublishDropsDelivery(event) }
  }

  val replyMatchesPreviousPair = {
    val held = before.members.contains((call.channel, call.subscriber))
    outcome.changed == (if (call.verb == "subscribe") not(held) else call.verb == "unsubscribe" and held)
  }

  val pairsChangeOnlyAsSpecified = PAIRS.forall(p => {
    val sameSubscriber = p._2 == call.subscriber
    val samePair = sameSubscriber and p._1 == call.channel
    val held = before.members.contains(p)
    val wasStopped = before.stoppedSubscribers.contains(call.subscriber)
    val wasWatched = before.watched.contains(call.subscriber)
    val removed = (call.verb == "unsubscribe" and samePair)
      or (call.verb == "stopSubscriber" and sameSubscriber and wasWatched)
      or (call.verb == "subscribe" and sameSubscriber and wasStopped and outcome.changed)
    val added = call.verb == "subscribe" and samePair and not(wasStopped)
    bus.members.contains(p) == (added or (held and not(removed)))
  })

  val watchFollowsRegistration = SUBSCRIBERS.forall(s => {
    val actedOn = s == call.subscriber and bus.kind == "managed"
    val registered = actedOn and call.verb == "subscribe" and outcome.changed and not(bus.stoppedSubscribers.contains(s))
    val unregistered = actedOn and (call.verb == "stopSubscriber" or (call.verb == "unsubscribe" and outcome.changed))
    bus.watched.contains(s) == (registered or (before.watched.contains(s) and not(unregistered)))
  })

  val deliveryMatchesPairs = PAIRS.forall(p => {
    val routed = and {
      call.verb == "publish",
      before.members.contains(p),
      p._1 == call.channel or (bus.kind == "scanning" and call.channel == 2),
    }
    val stopped = before.stoppedSubscribers.contains(p._2)
    and {
      outcome.deliveries.contains(p) == (routed and not(stopped)),
      outcome.deadLetters.contains(p) == (routed and stopped),
    }
  })

  val invariant = replyMatchesPreviousPair and pairsChangeOnlyAsSpecified and watchFollowsRegistration and deliveryMatchesPairs

  run lookupSubscriptionsTest =
    initLookup
      .then(publish(0))
      .then(unsubscribe(0, 0)).expect(not(outcome.changed) and invariant)
      .then(subscribe(0, 0)).expect(outcome.changed and invariant)
      .then(subscribe(0, 0)).expect(not(outcome.changed) and invariant)
      .then(subscribe(0, 1))
      .then(subscribe(1, 0))
      .then(publish(0)).expect(outcome.deliveries == Set((0, 0), (0, 1)) and invariant)
      .then(publish(0)).expect(outcome.deliveries == Set((0, 0), (0, 1)) and invariant)
      .then(unsubscribe(0, 0)).expect(outcome.changed and invariant)
      .then(unsubscribe(0, 0)).expect(not(outcome.changed) and invariant)
      .then(publish(0)).expect(outcome.deliveries == Set((0, 1)) and invariant)
      .then(publish(1)).expect(outcome.deliveries == Set((1, 0)) and invariant)
      .then(unsubscribe(0, 1)).expect(outcome.changed and invariant)
      .then(publish(1)).expect(outcome.deliveries == Set() and invariant)

  run scanningSubscriptionsTest =
    initScanning
      .then(publish(0))
      .then(unsubscribe(0, 0)).expect(not(outcome.changed) and invariant)
      .then(subscribe(0, 0)).expect(outcome.changed and invariant)
      .then(subscribe(0, 0)).expect(not(outcome.changed) and invariant)
      .then(subscribe(0, 1))
      .then(subscribe(1, 0))
      .then(publish(0)).expect(outcome.deliveries == Set((0, 0), (0, 1)) and invariant)
      .then(publish(0)).expect(outcome.deliveries == Set((0, 0), (0, 1)) and invariant)
      .then(unsubscribe(0, 0)).expect(outcome.changed and invariant)
      .then(unsubscribe(0, 0)).expect(not(outcome.changed) and invariant)
      .then(publish(0)).expect(outcome.deliveries == Set((0, 1)) and invariant)
      .then(publish(1)).expect(outcome.deliveries == Set((1, 0)) and invariant)
      .then(unsubscribe(0, 1)).expect(outcome.changed and invariant)
      .then(publish(1)).expect(outcome.deliveries == Set() and invariant)

  run managedSubscriptionsTest =
    initManaged
      .then(publish(0))
      .then(unsubscribe(0, 0)).expect(not(outcome.changed) and invariant)
      .then(subscribe(0, 0)).expect(outcome.changed and invariant)
      .then(subscribe(0, 0)).expect(not(outcome.changed) and invariant)
      .then(subscribe(0, 1))
      .then(subscribe(1, 0))
      .then(publish(0)).expect(outcome.deliveries == Set((0, 0), (0, 1)) and invariant)
      .then(publish(0)).expect(outcome.deliveries == Set((0, 0), (0, 1)) and invariant)
      .then(unsubscribe(0, 0)).expect(outcome.changed and invariant)
      .then(unsubscribe(0, 0)).expect(not(outcome.changed) and invariant)
      .then(publish(0)).expect(outcome.deliveries == Set((0, 1)) and invariant)
      .then(publish(1)).expect(outcome.deliveries == Set((1, 0)) and invariant)
      .then(unsubscribe(0, 1)).expect(outcome.changed and invariant)
      .then(publish(1)).expect(outcome.deliveries == Set() and invariant)

  run scanningOverlappingMatchesTest =
    initScanning
      .then(subscribe(0, 0))
      .then(subscribe(0, 1))
      .then(subscribe(1, 1))
      .then(publish(2)).expect(outcome.deliveries == Set((0, 0), (1, 0), (1, 1)) and invariant)

  run classifierDeathKeepsSubscriptionsTest =
    initManaged
      .then(subscribe(0, 0))
      .then(publish(0)).expect(outcome.deliveries == Set((0, 0)))
      .then(stopClassifier(0)).expect(invariant)
      .then(publish(0)).expect(outcome.deliveries == Set((0, 0)) and invariant)
      .then(subscribe(0, 0)).expect(not(outcome.changed) and invariant)

  run subscriberDeathRemovesSubscriptionsTest =
    initManaged
      .then(subscribe(0, 0))
      .then(subscribe(0, 1))
      .then(subscribe(1, 0))
      .then(stopSubscriber(0)).expect(bus.watched == Set(1) and invariant)
      .then(publish(0)).expect(outcome.deliveries == Set((0, 1)) and outcome.deadLetters == Set() and invariant)
      .then(unsubscribe(0, 0)).expect(not(outcome.changed) and invariant)
      .then(unsubscribe(0, 1)).expect(not(outcome.changed) and invariant)
      .then(subscribe(0, 1)).expect(outcome.changed and invariant)
      .then(unsubscribe(0, 1)).expect(not(outcome.changed) and invariant)

  run partialUnsubscribeEndsWatchTest =
    initManaged
      .then(subscribe(0, 0))
      .then(subscribe(0, 1))
      .then(unsubscribe(0, 0)).expect(bus.watched == Set() and invariant)
      .then(stopSubscriber(0)).expect(invariant)
      .then(publish(1)).expect(outcome.deadLetters == Set((1, 0)) and invariant)
      .then(subscribe(0, 1)).expect(not(outcome.changed) and invariant)
      .then(unsubscribe(0, 1)).expect(outcome.changed and invariant)

  // Negative control (EARS-ES-032): duplicate subscribe returning `true` violates `replyMatchesPreviousPair`.
  run bugDuplicateSubscribeReturnsTrueTest =
    initLookup
      .then(subscribe(0, 0)).expect(outcome.changed and invariant)
      .then(bugSubscribeReturnsTrue(0, 0)).expect(outcome.changed and not(replyMatchesPreviousPair) and not(invariant))

  // Negative control (EARS-ES-032): missing unsubscribe returning `true` violates `replyMatchesPreviousPair`.
  run bugMissingUnsubscribeReturnsTrueTest =
    initLookup
      .then(bugUnsubscribeReturnsTrue(0, 0)).expect(outcome.changed and not(replyMatchesPreviousPair) and not(invariant))

  // Negative control (EARS-ES-033): publish dropping a matching live delivery violates `deliveryMatchesPairs`.
  run bugPublishDropsDeliveryTest =
    initLookup
      .then(subscribe(0, 0)).expect(outcome.changed and invariant)
      .then(bugPublishDropsDelivery(0)).expect(outcome.deliveries == Set() and not(deliveryMatchesPairs) and not(invariant))
}
