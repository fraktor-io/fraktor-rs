// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
//
// actor_event_bus_order: the order in which an actor event bus delivers an
// event to the subscribers of its classifier (Issue #1554, Pekko v2.0.0
// event/EventBus.scala:279-300 and :395-400).
//
// `ManagedActorClassification` keeps a `Map[ActorRef, TreeSet[ActorRef]]` from
// each classifier actor to its subscribers. `subscribe` adds the subscriber to
// the classifier's set, `unsubscribe` removes it, and `publish` sends the
// event to the set with `refs.foreach { _ ! event }`, so the subscribers
// receive it in the order of `ActorRef.compareTo` (actor/ActorRef.scala:127-131),
// whatever the order of the subscriptions. A pair the set already holds is not
// added twice, and the sets of two classifiers do not affect each other.
//
// Each subscriber is named by its rank under `ActorRef.compareTo`.
//
// The delivery of one event to classifier `c` is kept as its recipients
// (`members` holds `(c, s)`) and the pairs it delivers in order (`before`
// holds `(c, x, y)` when `x` receives before `y`). A delivery that reaches
// each subscriber once is a strict total order on its recipients, and that
// order is exactly the set of such pairs, so the two variables say the same
// as the list of the delivery. The invariant that every pair runs up the
// rank says that the whole delivery is in rank order. The relation is kept
// instead of lists because Apalache checks sets of tuples much faster than
// the `select` and `concat` of lists (see listeners_order.qnt).
//
// Broken shape before #1554: the bus kept the pairs in a list in subscription
// order and `publish` delivered in that order.
//
// A subscriber the bus watches can stop (Issue #1596). The unsubscriber then
// calls `unsubscribe(actor)` (event/ActorClassificationUnsubscriber.scala:69-75),
// and `dissociate(actor)` (event/EventBus.scala:332-364) removes the actor on
// both sides: `dissociateAsMonitored` drops the whole set of the actor as a
// classifier, and `dissociateAsMonitor` drops the actor from every set. A
// subscriber that had already stopped when it subscribes is dissociated at
// once, the same way. Dropping the classifier's set sends no `Unregister`, so
// its subscribers stay watched. A classifier that is not a subscriber is not
// watched, so its stop changes nothing. Classifier 2 is the actor of
// subscriber 3 (`SAME_ACTOR`), so subscriber 3's stop reaches both sides.
// `watched` follows the original (Issue #1641): every new pair registers the
// subscriber and every pair `unsubscribe` removes unregisters it, whatever
// pairs it still holds (event/EventBus.scala:366-383 and :419-430,
// event/ActorClassificationUnsubscriber.scala:44-61), so only processed messages
// change the watch. A subscriber that stops while not watched keeps its pairs, as
// the original does after a partial `unsubscribe`.
//
// Broken shape before #1641: the bus stopped watching only when the last pair
// of the subscriber went, so a subscriber that stopped after a partial
// `unsubscribe` was dissociated.
//
// Broken shape before #1596: the bus dropped only the pairs that name the
// stopped actor as a subscriber and kept its set as a classifier.
//
// `publish` runs `refs.foreach { _ ! event }` in the bus, which is no actor,
// so each subscriber receives the event from `Actor.noSender`
// (event/EventBus.scala:395-398, Issue #1810). `lastSenders` holds, for the
// last `publish`, each running subscriber it reached with the sender it
// carried. A stopped subscriber the set still holds gets the event as a dead
// letter.
//
// Broken shape before #1810: each subscriber received the event from itself.
//
// 1-arg `unsubscribe(subscriber)` (Issue #1854, Pekko v2.0.0
// event/EventBus.scala:332-364 and :412-414, EventBusSpec.scala:157) calls
// `dissociate(subscriber)`: it drops `subscriber` from every classifier's set
// and drops its set as a classifier when it is one. Removing a classifier
// consumes a sequence number without sending a message. The unsubscriber
// stashes all later Register and Unregister messages (EventBus.scala:293-295,
// ActorClassificationUnsubscriber.scala:35-64).
//
// Broken shapes of #1854: leaving `subscriber` in one classifier breaks
// `dissociatedOnBothSides`, and retaining the watch after processing
// Unregister breaks `unsubscribeUnwatches`.
//
// When Debug logging is enabled (Issue #109, Pekko v2.0.0
// event/ActorClassificationUnsubscriber.scala:55-61, EventBusSpec.scala:265-275),
// processing `Unregister` emits an `unregistered watch` Debug log immediately
// for each processed pair removal, including a partial `unsubscribe` that
// leaves other subscriptions active. `lastUnregisterDebug` records the
// subscribers for which that Debug log was emitted in the last step (also
// emitted on termination when the unsubscriber processes Unregister).
//
// Broken shape of #109: deferring the `unregistered watch` Debug log until the
// last subscription of `s` is removed breaks `unsubscribeEmitsUnregisterDebug`.
module actor_event_bus_order {
  pure val CLASSIFIERS = Set(1, 2)
  pure val SUBSCRIBERS = Set(0, 1, 2, 3)
  // `(c, s)`: classifier `c` is the actor of subscriber `s`.
  pure val SAME_ACTOR = Set((2, 3))

  var members: Set[(int, int)]
  var before: Set[(int, int, int)]
  var stopped: Set[int]
  // Removing the last pair leaves the classifier key (EventBus.scala:289-290).
  var classifierKeys: Set[int]
  // Once dissociation skips a sequence number, no later message can fill it.
  var sequenceBlocked: bool
  var watched: Set[int]
  var lastDissociated: Set[int]
  // Subscribers whose Unregister was processed, excluding stashed messages.
  var lastUnsubscribed: Set[int]
  var lastUnregisterDebug: Set[int]
  var lastSenders: Set[(int, str)]
  var lastSubscribeAccepted: bool
  var lastSubscribeWhileSelfSubscribed: bool
  var lastAction: str

  pure def recipients(m: Set[(int, int)], c: int): Set[int] = m.filter(p => p._1 == c).map(p => p._2)

  pure def classifiersOf(s: int): Set[int] = SAME_ACTOR.filter(p => p._2 == s).map(p => p._1)

  // `monitors.contains(monitored)` in `ManagedActorClassification.associate`
  // (`event/EventBus.scala:319-320`): a classifier that has subscribed to
  // itself refuses further subscriptions until it unsubscribes itself.
  pure def selfSubscribed(m: Set[(int, int)], c: int): bool =
    SAME_ACTOR.exists(p => p._1 == c and m.contains((c, p._2)))

  // `dissociate(actor)`: both sides.
  pure def dissociateMembers(m: Set[(int, int)], s: int): Set[(int, int)] =
    m.filter(p => p._2 != s and not(classifiersOf(s).contains(p._1)))

  pure def dissociateBefore(b: Set[(int, int, int)], s: int): Set[(int, int, int)] =
    b.filter(p => p._2 != s and p._3 != s and not(classifiersOf(s).contains(p._1)))

  action init = all {
    members' = Set(),
    before' = Set(),
    stopped' = Set(),
    classifierKeys' = Set(),
    sequenceBlocked' = false,
    watched' = Set(),
    lastDissociated' = Set(),
    lastUnsubscribed' = Set(),
    lastUnregisterDebug' = Set(),
    lastSenders' = Set(),
    lastSubscribeAccepted' = false,
    lastSubscribeWhileSelfSubscribed' = false,
    lastAction' = "init",
  }

  pure def ordered(m: Set[(int, int)], b: Set[(int, int, int)], s: int, c: int): Set[(int, int, int)] =
    if (m.contains((c, s))) b
    else
      val held = recipients(m, c)
      b.union(held.filter(x => x < s).map(x => (c, x, s))).union(held.filter(x => x > s).map(x => (c, s, x)))

  // Removing a classifier advances the mapping sequence without a message.
  // Even an empty classifier key consumes a number (EventBus.scala:288-295).
  def blocksSequence(s: int, knownClassifiers: Set[int]): bool =
    sequenceBlocked or classifiersOf(s).exists(c => knownClassifiers.contains(c))

  // `subscribe(s, c)`: the classifier's TreeSet keeps `s` at its place. A
  // stopped subscriber is dissociated when the new Register is processed;
  // a pair the table holds or a classifier subscribed to itself answers
  // `false` and registers nothing (`event/EventBus.scala:319-320`).
  action subscribeWith(s: int, c: int, allowSelfSubscribed: bool, label: str): bool = all {
    val alreadySelfSubscribed = selfSubscribed(members, c)
    if (members.contains((c, s)) or (not(allowSelfSubscribed) and alreadySelfSubscribed)) all {
      members' = members,
      classifierKeys' = classifierKeys,
      sequenceBlocked' = sequenceBlocked,
      before' = before,
      watched' = watched,
      lastDissociated' = Set(),
      lastUnregisterDebug' = Set(),
      lastSubscribeAccepted' = false,
      lastSubscribeWhileSelfSubscribed' = false,
    } else if (stopped.contains(s) and not(sequenceBlocked)) all {
      members' = dissociateMembers(members, s),
      classifierKeys' = classifierKeys.union(Set(c)).exclude(classifiersOf(s)),
      sequenceBlocked' = blocksSequence(s, classifierKeys.union(Set(c))),
      before' = dissociateBefore(before, s),
      watched' = watched,
      lastDissociated' = Set(s),
      lastUnregisterDebug' = if (blocksSequence(s, classifierKeys.union(Set(c)))) Set() else Set(s),
      lastSubscribeAccepted' = true,
      lastSubscribeWhileSelfSubscribed' = alreadySelfSubscribed,
    } else all {
      members' = members.union(Set((c, s))),
      classifierKeys' = classifierKeys.union(Set(c)),
      sequenceBlocked' = sequenceBlocked,
      before' = ordered(members, before, s, c),
      watched' = if (sequenceBlocked) watched else watched.union(Set(s)),
      lastDissociated' = Set(),
      lastUnregisterDebug' = Set(),
      lastSubscribeAccepted' = true,
      lastSubscribeWhileSelfSubscribed' = alreadySelfSubscribed,
    },
    stopped' = stopped,
    lastUnsubscribed' = Set(),
    lastSenders' = Set(),
    lastAction' = label,
  }

  action subscribe(s: int, c: int): bool = subscribeWith(s, c, false, "subscribe")

  // Negative control of #2523: allow subscribing to a classifier that is
  // already subscribed to itself.
  action bugSubscribeSelfSubscribed(s: int, c: int): bool =
    subscribeWith(s, c, true, "bugSubscribeSelfSubscribed")

  // `unsubscribe(s, c)`: the classifier's TreeSet drops `s`, if present.
  // A processed Unregister unwatches `s` and emits the `unregistered watch` Debug log
  // whatever pairs `s` still holds.
  action unsubscribeWith(s: int, c: int, lastOnlyWatch: bool, lastOnlyDebug: bool, label: str): bool = all {
    val rest = members.exclude(Set((c, s)))
    val processed = members.contains((c, s)) and not(sequenceBlocked)
    val isLast = rest.forall(p => p._2 != s)
    val unwatches = processed and (not(lastOnlyWatch) or isLast)
    val emitsDebug = processed and (not(lastOnlyDebug) or isLast)
    all {
      members' = rest,
      watched' = if (unwatches) watched.exclude(Set(s)) else watched,
      lastUnsubscribed' = if (processed) Set(s) else Set(),
      lastUnregisterDebug' = if (emitsDebug) Set(s) else Set(),
    },
    classifierKeys' = classifierKeys,
    sequenceBlocked' = sequenceBlocked,
    before' = before.filter(p => not(p._1 == c and (p._2 == s or p._3 == s))),
    stopped' = stopped,
    lastDissociated' = Set(),
    lastSenders' = Set(),
    lastSubscribeAccepted' = false,
    lastSubscribeWhileSelfSubscribed' = false,
    lastAction' = label,
  }

  action unsubscribe(s: int, c: int): bool = unsubscribeWith(s, c, false, false, "unsubscribe")

  // The broken shape of #1641: only the last pair of `s` unwatches it.
  action bugUnsubscribeKeepsWatch(s: int, c: int): bool =
    unsubscribeWith(s, c, true, false, "bugUnsubscribeKeepsWatch")

  // Negative control of #109: defer the `unregistered watch` Debug log until
  // the last subscription of `s` is removed.
  action bugUnsubscribeDefersDebug(s: int, c: int): bool =
    unsubscribeWith(s, c, false, true, "bugUnsubscribeDefersDebug")

  // Classifier removal comes first, so even Unregister messages from the
  // same dissociation are stashed if that removal consumed a sequence number.
  def unregisteredByDissociation(s: int): Set[int] =
    if (not(blocksSequence(s, classifierKeys)) and members.exists(p => p._2 == s)) Set(s) else Set()

  // 1-arg `unsubscribe(subscriber)` (Issue #1854, Pekko v2.0.0
  // event/EventBus.scala:332-364 and :412-414): dissociates `s` from every
  // classifier (and as a classifier) and unwatches it on Unregister.
  action unsubscribeAll(s: int): bool = all {
    members' = dissociateMembers(members, s),
    before' = dissociateBefore(before, s),
    classifierKeys' = classifierKeys.exclude(classifiersOf(s)),
    sequenceBlocked' = blocksSequence(s, classifierKeys),
    stopped' = stopped,
    watched' = watched.exclude(unregisteredByDissociation(s)),
    lastDissociated' = Set(s),
    lastUnsubscribed' = unregisteredByDissociation(s),
    lastUnregisterDebug' = unregisteredByDissociation(s),
    lastSenders' = Set(),
    lastSubscribeAccepted' = false,
    lastSubscribeWhileSelfSubscribed' = false,
    lastAction' = "unsubscribeAll",
  }

  // Negative control of #1854: 1-arg `unsubscribe(s)` leaves `s` in `keepC`.
  action bugUnsubscribeAllKeepsClassifier(s: int, keepC: int): bool = all {
    members' = members.filter(p => p._2 != s or p._1 == keepC),
    before' = before.filter(p => (p._2 != s and p._3 != s) or p._1 == keepC),
    classifierKeys' = classifierKeys.exclude(classifiersOf(s)),
    sequenceBlocked' = blocksSequence(s, classifierKeys),
    stopped' = stopped,
    watched' = watched.exclude(unregisteredByDissociation(s)),
    lastDissociated' = Set(s),
    lastUnsubscribed' = unregisteredByDissociation(s),
    lastUnregisterDebug' = unregisteredByDissociation(s),
    lastSenders' = Set(),
    lastSubscribeAccepted' = false,
    lastSubscribeWhileSelfSubscribed' = false,
    lastAction' = "bugUnsubscribeAllKeepsClassifier",
  }

  // Negative control of #1854: 1-arg `unsubscribe(s)` drops pairs but keeps `s` watched.
  action bugUnsubscribeAllKeepsWatch(s: int): bool = all {
    members' = dissociateMembers(members, s),
    before' = dissociateBefore(before, s),
    classifierKeys' = classifierKeys.exclude(classifiersOf(s)),
    sequenceBlocked' = blocksSequence(s, classifierKeys),
    stopped' = stopped,
    watched' = watched,
    lastDissociated' = Set(s),
    lastUnsubscribed' = unregisteredByDissociation(s),
    lastUnregisterDebug' = unregisteredByDissociation(s),
    lastSenders' = Set(),
    lastSubscribeAccepted' = false,
    lastSubscribeWhileSelfSubscribed' = false,
    lastAction' = "bugUnsubscribeAllKeepsWatch",
  }

  // `stop(s)`: a watched subscriber is dissociated on both sides; one that is
  // not watched leaves the table as it is.
  // Terminated calls the same one-argument unsubscribe as explicit removal
  // (ActorClassificationUnsubscriber.scala:66-72). Death ends the watch even
  // if the classifier removal prevents processing the ensuing Unregister.
  action stopWith(s: int, bothSides: bool, label: str): bool = all {
    not(stopped.contains(s)),
    classifierKeys' = if (watched.contains(s) and bothSides) classifierKeys.exclude(classifiersOf(s)) else classifierKeys,
    sequenceBlocked' = if (watched.contains(s)) blocksSequence(s, classifierKeys) else sequenceBlocked,
    stopped' = stopped.union(Set(s)),
    if (watched.contains(s)) all {
      members' = if (bothSides) dissociateMembers(members, s) else members.filter(p => p._2 != s),
      before' = if (bothSides) dissociateBefore(before, s) else before.filter(p => p._2 != s and p._3 != s),
      watched' = watched.exclude(Set(s)),
      lastDissociated' = Set(s),
      lastUnregisterDebug' = unregisteredByDissociation(s),
    } else all {
      members' = members,
      before' = before,
      watched' = watched,
      lastDissociated' = Set(),
      lastUnregisterDebug' = Set(),
    },
    lastUnsubscribed' = Set(),
    lastSenders' = Set(),
    lastSubscribeAccepted' = false,
    lastSubscribeWhileSelfSubscribed' = false,
    lastAction' = label,
  }

  action stop(s: int): bool = stopWith(s, true, "stop")

  // The broken shape of #1596: only the pairs that name `s` as a subscriber go.
  action bugStopKeepsClassifier(s: int): bool = stopWith(s, false, "bugStopKeepsClassifier")

  // The broken shape: a new pair goes to the end of the classifier's delivery.
  action bugSubscribe(s: int, c: int): bool = all {
    not(stopped.contains(s)),
    not(selfSubscribed(members, c)),
    members' = members.union(Set((c, s))),
    before' = if (members.contains((c, s))) before else before.union(recipients(members, c).map(x => (c, x, s))),
    classifierKeys' = classifierKeys.union(Set(c)),
    sequenceBlocked' = sequenceBlocked,
    watched' = if (sequenceBlocked) watched else watched.union(Set(s)),
    stopped' = stopped,
    lastDissociated' = Set(),
    lastUnsubscribed' = Set(),
    lastUnregisterDebug' = Set(),
    lastSenders' = Set(),
    lastSubscribeAccepted' = not(members.contains((c, s))),
    lastSubscribeWhileSelfSubscribed' = false,
    lastAction' = "bugSubscribe",
  }

  // `publish(event)` to classifier `c`: the running subscribers receive it
  // from `sender`.
  action publishFrom(c: int, sender: str, label: str): bool = all {
    members' = members,
    classifierKeys' = classifierKeys,
    sequenceBlocked' = sequenceBlocked,
    before' = before,
    stopped' = stopped,
    watched' = watched,
    lastDissociated' = Set(),
    lastUnsubscribed' = Set(),
    lastUnregisterDebug' = Set(),
    lastSenders' = recipients(members, c).filter(s => not(stopped.contains(s))).map(s => (s, sender)),
    lastSubscribeAccepted' = false,
    lastSubscribeWhileSelfSubscribed' = false,
    lastAction' = label,
  }

  action publish(c: int): bool = publishFrom(c, "noSender", "publish")

  // The broken shape of #1810: the subscriber is the sender of its event.
  action bugPublishFromSubscriber(c: int): bool = publishFrom(c, "subscriber", "bugPublishFromSubscriber")

  action step = {
    nondet s = SUBSCRIBERS.oneOf()
    nondet c = CLASSIFIERS.oneOf()
    any { subscribe(s, c), unsubscribe(s, c), unsubscribeAll(s), stop(s), publish(c) }
  }

  action stepBugUnsubscribeAllKeepsClassifier = {
    nondet s = SUBSCRIBERS.oneOf()
    nondet c = CLASSIFIERS.oneOf()
    any { subscribe(s, c), bugUnsubscribeAllKeepsClassifier(s, c) }
  }

  action stepBugPublishFromSubscriber = {
    nondet s = SUBSCRIBERS.oneOf()
    nondet c = CLASSIFIERS.oneOf()
    any { subscribe(s, c), bugPublishFromSubscriber(c) }
  }

  action stepBugSubscriptionOrder = {
    nondet s = SUBSCRIBERS.oneOf()
    nondet c = CLASSIFIERS.oneOf()
    any { bugSubscribe(s, c), unsubscribe(s, c) }
  }

  action stepBugUnsubscribeKeepsWatch = {
    nondet s = SUBSCRIBERS.oneOf()
    nondet c = CLASSIFIERS.oneOf()
    any { subscribe(s, c), bugUnsubscribeKeepsWatch(s, c), stop(s) }
  }

  action stepBugUnsubscribeDefersDebug = {
    nondet s = SUBSCRIBERS.oneOf()
    nondet c = CLASSIFIERS.oneOf()
    any { subscribe(s, c), bugUnsubscribeDefersDebug(s, c), publish(c) }
  }

  action stepBugStopKeepsClassifier = {
    nondet s = SUBSCRIBERS.oneOf()
    nondet c = CLASSIFIERS.oneOf()
    any { subscribe(s, c), unsubscribe(s, c), bugStopKeepsClassifier(s) }
  }

  action stepBugSubscribeSelfSubscribed = {
    nondet s = SUBSCRIBERS.oneOf()
    nondet c = CLASSIFIERS.oneOf()
    any { bugSubscribeSelfSubscribed(s, c), unsubscribe(s, c) }
  }

  // Each classifier delivers in the order of `ActorRef.compareTo`.
  val publishFollowsTheOrder = before.forall(p => p._2 < p._3)

  // An actor dissociated in the last step is left on neither side.
  val dissociatedOnBothSides =
    lastDissociated.forall(s => members.forall(p => p._2 != s and not(classifiersOf(s).contains(p._1))))

  // Only processed Unregister messages require an unwatch.
  val unsubscribeUnwatches = lastUnsubscribed.forall(s => not(watched.contains(s)))

  // A subscriber whose Unregister was processed in the last step emitted
  // an `unregistered watch` Debug log, even when other subscriptions remain.
  val unsubscribeEmitsUnregisterDebug =
    lastUnsubscribed.forall(s => lastUnregisterDebug.contains(s))
      and (sequenceBlocked implies lastUnregisterDebug == Set())

  // Every subscriber the last `publish` reached got the event from no sender.
  val publishFromNoSender = lastSenders.forall(p => p._2 == "noSender")

  // A classifier subscribed to itself refuses further subscriptions
  // (`event/EventBus.scala:319-320`).
  val selfSubscribedRefusesSubscribe = not(lastSubscribeWhileSelfSubscribed)

  val invariant =
    publishFollowsTheOrder
      and dissociatedOnBothSides
      and unsubscribeUnwatches
      and unsubscribeEmitsUnregisterDebug
      and publishFromNoSender
      and selfSubscribedRefusesSubscribe

  // Reachability witnesses.
  val sawSubscribe = lastAction == "subscribe"
  val sawUnsubscribe = lastAction == "unsubscribe"
  val sawUnsubscribeAll = lastAction == "unsubscribeAll"
  val sawTwoClassifiersInUse = CLASSIFIERS.forall(c => recipients(members, c).size() >= 2)
  val sawStop = lastAction == "stop"
  val sawDissociatedClassifier = lastDissociated.exists(s => classifiersOf(s).size() > 0)
  val sawStoppedSubscriberKept = members.exists(p => stopped.contains(p._2))
  val sawPublish = lastAction == "publish" and lastSenders.size() > 0
  val sawPartialUnsubscribeDebug =
    lastAction == "unsubscribe"
      and lastUnregisterDebug.exists(s => members.exists(p => p._2 == s))

  // Positive scenario: subscriptions against the order are delivered in the
  // order, a second subscription adds nothing, and the two classifiers keep
  // their own sets.
  run publishIsInTheOrderTest =
    init
      .then(subscribe(3, 1))
      .then(subscribe(0, 1))
      .then(subscribe(2, 1))
      .then(subscribe(0, 1))
      .then(subscribe(1, 2))
      .expect(
        members == Set((1, 0), (1, 2), (1, 3), (2, 1))
          and before == Set((1, 0, 2), (1, 0, 3), (1, 2, 3))
          and invariant
      )
      .then(unsubscribe(2, 1))
      .then(subscribe(1, 1))
      .expect(
        members == Set((1, 0), (1, 1), (1, 3), (2, 1))
          and before == Set((1, 0, 1), (1, 0, 3), (1, 1, 3))
          and invariant
      )

  // Negative control: appending delivers in subscription order.
  run bugSubscriptionOrderBreaksTheOrderTest =
    init
      .then(bugSubscribe(3, 1))
      .then(bugSubscribe(0, 1))
      .expect(before == Set((1, 3, 0)) and not(invariant))

  // Subscribing in the order hides the broken shape.
  run bugSubscriptionOrderInOrderIsUnseenTest =
    init
      .then(bugSubscribe(0, 1))
      .then(bugSubscribe(1, 1))
      .expect(before == Set((1, 0, 1)) and invariant)

  // #1596: subscriber 3 is also classifier 2. Its stop drops the pairs to it
  // as a classifier, and the subscriber of classifier 2 stays watched.
  run stoppingASubscriberThatIsAClassifierDropsBothSidesTest =
    init
      .then(subscribe(0, 2))
      .then(subscribe(1, 2))
      .then(subscribe(3, 1))
      .then(subscribe(2, 1))
      .then(stop(3))
      .expect(members == Set((1, 2)) and before == Set() and watched == Set(0, 1, 2)
        and sequenceBlocked and lastUnregisterDebug == Set() and invariant)
      .then(subscribe(0, 2))
      .expect(members == Set((1, 2), (2, 0)) and invariant)

  // A subscriber that is not watched and a classifier that is not a
  // subscriber leave the table as it is when they stop.
  run stoppingAnUnwatchedActorKeepsTheTableTest =
    init
      .then(subscribe(0, 2))
      .then(stop(3))
      .expect(members == Set((2, 0)) and lastDissociated == Set() and invariant)

  // A subscriber that subscribes after its stop is dissociated at once, on
  // both sides.
  run subscribingAfterTheStopDissociatesTest =
    init
      .then(subscribe(0, 2))
      .then(stop(3))
      .then(subscribe(3, 1))
      .expect(members == Set() and lastDissociated == Set(3) and sequenceBlocked and lastUnregisterDebug == Set() and invariant)
      .then(subscribe(1, 1))
      .expect(members == Set((1, 1)) and watched == Set(0) and invariant)

  run terminationSequenceTest =
    init
      .then(subscribe(1, 1))
      .then(stop(1))
      .expect(lastUnregisterDebug == Set(1) and not(sequenceBlocked) and invariant)
      .then(subscribe(0, 2))
      .then(subscribe(3, 1))
      .then(stop(3))
      .expect(lastUnregisterDebug == Set() and sequenceBlocked and invariant)
      .then(subscribe(2, 1))
      .expect(watched == Set(0) and members == Set((1, 2)) and invariant)

  run stoppedSelfSubscriptionBlocksSequenceTest =
    init
      .then(stop(3))
      .then(subscribe(3, 2))
      .expect(sequenceBlocked and members == Set() and lastUnregisterDebug == Set() and invariant)

  // Negative control of #1596: the classifier's set stays.
  run bugStopKeepsClassifierBreaksTheInvariantTest =
    init
      .then(subscribe(0, 2))
      .then(subscribe(3, 1))
      .then(bugStopKeepsClassifier(3))
      .expect(members == Set((2, 0)) and not(dissociatedOnBothSides) and not(invariant))

  // #1641: a partial `unsubscribe` unwatches the subscriber, so its stop keeps
  // the other pair, a second `subscribe` of that pair answers `false`, and
  // `unsubscribe` of it still removes it.
  run partialUnsubscribeUnwatchesTest =
    init
      .then(subscribe(0, 1))
      .then(subscribe(0, 2))
      .then(unsubscribe(0, 1))
      .expect(members == Set((2, 0)) and watched == Set() and invariant)
      .then(stop(0))
      .expect(members == Set((2, 0)) and lastDissociated == Set() and invariant)
      .then(subscribe(0, 2))
      .expect(members == Set((2, 0)) and invariant)
      .then(unsubscribe(0, 2))
      .expect(members == Set() and invariant)

  // Negative control of #1641: the watch stays until the last pair goes.
  run bugUnsubscribeKeepsWatchBreaksTheInvariantTest =
    init
      .then(subscribe(0, 1))
      .then(subscribe(0, 2))
      .then(bugUnsubscribeKeepsWatch(0, 1))
      .expect(watched == Set(0) and not(unsubscribeUnwatches) and not(invariant))

  // #109: a partial `unsubscribe` emits the `unregistered watch` Debug log
  // immediately while keeping delivery to the remaining subscription active.
  run partialUnsubscribeEmitsDebugAndKeepsRemainingDeliveryTest =
    init
      .then(subscribe(0, 1))
      .then(subscribe(0, 2))
      .then(unsubscribe(0, 1))
      .expect(
        members == Set((2, 0))
          and watched == Set()
          and lastUnregisterDebug == Set(0)
          and invariant
      )
      .then(publish(2))
      .expect(lastSenders == Set((0, "noSender")) and lastUnregisterDebug == Set() and invariant)
      .then(unsubscribe(0, 2))
      .expect(members == Set() and lastUnregisterDebug == Set(0) and invariant)

  // Negative control of #109: deferring the `unregistered watch` Debug log
  // until the last subscription is removed breaks the invariant on partial
  // unsubscribe.
  run bugUnsubscribeDefersDebugBreaksTheInvariantTest =
    init
      .then(subscribe(0, 1))
      .then(subscribe(0, 2))
      .then(bugUnsubscribeDefersDebug(0, 1))
      .expect(
        members == Set((2, 0))
          and watched == Set()
          and lastUnregisterDebug == Set()
          and not(unsubscribeEmitsUnregisterDebug)
          and not(invariant)
      )

  // #1810: the subscribers of the classifier receive the event from no sender.
  run publishFromNoSenderTest =
    init
      .then(subscribe(0, 1))
      .then(subscribe(2, 1))
      .then(publish(1))
      .expect(lastSenders == Set((0, "noSender"), (2, "noSender")) and invariant)
      .then(subscribe(1, 2))
      .then(publish(2))
      .expect(lastSenders == Set((1, "noSender")) and invariant)

  // Negative control of #1810: the subscriber as its own sender breaks the invariant.
  run bugPublishFromSubscriberBreaksTheInvariantTest =
    init
      .then(subscribe(0, 1))
      .then(bugPublishFromSubscriber(1))
      .expect(lastSenders == Set((0, "subscriber")) and not(publishFromNoSender) and not(invariant))

  run unsubscribeAllLogsOnlyForOtherClassifiersTest =
    init
      .then(unsubscribeAll(0))
      .expect(lastUnregisterDebug == Set() and invariant)
      .then(subscribe(1, 1))
      .then(unsubscribeAll(1))
      .expect(watched == Set() and lastUnregisterDebug == Set(1) and invariant)

  run removingSelfClassifierStashesLaterMessagesTest =
    init
      .then(subscribe(3, 2))
      .then(unsubscribeAll(3))
      .expect(members == Set() and watched == Set(3) and lastUnregisterDebug == Set() and invariant)
      .then(subscribe(1, 1))
      .expect(members == Set((1, 1)) and watched == Set(3) and invariant)
      .then(unsubscribeAll(1))
      .expect(members == Set() and watched == Set(3) and lastUnregisterDebug == Set() and invariant)

  run removingEmptyClassifierStashesPairUnregisterTest =
    init
      .then(subscribe(0, 2))
      .then(unsubscribe(0, 2))
      .then(subscribe(1, 1))
      .then(unsubscribeAll(3))
      .then(unsubscribe(1, 1))
      .expect(members == Set() and watched == Set(1) and lastUnregisterDebug == Set() and invariant)

  // #1854: 1-arg `unsubscribe(s)` drops `s` from every classifier and unwatches it.
  run unsubscribeAllDropsEveryClassifierAndUnwatchesTest =
    init
      .then(subscribe(0, 1))
      .then(subscribe(0, 2))
      .then(subscribe(2, 1))
      .then(unsubscribeAll(0))
      .expect(
        members == Set((1, 2))
          and before == Set()
          and watched == Set(2)
          and lastDissociated == Set(0)
          and lastUnsubscribed == Set(0)
          and invariant
      )
      .then(stop(0))
      .expect(members == Set((1, 2)) and lastDissociated == Set() and invariant)

  // #1854: when `s` is also a classifier (`SAME_ACTOR`), `unsubscribeAll(s)`
  // drops both sides but leaves watches intact because Unregister is stashed.
  run unsubscribeAllDropsBothSidesWhenSubscriberIsClassifierTest =
    init
      .then(subscribe(0, 2))
      .then(subscribe(3, 1))
      .then(subscribe(2, 1))
      .then(unsubscribeAll(3))
      .expect(
        members == Set((1, 2))
          and before == Set()
          and watched == Set(0, 2, 3)
          and lastDissociated == Set(3)
          and lastUnsubscribed == Set()
          and lastUnregisterDebug == Set()
          and invariant
      )

  // Negative control of #1854: leaving `s` in one classifier breaks the invariant.
  run bugUnsubscribeAllKeepsClassifierBreaksTheInvariantTest =
    init
      .then(subscribe(0, 1))
      .then(subscribe(0, 2))
      .then(bugUnsubscribeAllKeepsClassifier(0, 2))
      .expect(members == Set((2, 0)) and not(dissociatedOnBothSides) and not(invariant))

  // Negative control of #1854: keeping `s` watched after `unsubscribeAll` breaks the invariant.
  run bugUnsubscribeAllKeepsWatchBreaksTheInvariantTest =
    init
      .then(subscribe(0, 1))
      .then(subscribe(0, 2))
      .then(bugUnsubscribeAllKeepsWatch(0))
      .expect(members == Set() and watched == Set(0) and not(unsubscribeUnwatches) and not(invariant))

  // #2523: a classifier subscribed to itself refuses new subscribers while
  // keeping earlier ones, and accepts new subscribers again once it unsubscribes itself.
  run selfSubscribedClassifierRefusesLaterSubscribersTest =
    init
      .then(subscribe(0, 2))
      .then(subscribe(3, 2))
      .expect(lastSubscribeAccepted and members == Set((2, 0), (2, 3)) and invariant)
      .then(subscribe(1, 2))
      .expect(not(lastSubscribeAccepted) and members == Set((2, 0), (2, 3)) and invariant)
      .then(publish(2))
      .expect(lastSenders == Set((0, "noSender"), (3, "noSender")) and invariant)
      .then(unsubscribe(3, 2))
      .then(subscribe(1, 2))
      .expect(lastSubscribeAccepted and members == Set((2, 0), (2, 1)) and invariant)

  // Negative control of #2523: accepting a subscription to a self-subscribed
  // classifier breaks the invariant.
  run bugSubscribeSelfSubscribedBreaksTheInvariantTest =
    init
      .then(subscribe(3, 2))
      .then(bugSubscribeSelfSubscribed(1, 2))
      .expect(
        lastSubscribeAccepted
          and members == Set((2, 1), (2, 3))
          and not(selfSubscribedRefusesSubscribe)
          and not(invariant)
      )
}
