// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// Local typed PubSub `Topic` subscription, publish, unsubscribe, subscriber
// termination cleanup, receptionist registration/deregistration, and empty-topic
// `Dropped` event publication (#432), modeling Pekko v2.0.0:
// - `actor-typed/src/main/scala/org/apache/pekko/actor/typed/pubsub/Topic.scala`
// - `actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/pubsub/TopicImpl.scala`
//
// Scope & check size: one local `Topic` instance with up to 2 subscribers
// (`"sub1"`, `"sub2"`), bounded by `max_steps` in
// `quint-verify/local_pubsub_topic.json`.
module local_pubsub_topic {
  pure val Subscribers = Set("sub1", "sub2")
  pure val MaxPublishes = 5

  var localSubscribers: Set[str]
  var registered: bool
  var topicInstances: int
  var deliveredSub1: int
  var deliveredSub2: int
  var droppedCount: int
  var publishCount: int

  action init = all {
    localSubscribers' = Set(),
    registered' = false,
    topicInstances' = 0,
    deliveredSub1' = 0,
    deliveredSub2' = 0,
    droppedCount' = 0,
    publishCount' = 0,
  }

  action subscribe(sub: str): bool = all {
    sub.in(Subscribers),
    val nextSubs = localSubscribers.union(Set(sub))
    all {
      localSubscribers' = nextSubs,
      registered' = true,
      topicInstances' = 1,
      deliveredSub1' = deliveredSub1,
      deliveredSub2' = deliveredSub2,
      droppedCount' = droppedCount,
      publishCount' = publishCount,
    },
  }

  action unsubscribe(sub: str): bool = all {
    sub.in(Subscribers),
    val nextSubs = localSubscribers.exclude(Set(sub))
    val nextReg = nextSubs.size() > 0
    all {
      localSubscribers' = nextSubs,
      registered' = nextReg,
      topicInstances' = if (nextReg) 1 else 0,
      deliveredSub1' = deliveredSub1,
      deliveredSub2' = deliveredSub2,
      droppedCount' = droppedCount,
      publishCount' = publishCount,
    },
  }

  action terminateSubscriber(sub: str): bool = all {
    sub.in(localSubscribers),
    val nextSubs = localSubscribers.exclude(Set(sub))
    val nextReg = nextSubs.size() > 0
    all {
      localSubscribers' = nextSubs,
      registered' = nextReg,
      topicInstances' = if (nextReg) 1 else 0,
      deliveredSub1' = deliveredSub1,
      deliveredSub2' = deliveredSub2,
      droppedCount' = droppedCount,
      publishCount' = publishCount,
    },
  }

  action publish: bool = all {
    publishCount < MaxPublishes,
    val isEmpty = topicInstances == 0 and localSubscribers.size() == 0
    all {
      localSubscribers' = localSubscribers,
      registered' = registered,
      topicInstances' = topicInstances,
      deliveredSub1' = if (not(isEmpty) and "sub1".in(localSubscribers)) deliveredSub1 + 1 else deliveredSub1,
      deliveredSub2' = if (not(isEmpty) and "sub2".in(localSubscribers)) deliveredSub2 + 1 else deliveredSub2,
      droppedCount' = if (isEmpty) droppedCount + 1 else droppedCount,
      publishCount' = publishCount + 1,
    },
  }

  action step = any {
    nondet sub = Subscribers.oneOf()
    subscribe(sub),
    nondet sub = Subscribers.oneOf()
    unsubscribe(sub),
    nondet sub = localSubscribers.oneOf()
    terminateSubscriber(sub),
    publish,
  }

  // Invariants
  val registeredMatchesSubscribers =
    registered == (localSubscribers.size() > 0)

  val topicInstancesMatchesRegistered =
    topicInstances == (if (registered) 1 else 0)

  val countsNonNegative =
    deliveredSub1 >= 0 and deliveredSub2 >= 0 and droppedCount >= 0 and publishCount >= 0

  val invariant = all {
    registeredMatchesSubscribers,
    topicInstancesMatchesRegistered,
    countsNonNegative,
  }

  // Named runs for 1:1 MBT fixtures
  run subscribePublishUnsubscribeTest =
    init
      .then(subscribe("sub1"))
      .then(subscribe("sub2"))
      .then(publish)
      .then(unsubscribe("sub1"))
      .then(publish)
      .then(unsubscribe("sub2"))
      .then(publish)
      .expect(
        localSubscribers == Set() and
        not(registered) and
        topicInstances == 0 and
        deliveredSub1 == 1 and
        deliveredSub2 == 2 and
        droppedCount == 1
      )

  run subscriberTerminationCleansUpAndDeregistersTest =
    init
      .then(subscribe("sub1"))
      .then(publish)
      .then(terminateSubscriber("sub1"))
      .then(publish)
      .expect(
        localSubscribers == Set() and
        not(registered) and
        topicInstances == 0 and
        deliveredSub1 == 1 and
        deliveredSub2 == 0 and
        droppedCount == 1
      )

  run duplicateSubscribeIsIdempotentTest =
    init
      .then(subscribe("sub1"))
      .then(subscribe("sub1"))
      .then(publish)
      .expect(
        localSubscribers == Set("sub1") and
        registered and
        topicInstances == 1 and
        deliveredSub1 == 1 and
        deliveredSub2 == 0 and
        droppedCount == 0
      )
}
