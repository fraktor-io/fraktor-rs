// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
//
// The forwarder behind the typed event stream (#431), from Pekko v2.0.0:
// - actor-typed internal/adapter/EventStreamAdapter.scala:38,41,44: `Publish`,
//   `Subscribe` and `Unsubscribe` go to the classic stream's `publish`,
//   `subscribe(subscriber, topic)` and `unsubscribe(subscriber)`.
// - event/EventStream.scala:46: a subscriber of a class receives every event
//   of that class or of a subclass, once per publication.
//
// A typed actor accepts only what its typed references send, so the port
// subscribes one bridge per typed subscriber to the kernel stream, for the
// subscriber's lifetime. The model keeps what the adapter and the bridges
// hold: whether a subscriber has a bridge, the bridge's mailbox (the
// subscriptions the adapter adds, the events the stream delivers, the
// clearing on `Unsubscribe`), the topics a bridge has taken in, and what each
// subscriber received. One bridge keeps one order: an event published before
// an `Unsubscribe` still reaches the subscriber, ahead of anything published
// after a later `Subscribe`.
//
// `subscribe`, `unsubscribe` and `publish` model `EventStreamAdapter`, and
// `bridgeStep` models `EventStreamBridge::receive`
// (crates/fraktor-actor-typed/src/eventstream/). Class 1 is a subclass of
// class 0, as a declared link makes it.
// The fixture's mutants clear a bridge ahead of its queued events, hand a
// subscription to the bridge outside its mailbox, or deliver one event once
// per matching subscription; each breaks `invariant`.
module typed_event_stream_forwarder {
  type Item =
    | Add(int)
    | Deliver(int)
    | Clear

  pure val Subscribers: Set[int] = Set(0, 1)
  pure val Classes: Set[int] = Set(0, 1)

  // Whether an event of class `event` reaches the subscribers of `topic`.
  pure def reaches(event: int, topic: int): bool = event == topic or (event == 1 and topic == 0)

  // An event reaches its subscriber once, however many of its topics match.
  pure def copies(matching: int): int = if (matching > 0) 1 else 0

  // With two classes, at most two topics of a bridge match one event.
  pure def repeat(event: int, n: int): List[int] = if (n >= 2) [event, event] else if (n == 1) [event] else []

  // The adapter's bridge per subscriber: whether it exists, its mailbox, its kernel topics, and the topics it has taken in.
  var bridged: int -> bool
  var mailbox: int -> List[Item]
  var kernelTopics: int -> Set[int]
  var takenTopics: int -> Set[int]
  // What each subscriber should receive, in order, and what it received.
  var owed: int -> List[int]
  var received: int -> List[int]

  action init = all {
    bridged' = Subscribers.mapBy(_ => false),
    mailbox' = Subscribers.mapBy(_ => []),
    kernelTopics' = Subscribers.mapBy(_ => Set()),
    takenTopics' = Subscribers.mapBy(_ => Set()),
    owed' = Subscribers.mapBy(_ => []),
    received' = Subscribers.mapBy(_ => []),
  }

  // The subscription reaches the bridge through its mailbox, before the
  // kernel delivers any later event to it.
  action subscribe(s: int, topic: int): bool = all {
    mailbox' = mailbox.set(s, mailbox.get(s).append(Add(topic))),
    takenTopics' = takenTopics,
    bridged' = bridged.set(s, true),
    kernelTopics' = kernelTopics.set(s, kernelTopics.get(s).union(Set(topic))),
    owed' = owed,
    received' = received,
  }

  // The kernel subscriptions end at once; the bridge clears its topics after what is queued.
  action unsubscribe(s: int): bool = all {
    bridged.get(s),
    mailbox' = mailbox.set(s, mailbox.get(s).append(Clear)),
    bridged' = bridged,
    kernelTopics' = kernelTopics.set(s, Set()),
    takenTopics' = takenTopics,
    owed' = owed,
    received' = received,
  }

  // The kernel queues the event once to each bridge with a reaching topic.
  action publish(event: int): bool = {
    val reached = Subscribers.filter(s => kernelTopics.get(s).exists(t => reaches(event, t)))
    all {
      mailbox' = Subscribers.mapBy(s => if (reached.contains(s)) mailbox.get(s).append(Deliver(event)) else mailbox.get(s)),
      owed' = Subscribers.mapBy(s => if (reached.contains(s)) owed.get(s).append(event) else owed.get(s)),
      bridged' = bridged,
      kernelTopics' = kernelTopics,
      takenTopics' = takenTopics,
      received' = received,
    }
  }

  // The bridge of `s` takes the head of its mailbox.
  action take(s: int): bool = all {
    val queued = mailbox.get(s).head()
    val rest = mailbox.get(s).tail()
    match queued {
      | Add(topic) => all {
          takenTopics' = takenTopics.set(s, takenTopics.get(s).union(Set(topic))),
          mailbox' = mailbox.set(s, rest),
          received' = received,
        }
      | Deliver(event) => all {
          takenTopics' = takenTopics,
          mailbox' = mailbox.set(s, rest),
          received' = received.set(s, received.get(s).concat(repeat(event, copies(takenTopics.get(s).filter(t => reaches(event, t)).size())))),
        }
      | Clear => all {
          takenTopics' = takenTopics.set(s, Set()),
          mailbox' = mailbox.set(s, rest),
          received' = received,
        }
    },
    bridged' = bridged,
    kernelTopics' = kernelTopics,
    owed' = owed,
  }

  // The bridge of `s` takes the head of its mailbox, or waits when it is empty.
  action bridgeStep(s: int): bool =
    if (mailbox.get(s).length() == 0) all {
      mailbox' = mailbox,
      takenTopics' = takenTopics,
      received' = received,
      bridged' = bridged,
      kernelTopics' = kernelTopics,
      owed' = owed,
    } else take(s)

  action step = any {
    nondet s = Subscribers.oneOf()
    nondet c = Classes.oneOf()
    any { subscribe(s, c), unsubscribe(s), publish(c), bridgeStep(s) },
  }

  // What a subscriber received is a prefix of what it is owed: in order, once, and nothing else.
  val receivedIsOwedPrefix: bool =
    Subscribers.forall(s => received.get(s).length() <= owed.get(s).length()
      and received.get(s).indices().forall(i => received.get(s)[i] == owed.get(s)[i]))

  // Once a bridge has emptied its mailbox, its subscriber received everything it is owed.
  val drainedDelivered: bool =
    Subscribers.forall(s => mailbox.get(s).length() == 0 implies received.get(s) == owed.get(s))

  val invariant: bool = receivedIsOwedPrefix and drainedDelivered

  run subscribeAndPublishTest =
    init
      .then(subscribe(0, 0))
      .then(publish(0))
      .then(publish(1))
      .then(bridgeStep(0))
      .then(bridgeStep(0))
      .then(bridgeStep(0))
      .expect(invariant and received.get(0) == [0, 1])

  run overlappingTopicsTest =
    init
      .then(subscribe(0, 0))
      .then(subscribe(0, 1))
      .then(publish(1))
      .then(bridgeStep(0))
      .then(bridgeStep(0))
      .then(bridgeStep(0))
      .expect(invariant and received.get(0) == [1])

  run unsubscribeKeepsQueuedTest =
    init
      .then(subscribe(0, 0))
      .then(subscribe(1, 1))
      .then(publish(1))
      .then(unsubscribe(0))
      .then(publish(1))
      .then(bridgeStep(0))
      .then(bridgeStep(0))
      .then(bridgeStep(0))
      .then(bridgeStep(1))
      .then(bridgeStep(1))
      .then(bridgeStep(1))
      .expect(invariant and received.get(0) == [1] and received.get(1) == [1, 1])

  run resubscribeKeepsOrderTest =
    init
      .then(subscribe(0, 0))
      .then(publish(0))
      .then(unsubscribe(0))
      .then(subscribe(0, 0))
      .then(publish(1))
      .then(bridgeStep(0))
      .then(bridgeStep(0))
      .then(bridgeStep(0))
      .then(bridgeStep(0))
      .then(bridgeStep(0))
      .expect(invariant and received.get(0) == [0, 1])
}
