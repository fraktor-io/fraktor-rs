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
  // Flat integer item codes for the bridge mailbox (replaces Add/Deliver/Clear sum type):
  //   0 = Add(0), 1 = Add(1), 2 = Deliver(0), 3 = Deliver(1), 4 = Clear
  pure val ITEM_ADD0 = 0
  pure val ITEM_ADD1 = 1
  pure val ITEM_DELIVER0 = 2
  pure val ITEM_DELIVER1 = 3
  pure val ITEM_CLEAR = 4

  pure def addItem(topic: int): int = if (topic == 0) ITEM_ADD0 else ITEM_ADD1
  pure def deliverItem(event: int): int = if (event == 0) ITEM_DELIVER0 else ITEM_DELIVER1

  // Whether an event of class `event` reaches a subscriber with topic flags (t0, t1).
  // Class 1 is a subclass of class 0, so event 1 matches both topic 0 and topic 1.
  pure def matchCount(event: int, has0: bool, has1: bool): int =
    if (event == 0) (if (has0) 1 else 0)
    else (if (has0) 1 else 0) + (if (has1) 1 else 0)

  pure def reachedBy(event: int, has0: bool, has1: bool): bool =
    if (event == 0) has0 else (has0 or has1)

  // An event reaches its subscriber once, however many of its topics match.
  pure def copies(matching: int): int = if (matching > 0) 1 else 0

  pure def appendCopies(xs: List[int], event: int, n: int): List[int] =
    if (n >= 2) xs.append(event).append(event)
    else if (n == 1) xs.append(event)
    else xs

  // Prefix-matching residual queue: `owed == recv ++ pend` whenever `prefixOk` holds.
  // Checking each delivery against `pend`'s head is mathematically equivalent to
  // `recv` being a prefix of `owed` and `recv == owed` when drained, without quantified
  // `indices().forall` or full-list equality in Apalache SMT.
  pure def matchesPending(pend: List[int], event: int, n: int): bool =
    if (n <= 0) true
    else if (n == 1) pend.length() >= 1 and pend.head() == event
    else pend.length() >= 2 and pend[0] == event and pend[1] == event

  pure def consumePending(pend: List[int], n: int): List[int] =
    if (n <= 0) pend
    else if (n == 1) (if (pend.length() >= 1) pend.tail() else pend)
    else if (pend.length() >= 2) pend.tail().tail()
    else []

  // Flat per-subscriber state for subscribers 0 and 1 (replaces six `int -> ...` maps).
  var bridged0: bool
  var bridged1: bool
  var mb0: List[int]
  var mb1: List[int]
  var k00: bool
  var k01: bool
  var k10: bool
  var k11: bool
  var t00: bool
  var t01: bool
  var t10: bool
  var t11: bool
  var pend0: List[int]
  var pend1: List[int]
  var prefixOk0: bool
  var prefixOk1: bool
  var recv0: List[int]
  var recv1: List[int]

  action init = all {
    bridged0' = false, bridged1' = false,
    mb0' = [], mb1' = [],
    k00' = false, k01' = false, k10' = false, k11' = false,
    t00' = false, t01' = false, t10' = false, t11' = false,
    pend0' = [], pend1' = [],
    prefixOk0' = true, prefixOk1' = true,
    recv0' = [], recv1' = [],
  }

  // The subscription reaches the bridge through its mailbox, before the
  // kernel delivers any later event to it.
  action subscribe(s: int, topic: int): bool = all {
    mb0' = if (s == 0) mb0.append(addItem(topic)) else mb0,
    mb1' = if (s == 1) mb1.append(addItem(topic)) else mb1,
    t00' = t00, t01' = t01, t10' = t10, t11' = t11,
    bridged0' = if (s == 0) true else bridged0,
    bridged1' = if (s == 1) true else bridged1,
    k00' = if (s == 0 and topic == 0) true else k00,
    k01' = if (s == 0 and topic == 1) true else k01,
    k10' = if (s == 1 and topic == 0) true else k10,
    k11' = if (s == 1 and topic == 1) true else k11,
    pend0' = pend0, pend1' = pend1,
    prefixOk0' = prefixOk0, prefixOk1' = prefixOk1,
    recv0' = recv0, recv1' = recv1,
  }

  // The kernel subscriptions end at once; the bridge clears its topics after what is queued.
  action unsubscribe(s: int): bool = all {
    if (s == 0) bridged0 else bridged1,
    mb0' = if (s == 0) mb0.append(ITEM_CLEAR) else mb0,
    mb1' = if (s == 1) mb1.append(ITEM_CLEAR) else mb1,
    bridged0' = bridged0, bridged1' = bridged1,
    k00' = if (s == 0) false else k00,
    k01' = if (s == 0) false else k01,
    k10' = if (s == 1) false else k10,
    k11' = if (s == 1) false else k11,
    t00' = t00, t01' = t01, t10' = t10, t11' = t11,
    pend0' = pend0, pend1' = pend1,
    prefixOk0' = prefixOk0, prefixOk1' = prefixOk1,
    recv0' = recv0, recv1' = recv1,
  }

  // The kernel queues the event once to each bridge with a reaching topic.
  action publish(event: int): bool = {
    val r0 = reachedBy(event, k00, k01)
    val r1 = reachedBy(event, k10, k11)
    val msg = deliverItem(event)
    all {
      mb0' = if (r0) mb0.append(msg) else mb0,
      mb1' = if (r1) mb1.append(msg) else mb1,
      pend0' = if (r0) pend0.append(event) else pend0,
      pend1' = if (r1) pend1.append(event) else pend1,
      prefixOk0' = prefixOk0, prefixOk1' = prefixOk1,
      bridged0' = bridged0, bridged1' = bridged1,
      k00' = k00, k01' = k01, k10' = k10, k11' = k11,
      t00' = t00, t01' = t01, t10' = t10, t11' = t11,
      recv0' = recv0, recv1' = recv1,
    }
  }

  // The bridge of `s` takes the head of its mailbox, or waits when it is empty.
  action bridgeStep(s: int): bool =
    if (s == 0) {
      if (mb0.length() == 0) all {
        mb0' = mb0, mb1' = mb1,
        t00' = t00, t01' = t01, t10' = t10, t11' = t11,
        pend0' = pend0, pend1' = pend1,
        prefixOk0' = prefixOk0, prefixOk1' = prefixOk1,
        recv0' = recv0, recv1' = recv1,
        bridged0' = bridged0, bridged1' = bridged1,
        k00' = k00, k01' = k01, k10' = k10, k11' = k11,
      } else {
        val q = mb0.head()
        val isDel = q == ITEM_DELIVER0 or q == ITEM_DELIVER1
        val ev = if (q == ITEM_DELIVER0) 0 else 1
        val n = if (isDel) copies(matchCount(ev, t00, t01)) else 0
        all {
          mb0' = mb0.tail(), mb1' = mb1,
          t00' = if (q == ITEM_CLEAR) false else if (q == ITEM_ADD0) true else t00,
          t01' = if (q == ITEM_CLEAR) false else if (q == ITEM_ADD1) true else t01,
          t10' = t10, t11' = t11,
          pend0' = if (isDel) consumePending(pend0, n) else pend0,
          pend1' = pend1,
          prefixOk0' = (prefixOk0 and (not(isDel) or matchesPending(pend0, ev, n))),
          prefixOk1' = prefixOk1,
          recv0' = if (isDel) appendCopies(recv0, ev, n) else recv0,
          recv1' = recv1,
          bridged0' = bridged0, bridged1' = bridged1,
          k00' = k00, k01' = k01, k10' = k10, k11' = k11,
        }
      }
    } else {
      if (mb1.length() == 0) all {
        mb0' = mb0, mb1' = mb1,
        t00' = t00, t01' = t01, t10' = t10, t11' = t11,
        pend0' = pend0, pend1' = pend1,
        prefixOk0' = prefixOk0, prefixOk1' = prefixOk1,
        recv0' = recv0, recv1' = recv1,
        bridged0' = bridged0, bridged1' = bridged1,
        k00' = k00, k01' = k01, k10' = k10, k11' = k11,
      } else {
        val q = mb1.head()
        val isDel = q == ITEM_DELIVER0 or q == ITEM_DELIVER1
        val ev = if (q == ITEM_DELIVER0) 0 else 1
        val n = if (isDel) copies(matchCount(ev, t10, t11)) else 0
        all {
          mb0' = mb0, mb1' = mb1.tail(),
          t00' = t00, t01' = t01,
          t10' = if (q == ITEM_CLEAR) false else if (q == ITEM_ADD0) true else t10,
          t11' = if (q == ITEM_CLEAR) false else if (q == ITEM_ADD1) true else t11,
          pend0' = pend0,
          pend1' = if (isDel) consumePending(pend1, n) else pend1,
          prefixOk0' = prefixOk0,
          prefixOk1' = (prefixOk1 and (not(isDel) or matchesPending(pend1, ev, n))),
          recv0' = recv0,
          recv1' = if (isDel) appendCopies(recv1, ev, n) else recv1,
          bridged0' = bridged0, bridged1' = bridged1,
          k00' = k00, k01' = k01, k10' = k10, k11' = k11,
        }
      }
    }

  action step = any {
    { nondet s = Set(0, 1).oneOf()
      nondet c = Set(0, 1).oneOf()
      subscribe(s, c) },
    { nondet s = Set(0, 1).oneOf()
      unsubscribe(s) },
    { nondet c = Set(0, 1).oneOf()
      publish(c) },
    { nondet s = Set(0, 1).oneOf()
      bridgeStep(s) },
  }

  // What a subscriber received is a prefix of what it is owed: in order, once, and nothing else.
  val receivedIsOwedPrefix: bool = prefixOk0 and prefixOk1

  // Once a bridge has emptied its mailbox, its subscriber received everything it is owed.
  val drainedDelivered: bool =
    (mb0.length() == 0 implies (prefixOk0 and pend0.length() == 0)) and
    (mb1.length() == 0 implies (prefixOk1 and pend1.length() == 0))

  val invariant: bool = receivedIsOwedPrefix and drainedDelivered

  run subscribeAndPublishTest =
    init
      .then(subscribe(0, 0))
      .then(publish(0))
      .then(publish(1))
      .then(bridgeStep(0))
      .then(bridgeStep(0))
      .then(bridgeStep(0))
      .expect(invariant and recv0 == [0, 1])

  run overlappingTopicsTest =
    init
      .then(subscribe(0, 0))
      .then(subscribe(0, 1))
      .then(publish(1))
      .then(bridgeStep(0))
      .then(bridgeStep(0))
      .then(bridgeStep(0))
      .expect(invariant and recv0 == [1])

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
      .expect(invariant and recv0 == [1] and recv1 == [1, 1])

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
      .expect(invariant and recv0 == [0, 1])
}
