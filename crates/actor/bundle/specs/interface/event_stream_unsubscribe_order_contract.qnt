// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
//
// event_stream_unsubscribe_order: the order of the three effects of an
// explicit unsubscribe on a debug stream (Issue #1399, Pekko v2.0.0
// event/EventStream.scala:71-79 and :84-90).
//
// Pekko's `unsubscribe(subscriber, channel)` and `unsubscribe(subscriber)`
// change the subscription table, then send UnregisterIfNoMoreSubscribedChannels
// to the unsubscriber, and only then publish the Debug of the removal. A
// FunctionRef runs its function on the publishing thread
// (actor/ActorRef.scala:868-873), so a Debug recipient that throws reaches
// the caller of `unsubscribe`; by then the unregister has already been sent,
// and the unsubscriber stops watching a subscriber left with no
// subscriptions (EventStreamUnsubscriber.scala:49-55).
//
// One subscriber holds subscriptions on two channels. `failing` says whether
// the stream also has a Debug recipient that fails on the Debug of a
// removal; the unsubscribe that meets it ends with that failure. `watched` is
// whether the unsubscriber watches the subscriber once the notices it was
// sent are handled.
//
// Broken shape before #1399: `EventStream::unsubscribe` and
// `EventStream::unsubscribe_all` published the Debug before the unregister,
// so a failing recipient ended the call before the unregister was sent and
// the subscriber stayed watched with no subscription left.
module event_stream_unsubscribe_order {
  pure val CHANNELS = Set(1, 2)

  var subs: Set[int]
  var watched: bool
  var failing: bool
  var lastAction: str

  action initWith(f: bool): bool = all {
    subs' = CHANNELS,
    watched' = true,
    failing' = f,
    lastAction' = "init",
  }

  action init = {
    nondet failing0 = Set(true, false).oneOf()
    initWith(failing0)
  }

  // A subscription sends Register, and the unsubscriber watches.
  action subscribe(ch: int): bool = all {
    not(subs.contains(ch)),
    subs' = subs.union(Set(ch)),
    watched' = true,
    failing' = failing,
    lastAction' = "subscribe",
  }

  // Pekko's order: the table, then the unregister, then the Debug. The
  // unregister is sent whether or not the Debug's recipient fails.
  action unsubscribeOne(ch: int): bool = all {
    subs.contains(ch),
    val rest = subs.exclude(Set(ch))
    all {
      subs' = rest,
      watched' = if (rest == Set()) false else watched,
    },
    failing' = failing,
    lastAction' = "unsubscribeOne",
  }

  action unsubscribeAll: bool = all {
    subs' = Set(),
    watched' = false,
    failing' = failing,
    lastAction' = "unsubscribeAll",
  }

  // The broken order: the table, then the Debug, then the unregister. A
  // failing recipient ends the call before the unregister is sent.
  action bugUnsubscribeOne(ch: int): bool = all {
    subs.contains(ch),
    val rest = subs.exclude(Set(ch))
    all {
      subs' = rest,
      watched' = if (rest == Set() and not(failing)) false else watched,
    },
    failing' = failing,
    lastAction' = "bugUnsubscribeOne",
  }

  action bugUnsubscribeAll: bool = all {
    subs' = Set(),
    watched' = if (failing) watched else false,
    failing' = failing,
    lastAction' = "bugUnsubscribeAll",
  }

  action step = {
    nondet ch = CHANNELS.oneOf()
    any { subscribe(ch), unsubscribeOne(ch), unsubscribeAll }
  }

  action stepBugPublishFirst = {
    nondet ch = CHANNELS.oneOf()
    any { subscribe(ch), bugUnsubscribeOne(ch), bugUnsubscribeAll }
  }

  // A subscriber with no subscription is not watched.
  val noWatchWithoutSubscription = subs == Set() implies not(watched)

  // A subscriber with a subscription is watched.
  val watchedWhileSubscribed = subs != Set() implies watched

  val invariant = noWatchWithoutSubscription and watchedWhileSubscribed

  // Reachability witnesses.
  val sawUnsubscribeOne = lastAction == "unsubscribeOne"
  val sawUnsubscribeAll = lastAction == "unsubscribeAll"
  val sawSubscribe = lastAction == "subscribe"
  val sawFailingUnwatch = failing and subs == Set() and not(watched)

  // Positive scenario: with a failing recipient, removing the last channel
  // still stops the watch.
  run failingRecipientStillUnwatchesTest =
    initWith(true)
      .then(unsubscribeOne(1))
      .expect(subs == Set(2) and watched and invariant)
      .then(unsubscribeOne(2))
      .expect(subs == Set() and not(watched) and invariant)

  // Positive scenario: removing every channel at once stops the watch even
  // when the recipient fails, and subscribing again watches again.
  run failingRecipientUnsubscribeAllTest =
    initWith(true)
      .then(unsubscribeAll)
      .expect(subs == Set() and not(watched) and invariant)
      .then(subscribe(1))
      .expect(subs == Set(1) and watched and invariant)

  // Negative control: publishing first leaves the subscriber watched.
  run bugPublishFirstKeepsWatchTest =
    initWith(true)
      .then(bugUnsubscribeOne(1))
      .then(bugUnsubscribeOne(2))
      .expect(subs == Set() and watched and not(noWatchWithoutSubscription) and not(invariant))

  run bugPublishFirstUnsubscribeAllKeepsWatchTest =
    initWith(true)
      .then(bugUnsubscribeAll)
      .expect(subs == Set() and watched and not(invariant))

  // Without a failing recipient the broken order is not seen.
  run bugPublishFirstWithoutFailureUnwatchesTest =
    initWith(false)
      .then(bugUnsubscribeAll)
      .expect(subs == Set() and not(watched) and invariant)
}
