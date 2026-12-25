// SPDX-License-Identifier: Apache-2.0
// spec-kind: impl
//
// event_stream_unsubscriber: the mailbox-based watch protocol of
// `EventStreamUnsubscriber` running as a real `/system` actor on
// `pekko.actor.internal-dispatcher` (#2446 step 1).
//
// Apache Pekko v2.0.0 (9fbd2283b1cf701c90a1223bf621942c191db61f) sources:
// - `actor/src/main/scala/org/apache/pekko/actor/ActorSystem.scala:1099-1101`:
//   `_start` starts `DeadLetterListener` when `log-dead-letters > 0`, then
//   calls `eventStream.startUnsubscriber()`.
// - `actor/src/main/scala/org/apache/pekko/event/DeadLetterListener.scala:57-61`:
//   the listener subscribes in `preStart`.
// - `actor/src/main/scala/org/apache/pekko/event/EventStream.scala:58-90,142-172`:
//   `subscribe` updates the table and sends `Register(actor)` to the
//   unsubscriber's mailbox; `unsubscribe` updates the table first and sends
//   `UnregisterIfNoMoreSubscribedChannels(actor)` to the unsubscriber's mailbox.
// - `actor/src/main/scala/org/apache/pekko/event/EventStreamUnsubscriber.scala:28-96`:
//   `Register(actor)` calls `context.watch(actor)` unconditionally;
//   `UnregisterIfNoMoreSubscribedChannels(actor)` checks `hasSubscriptions(actor)`
//   and calls `context.unwatch(actor)` only when none remain; `Terminated(actor)`
//   unsubscribes `actor` from all channels. Concurrent `subscribe`/`unsubscribe`
//   calls from two threads are not linearized, so an out-of-order `Register`
//   after `Unregister` may leave a harmless extra watch (`:28-33`).
// - `actor/src/main/scala/org/apache/pekko/actor/dungeon/DeathWatch.scala:82-115`:
//   `DeathWatchNotification` arrives on the actor's system queue ahead of normal
//   mailbox messages, removes the watch, and queues `Terminated(actor)` at the
//   tail of the normal mailbox; `context.unwatch(actor)` cancels any queued
//   `Terminated(actor)` before it is delivered.
//
// Subscriber 0 represents the dead letter listener; 1 and 2 are local
// subscribers; 3 (`FOREIGN`) is an actor of another `ActorSystem` in the same
// process (`EventStreamSpec.scala:349-378`). Two caller threads (1 and 2) may
// mutate the subscription table (`subscribe` / `unsubscribe`) and enqueue their
// message into the unsubscriber's mailbox (`post`) in any interleaving.
module event_stream_unsubscriber {
  import event_stream_unsubscriber_rules as contract from "../../../bundle/specs/interface/event_stream_unsubscriber_contract"

  type Kind = Register | Unregister
  type Notice = { kind: Kind, s: int }
  type SystemFault = NoSystemFault | SkipListener | SkipUnsubscriber | KeepStoppedSubscriber
  type DrainAcc = { watched: Set[int], termQueued: Set[int] }

  pure val LISTENER = 0
  pure val FOREIGN = 3
  pure val SUBSCRIBERS = Set(0, 1, 2, FOREIGN)
  // Subscribers owned by the stream's own system (used only by the owned-only negative control).
  pure val OWNED = SUBSCRIBERS.exclude(Set(FOREIGN))
  pure val THREADS = Set(1, 2)
  pure val MAX_PENDING = 3

  var started: bool
  var alive: Set[int]
  var subscribed: Set[int]
  var watched: Set[int]
  // Normal messages (`Register` / `UnregisterIfNoMoreSubscribedChannels`) queued
  // in `EventStreamUnsubscriber`'s actor mailbox, delivered in FIFO order.
  var pending: List[Notice]
  // `DeathWatchNotification` system messages queued on `EventStreamUnsubscriber`'s
  // system queue, processed ahead of normal mailbox messages.
  var dwn: Set[int]
  // Per caller thread: the message for a table change not yet enqueued via `tell`.
  var outbox: int -> List[Notice]
  var seen: contract::Contract
  var lastAction: str

  pure def isQuiescent(
    pendingQ: List[Notice],
    dwnQ: Set[int],
    outboxMap: int -> List[Notice],
  ): bool =
    pendingQ.length() == 0 and dwnQ == Set() and THREADS.forall(t => outboxMap.get(t).length() == 0)

  pure def track(
    c: contract::Contract,
    isStarted: bool,
    aliveSet: Set[int],
    subSet: Set[int],
    watchSet: Set[int],
    pendingQ: List[Notice],
    dwnQ: Set[int],
    outboxMap: int -> List[Notice],
  ): contract::Contract =
    if (isStarted and isQuiescent(pendingQ, dwnQ, outboxMap))
      contract::observe(
        c,
        true,
        not(subSet.subseteq(aliveSet)),
        not(subSet.intersect(aliveSet).subseteq(watchSet)),
        false,
      )
    else
      c

  // Pure fold of draining `EventStreamUnsubscriber`'s system queue (`dwn`) and
  // normal mailbox (`pending`) to idle (`Mailbox.scala:262-317`,
  // `EventStreamUnsubscriber.scala:39-65`, `DeathWatch.scala:82-115`).
  pure def drainMessages(
    aliveSet: Set[int],
    subSet: Set[int],
    watchSet: Set[int],
    dwnSet: Set[int],
    msgs: List[Notice],
    recheckUnregister: bool,
    ownedOnly: bool,
    recheckRegister: bool,
  ): DrainAcc = {
    val deliveredDwn = dwnSet.intersect(watchSet)
    val base: DrainAcc = {
      watched: watchSet.exclude(deliveredDwn),
      termQueued: deliveredDwn,
    }
    msgs.foldl(base, (acc, n) =>
      match n.kind {
        | Register =>
          if ((not(recheckRegister) or subSet.contains(n.s)) and (not(ownedOnly) or OWNED.contains(n.s))) {
            if (aliveSet.contains(n.s)) {
              { watched: acc.watched.union(Set(n.s)), termQueued: acc.termQueued }
            } else {
              // Watching an already-stopped actor replies immediately with
              // DeathWatchNotification -> Terminated.
              { watched: acc.watched.exclude(Set(n.s)), termQueued: acc.termQueued.union(Set(n.s)) }
            }
          } else {
            acc
          }
        | Unregister =>
          if (not(recheckUnregister) or not(subSet.contains(n.s))) {
            // `context.unwatch` removes the watch and cancels any queued `Terminated`.
            { watched: acc.watched.exclude(Set(n.s)), termQueued: acc.termQueued.exclude(Set(n.s)) }
          } else {
            acc
          }
      }
    )
  }

  action init = all {
    started' = false,
    alive' = SUBSCRIBERS,
    subscribed' = Set(),
    watched' = Set(),
    pending' = List(),
    dwn' = Set(),
    outbox' = THREADS.mapBy(_ => List()),
    seen' = contract::fresh,
    lastAction' = "init",
  }

  // The listener subscribes before the unsubscriber exists (Pekko's order).
  action listenerSubscribesBeforeStart = {
    val subAfter = subscribed.union(Set(LISTENER))
    all {
      not(started),
      not(subscribed.contains(LISTENER)),
      subscribed' = subAfter,
      started' = started,
      alive' = alive,
      watched' = watched,
      pending' = pending,
      dwn' = dwn,
      outbox' = outbox,
      seen' = track(seen, started, alive, subAfter, watched, pending, dwn, outbox),
      lastAction' = "listenerSubscribesBeforeStart",
    }
  }

  // `EventStream::start_unsubscriber`: spawns `/system/eventStreamUnsubscriber-N`
  // on `pekko.actor.internal-dispatcher`, sends `Register` for every initial
  // subscriber, and settles startup. Any already-stopped initial subscriber is
  // removed by the resulting `Terminated`.
  action startUnsubscriber = {
    val initialWatched = watched.union(subscribed.intersect(alive))
    val initialSub = subscribed.intersect(alive)
    all {
      not(started),
      started' = true,
      alive' = alive,
      subscribed' = initialSub,
      watched' = initialWatched,
      pending' = pending,
      dwn' = dwn,
      outbox' = outbox,
      seen' = track(seen, true, alive, initialSub, initialWatched, pending, dwn, outbox),
      lastAction' = "startUnsubscriber",
    }
  }

  // `ActorSystem::with_setup` starts the listener (when dead-letter logging is
  // enabled) and `EventStreamUnsubscriber`, then settles startup.
  action startSystem(logDeadLetters: bool, fault: SystemFault): bool = {
    val listener = if (logDeadLetters and fault != SkipListener) Set(LISTENER) else Set()
    val startedAfter = fault != SkipUnsubscriber
    val aliveAfter = alive.exclude(Set(LISTENER)).union(listener)
    val watchAfter = if (fault == SkipUnsubscriber) Set() else listener
    all {
      lastAction == "init",
      started' = startedAfter,
      alive' = aliveAfter,
      subscribed' = listener,
      watched' = watchAfter,
      pending' = pending,
      dwn' = dwn,
      outbox' = outbox,
      seen' = track(seen, startedAfter, aliveAfter, listener, watchAfter, pending, dwn, outbox),
      lastAction' = "startSystem",
    }
  }

  // One subscription on the system's stream, settled through the unsubscriber's mailbox.
  action subscribeOnSystemStream(s: int): bool = {
    val subAfter = subscribed.union(Set(s))
    val watchAfter = watched.union(Set(s))
    all {
      lastAction == "startSystem",
      started,
      alive.contains(s),
      subscribed' = subAfter,
      watched' = watchAfter,
      started' = started,
      alive' = alive,
      pending' = pending,
      dwn' = dwn,
      outbox' = outbox,
      seen' = track(seen, started, alive, subAfter, watchAfter, pending, dwn, outbox),
      lastAction' = "subscribeOnSystemStream",
    }
  }

  // A caller thread adds a subscription to the bus and keeps `Register(s)` to enqueue next.
  action subscribe(t: int, s: int): bool = {
    val subAfter = subscribed.union(Set(s))
    val outAfter = outbox.set(t, List({ kind: Register, s: s }))
    all {
      started,
      outbox.get(t).length() == 0,
      subscribed' = subAfter,
      outbox' = outAfter,
      started' = started,
      alive' = alive,
      watched' = watched,
      pending' = pending,
      dwn' = dwn,
      seen' = track(seen, started, alive, subAfter, watched, pending, dwn, outAfter),
      lastAction' = "subscribe",
    }
  }

  // A caller thread removes all subscriptions of `s` from the bus and keeps
  // `UnregisterIfNoMoreSubscribedChannels(s)` to enqueue next.
  action unsubscribe(t: int, s: int): bool = {
    val subAfter = subscribed.exclude(Set(s))
    val outAfter = outbox.set(t, List({ kind: Unregister, s: s }))
    all {
      started,
      subscribed.contains(s),
      outbox.get(t).length() == 0,
      subscribed' = subAfter,
      outbox' = outAfter,
      started' = started,
      alive' = alive,
      watched' = watched,
      pending' = pending,
      dwn' = dwn,
      seen' = track(seen, started, alive, subAfter, watched, pending, dwn, outAfter),
      lastAction' = "unsubscribe",
    }
  }

  // The caller enqueues its message into `EventStreamUnsubscriber`'s actor mailbox
  // via `tell(..., no_sender)`. No watch changes until the actor runs.
  action post(t: int): bool = {
    val pendingAfter = pending.append(outbox.get(t).head())
    val outAfter = outbox.set(t, List())
    all {
      outbox.get(t).length() > 0,
      pending.length() < MAX_PENDING,
      pending' = pendingAfter,
      outbox' = outAfter,
      started' = started,
      alive' = alive,
      subscribed' = subscribed,
      watched' = watched,
      dwn' = dwn,
      seen' = track(seen, started, alive, subscribed, watched, pendingAfter, dwn, outAfter),
      lastAction' = "post",
    }
  }

  // Negative control: a broken `subscribe` watches synchronously on `post` instead
  // of enqueueing `Register` into the unsubscriber actor's mailbox.
  action postWatchesImmediatelyBug(t: int): bool = {
    val n = outbox.get(t).head()
    val outAfter = outbox.set(t, List())
    val watchAfter =
      if (n.kind == Register) (if (alive.contains(n.s)) watched.union(Set(n.s)) else watched)
      else watched.exclude(Set(n.s))
    val dwnAfter =
      if (n.kind == Register and not(alive.contains(n.s))) dwn.union(Set(n.s)) else dwn
    all {
      outbox.get(t).length() > 0,
      watched' = watchAfter,
      dwn' = dwnAfter,
      outbox' = outAfter,
      started' = started,
      alive' = alive,
      subscribed' = subscribed,
      pending' = pending,
      seen' = track(seen, started, alive, subscribed, watchAfter, pending, dwnAfter, outAfter),
      lastAction' = "postWatchesImmediatelyBug",
    }
  }

  // An actor stops in its owning system. If the unsubscriber is watching it,
  // `DeathWatchNotification(s)` is enqueued on the unsubscriber's system queue.
  action stop(s: int): bool = {
    val aliveAfter = alive.exclude(Set(s))
    val dwnAfter = if (watched.contains(s)) dwn.union(Set(s)) else dwn
    all {
      alive.contains(s),
      alive' = aliveAfter,
      dwn' = dwnAfter,
      started' = started,
      subscribed' = subscribed,
      watched' = watched,
      pending' = pending,
      outbox' = outbox,
      seen' = track(seen, started, aliveAfter, subscribed, watched, pending, dwnAfter, outbox),
      lastAction' = "stop",
    }
  }

  // `EventStreamUnsubscriber` drains its system queue (`dwn`) and normal mailbox
  // (`pending`) to idle.
  action drainMailboxWith(
    recheckUnregister: bool,
    ownedOnly: bool,
    unsubscribeOnStop: bool,
    recheckRegister: bool,
  ): bool = {
    val drained = drainMessages(alive, subscribed, watched, dwn, pending, recheckUnregister, ownedOnly, recheckRegister)
    val subAfter = if (unsubscribeOnStop) subscribed.exclude(drained.termQueued) else subscribed
    val watchAfter = drained.watched
    val pendingAfter: List[Notice] = List()
    val dwnAfter: Set[int] = Set()
    all {
      pending.length() > 0 or dwn.size() > 0,
      subscribed' = subAfter,
      watched' = watchAfter,
      pending' = pendingAfter,
      dwn' = dwnAfter,
      started' = started,
      alive' = alive,
      outbox' = outbox,
      seen' = track(seen, started, alive, subAfter, watchAfter, pendingAfter, dwnAfter, outbox),
      lastAction' =
        if (not(unsubscribeOnStop)) "discardTerminatedBug"
        else if (ownedOnly) "drainOwnedOnlyBug"
        else "drainMailbox",
    }
  }

  action drainMailbox = drainMailboxWith(true, false, true, false)

  action drainOwnedOnlyBug = drainMailboxWith(true, true, true, false)

  action stepWith(recheckUnregister: bool, ownedOnly: bool, recheckRegister: bool): bool = {
    nondet s = SUBSCRIBERS.oneOf()
    nondet t = THREADS.oneOf()
    any {
      listenerSubscribesBeforeStart,
      startUnsubscriber,
      subscribe(t, s),
      unsubscribe(t, s),
      post(t),
      stop(s),
      drainMailboxWith(recheckUnregister, ownedOnly, true, recheckRegister),
    }
  }

  action step = stepWith(true, false, false)

  // Broken step actions for negative controls.
  action stepBugNoUnregisterRecheck = stepWith(false, false, false)
  action stepBugOwnedOnly = stepWith(true, true, false)
  action stepBugRegisterRechecksSubscribed = stepWith(true, false, true)

  // Targeted negative control: `post` watches immediately instead of enqueueing in the mailbox.
  action stepBugPostWatchesImmediately: bool = {
    nondet s = Set(1).oneOf()
    nondet t = Set(1).oneOf()
    any {
      startUnsubscriber,
      all { not(subscribed.contains(s)), subscribe(t, s) },
      postWatchesImmediatelyBug(t),
    }
  }

  // Targeted negative control: `Register` ignores a foreign subscriber.
  action stepBugOwnedOnlyForeignRegister: bool = {
    nondet s = Set(FOREIGN).oneOf()
    nondet t = Set(1).oneOf()
    any {
      startUnsubscriber,
      all { not(subscribed.contains(s)), subscribe(t, s) },
      post(t),
      drainOwnedOnlyBug,
    }
  }

  // Targeted negative control: crossed `subscribe` + `unsubscribe` with `Unregister`
  // before `Register` (Pekko watches unconditionally on `Register`).
  action stepBugRegisterRechecksOnCrossedNotice: bool = {
    nondet s = Set(1).oneOf()
    any {
      startUnsubscriber,
      {
        nondet t = Set(1).oneOf()
        all { not(subscribed.contains(s)), outbox.get(2).length() == 0, pending.length() == 0, subscribe(t, s) }
      },
      {
        nondet t = Set(2).oneOf()
        all { outbox.get(1).length() == 1, unsubscribe(t, s) }
      },
      {
        nondet t = Set(2).oneOf()
        all { pending.length() == 0, post(t) }
      },
      {
        nondet t = Set(1).oneOf()
        all { pending.length() == 1, post(t) }
      },
      all { pending.length() == 2, drainMailboxWith(true, false, true, true) },
    }
  }

  // Stops a top-level actor on the system's stream and settles the system.
  action stopOnSystemStream(s: int, unsubscribeOnStop: bool): bool = {
    val aliveAfter = alive.exclude(Set(s))
    val subAfter = if (unsubscribeOnStop) subscribed.exclude(Set(s)) else subscribed
    val watchAfter = watched.exclude(Set(s))
    all {
      lastAction == "subscribeOnSystemStream",
      alive.contains(s),
      alive' = aliveAfter,
      subscribed' = subAfter,
      watched' = watchAfter,
      started' = started,
      pending' = pending,
      dwn' = dwn,
      outbox' = outbox,
      seen' = track(seen, started, aliveAfter, subAfter, watchAfter, pending, dwn, outbox),
      lastAction' = if (unsubscribeOnStop) "stopOnSystemStream" else "stopOnSystemStreamKeepBug",
    }
  }

  // System startup scenarios.
  action stepSystemWith(logging: bool, fault: SystemFault): bool = {
    nondet logDeadLetters = Set(logging).oneOf()
    nondet s = Set(1).oneOf()
    any {
      startSystem(logDeadLetters, fault),
      subscribeOnSystemStream(s),
      stopOnSystemStream(s, fault != KeepStoppedSubscriber),
    }
  }

  action stepSystemStart = stepSystemWith(true, NoSystemFault)
  action stepSystemStartOff = stepSystemWith(false, NoSystemFault)
  action stepBugSystemWithoutUnsubscriber = stepSystemWith(true, SkipUnsubscriber)
  action stepBugSystemWithoutListener = stepSystemWith(true, SkipListener)
  action stepBugSystemKeepsStoppedSubscriber = stepSystemWith(true, KeepStoppedSubscriber)

  val quiescent = isQuiescent(pending, dwn, outbox)

  def systemStartMatchesSettings(logDeadLetters: bool): bool = {
    val listeners = if (logDeadLetters) Set(LISTENER) else Set()
    started and alive.intersect(Set(LISTENER)) == listeners
      and subscribed == listeners and watched == listeners and quiescent
  }

  // #431 / EventStreamSpec.scala:320-378: no stopped actor stays subscribed once quiescent.
  val noStoppedSubscriber = (started and quiescent) implies subscribed.subseteq(alive)

  // Every live subscriber is watched once quiescent, so its future stop will unsubscribe it.
  val liveSubscribersAreWatched = (started and quiescent) implies subscribed.intersect(alive).subseteq(watched)

  // Once quiescent, no stopped actor remains in the unsubscriber's watch table.
  val watchedAreAlive = (started and quiescent) implies watched.subseteq(alive)

  invariant contractKept = contract::contractHolds(seen)

  val invariant = and {
    contractKept,
    noStoppedSubscriber,
    liveSubscribersAreWatched,
    watchedAreAlive,
  }

  // Witnesses for reachability.
  val sawStartUnsubscriber = lastAction == "startUnsubscriber"
  val sawListenerBeforeStart = lastAction == "listenerSubscribesBeforeStart"
  val sawStartSystem = lastAction == "startSystem"
  val sawSubscribeOnSystemStream = lastAction == "subscribeOnSystemStream"
  val sawSubscribe = lastAction == "subscribe"
  val sawUnsubscribe = lastAction == "unsubscribe"
  val sawPost = lastAction == "post"
  val sawTwoThreadsInFlight = THREADS.forall(t => outbox.get(t).length() > 0)
  val sawDrainMailbox = lastAction == "drainMailbox"
  val sawForeignWatched = watched.contains(FOREIGN)
  val sawStop = lastAction == "stop"
  val sawQuiescentWithSubscriber = started and quiescent and subscribed.size() > 0
  val sawQuiescentAfterAStop = started and quiescent and alive.size() < SUBSCRIBERS.size()

  // --- Positive runs ---

  run listenerIsWatchedFromTheStartTest =
    init
      .then(listenerSubscribesBeforeStart)
      .then(startUnsubscriber)
      .expect(watched == Set(LISTENER) and invariant)

  run systemStartsListenerAndRemovesStoppedSubscriberTest =
    init
      .then(startSystem(true, NoSystemFault))
      .expect(systemStartMatchesSettings(true))
      .then(subscribeOnSystemStream(1))
      .then(stopOnSystemStream(1, true))
      .expect(subscribed == Set(LISTENER) and quiescent and invariant)

  run systemStartsUnsubscriberWithLoggingOffTest =
    init
      .then(startSystem(false, NoSystemFault))
      .expect(systemStartMatchesSettings(false) and invariant)

  // EventStreamSpec "unsubscribe an actor on its termination".
  run stoppedSubscriberIsRemovedTest =
    init
      .then(startUnsubscriber)
      .then(subscribe(1, 1))
      .then(post(1))
      .then(drainMailbox)
      .then(stop(1))
      .then(drainMailbox)
      .expect(subscribed == Set() and watched == Set() and quiescent and invariant)

  // EventStreamSpec "when it subscribes already in terminated state".
  run alreadyTerminatedSubscriberIsRemovedTest =
    init
      .then(startUnsubscriber)
      .then(stop(2))
      .then(subscribe(1, 2))
      .then(post(1))
      .then(drainMailbox)
      .expect(subscribed == Set() and watched == Set() and quiescent and invariant)

  // A subscriber that stops while its Register is still in the unsubscriber's mailbox.
  run stopBeforeTheRegisterIsDeliveredTest =
    init
      .then(startUnsubscriber)
      .then(subscribe(1, 1))
      .then(post(1))
      .then(stop(1))
      .then(drainMailbox)
      .expect(subscribed == Set() and watched == Set() and quiescent and invariant)

  // A subscriber of another system is watched and removed on termination.
  run foreignSubscriberIsWatchedAndRemovedTest =
    init
      .then(startUnsubscriber)
      .then(subscribe(1, FOREIGN))
      .then(post(1))
      .then(drainMailbox)
      .expect(watched == Set(FOREIGN) and invariant)
      .then(stop(FOREIGN))
      .then(drainMailbox)
      .expect(subscribed == Set() and watched == Set() and quiescent and invariant)

  // Crossed unsubscribe + subscribe where Register arrives before Unregister:
  // `UnregisterIfNoMoreSubscribedChannels` rechecks `hasSubscriptions` and keeps the watch.
  run crossedNoticesKeepTheWatchTest =
    init
      .then(startUnsubscriber)
      .then(subscribe(1, 1))
      .then(post(1))
      .then(drainMailbox)
      .then(unsubscribe(2, 1))
      .then(subscribe(1, 1))
      .then(post(1))
      .then(post(2))
      .then(drainMailbox)
      .expect(watched == Set(1) and subscribed == Set(1) and invariant)

  // Crossed subscribe + unsubscribe where Unregister arrives before Register:
  // Pekko's `EventStreamUnsubscriber` watches unconditionally on `Register`
  // (`EventStreamUnsubscriber.scala:28-47`), and the watch cleans up cleanly on stop.
  run crossedRegisterAfterUnregisterWatchesHarmlesslyTest =
    init
      .then(startUnsubscriber)
      .then(subscribe(1, 1))
      .then(unsubscribe(2, 1))
      .then(post(2))
      .then(post(1))
      .then(drainMailbox)
      .expect(watched == Set(1) and subscribed == Set() and invariant)
      .then(stop(1))
      .then(drainMailbox)
      .expect(watched == Set() and subscribed == Set() and invariant)

  // --- Negative control runs ---

  run bugSystemWithoutUnsubscriberTest =
    init
      .then(startSystem(true, SkipUnsubscriber))
      .expect(subscribed == Set(LISTENER) and not(started) and not(systemStartMatchesSettings(true)))

  run bugSystemWithoutListenerTest =
    init
      .then(startSystem(true, SkipListener))
      .expect(started and not(alive.contains(LISTENER)) and not(systemStartMatchesSettings(true)))

  run bugSystemKeepsStoppedSubscriberTest =
    init
      .then(startSystem(true, KeepStoppedSubscriber))
      .expect(systemStartMatchesSettings(true))
      .then(subscribeOnSystemStream(1))
      .then(stopOnSystemStream(1, false))
      .expect(not(noStoppedSubscriber) and not(contractKept))

  run bugNoUnregisterRecheckKeepsAStoppedSubscriberTest =
    init
      .then(startUnsubscriber)
      .then(subscribe(1, 1))
      .then(post(1))
      .then(drainMailbox)
      .then(unsubscribe(2, 1))
      .then(subscribe(1, 1))
      .then(post(1))
      .then(post(2))
      .then(drainMailboxWith(false, false, true, false))
      .then(stop(1))
      .expect(not(noStoppedSubscriber) and not(contractKept))

  run bugOwnedOnlyKeepsAStoppedForeignSubscriberTest =
    init
      .then(startUnsubscriber)
      .then(subscribe(1, FOREIGN))
      .then(post(1))
      .then(drainOwnedOnlyBug)
      .expect(not(liveSubscribersAreWatched) and not(contractKept))
      .then(stop(FOREIGN))
      .expect(not(noStoppedSubscriber) and not(contractKept))
}
