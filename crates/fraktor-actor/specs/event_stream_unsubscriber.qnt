// spec-kind: impl
// event_stream_unsubscriber: the watch protocol of the system event
// stream's unsubscriber and system startup (shape C2 in
// docs/design/issue-431-441-system-start.md).
//
// Pekko: ActorSystemImpl._start starts the DeadLetterListener when
// log-dead-letters > 0, then eventStream.startUnsubscriber()
// (ActorSystem.scala:1099-1101). The listener subscribes to DeadLetter,
// Dropped and UnhandledMessage in preStart (DeadLetterListener.scala:57-61).
// EventStream sends Register before super.subscribe
// updates the table. On unsubscribe it updates the table first, then sends
// UnregisterIfNoMoreSubscribedChannels (EventStream.scala:60-89,142-172). The unsubscriber
// watches on its own turn and rechecks hasSubscriptions on unregister
// (EventStreamUnsubscriber.scala:39-65), and a Terminated unsubscribes the
// actor from every channel. Pekko does not order the messages of two threads
// (EventStreamUnsubscriber.scala:28-33).
//
// Shape C2: when the unsubscriber starts (in with_setup, before the system is
// handed out), the subscribers already in the table are watched at once.
// After that, every subscribe and unsubscribe changes the table and then posts
// a notice to the shard boundary; it never takes the executor's lock. The
// executor carries a notice out in deliver and rechecks the subscription first.
//
// Two caller threads (1 and 2) may subscribe or unsubscribe at the same time.
// Each one's table change and post are separate steps (`outbox` holds the
// notice between them), so the model explores every order in which the two
// threads' changes and posts interleave. Subscriber 0 represents the dead
// letter listener, the only subscriber that can subscribe before the unsubscriber starts;
// 1 and 2 are ordinary subscribers owned by the same system. Subscriber 3 is
// an actor of another system in the same process. Pekko's unsubscriber
// watches whatever subscribes (context.watch at
// EventStreamUnsubscriber.scala:40-47), whichever system owns it, and
// EventStreamSpec subscribes an actor of another system
// (EventStreamSpec.scala:349-378). The model gives subscriber 3 the same
// actions as the others; ownership appears only in the broken shape below.
//
// Broken shape before #649 (#449): the executor watched on Register only a
// subscriber its own system owned (the `owned` flag of the notice and of
// UnsubscriberFollowUp), so a subscriber of another system was never
// watched and stayed subscribed after it stopped.
//
// Unsubscribing is modelled as removing every subscription of the actor,
// which is the only case that reaches the unregister path (a partial
// unsubscribe returns early on has_subscriptions in the code).
module event_stream_unsubscriber {
  type Kind = Register | Unregister
  type Notice = { kind: Kind, s: int }
  type SystemFault = NoSystemFault | SkipListener | SkipUnsubscriber | KeepStoppedSubscriber

  pure val LISTENER = 0
  pure val FOREIGN = 3
  pure val SUBSCRIBERS = Set(0, 1, 2, FOREIGN)
  // The subscribers owned by the system of the stream.
  pure val OWNED = SUBSCRIBERS.exclude(Set(FOREIGN))
  pure val THREADS = Set(1, 2)
  pure val MAX_PENDING = 3

  var started: bool
  var alive: Set[int]
  var subscribed: Set[int]
  var watched: Set[int]
  // Notices posted to the shard boundary, delivered in order.
  var pending: List[Notice]
  // Per caller thread: the notice of a table change not posted yet.
  var outbox: int -> List[Notice]
  // Terminated notices addressed to the unsubscriber, delivered in order.
  var terminatedQ: List[int]
  // The thread that holds the executor's lock in the middle of a subscribe
  // (only the broken shape C takes it); 0 when none.
  var lockedBy: int
  // The executor's lock was refused to a caller: the "already borrowed"
  // panic of shapes A and C.
  var panicked: bool
  var lastAction: str

  action init = all {
    started' = false,
    alive' = SUBSCRIBERS,
    subscribed' = Set(),
    watched' = Set(),
    pending' = List(),
    outbox' = THREADS.mapBy(_ => List()),
    terminatedQ' = List(),
    lockedBy' = 0,
    panicked' = false,
    lastAction' = "init",
  }

  // executor.watch: a live target is recorded once (watching is
  // idempotent); a target that has already stopped answers at once with a
  // Terminated (executor_value.rs, watch: enqueue_termination).
  def watchedAfterWatch(s: int): Set[int] =
    if (alive.contains(s)) watched.union(Set(s)) else watched

  def terminatedAfterWatch(s: int): List[int] =
    if (alive.contains(s)) terminatedQ else terminatedQ.append(s)

  // The listener subscribes before the unsubscriber exists (Pekko's order).
  action listenerSubscribesBeforeStart = all {
    not(started),
    not(subscribed.contains(LISTENER)),
    subscribed' = subscribed.union(Set(LISTENER)),
    started' = started,
    alive' = alive,
    watched' = watched,
    pending' = pending,
    outbox' = outbox,
    terminatedQ' = terminatedQ,
    lockedBy' = lockedBy,
    panicked' = panicked,
    lastAction' = "listenerSubscribesBeforeStart",
  }

  // start_unsubscriber from with_setup: no lend is held and no other thread
  // has the system yet, so every subscriber already in the table is watched
  // at once (activate_unsubscriber); one that has already stopped is answered
  // with a Terminated, as any watch is.
  action startUnsubscriber = all {
    not(started),
    started' = true,
    watched' = watched.union(subscribed.intersect(alive)),
    alive' = alive,
    subscribed' = subscribed,
    pending' = pending,
    outbox' = outbox,
    terminatedQ' = subscribed.exclude(alive).fold(terminatedQ, (q, s) => q.append(s)),
    lockedBy' = lockedBy,
    panicked' = panicked,
    lastAction' = "startUnsubscriber",
  }

  // ActorSystem::with_setup returns after the listener has subscribed (when
  // logging is enabled) and the unsubscriber has watched it. The separate
  // actions above model the ordering within the start.
  action startSystem(logDeadLetters: bool, fault: SystemFault): bool = {
    val listener = if (logDeadLetters and fault != SkipListener) Set(LISTENER) else Set()
    all {
      lastAction == "init",
      started' = fault != SkipUnsubscriber,
      alive' = alive.exclude(Set(LISTENER)).union(listener),
      subscribed' = listener,
      watched' = if (fault == SkipUnsubscriber) Set() else listener,
      pending' = pending,
      outbox' = outbox,
      terminatedQ' = terminatedQ,
      lockedBy' = lockedBy,
      panicked' = panicked,
      lastAction' = "startSystem",
    }
  }

  // One subscription on the system's stream, through notice delivery.
  action subscribeOnSystemStream(s: int): bool = all {
    lastAction == "startSystem",
    started,
    alive.contains(s),
    subscribed' = subscribed.union(Set(s)),
    watched' = watched.union(Set(s)),
    started' = started,
    alive' = alive,
    pending' = pending,
    outbox' = outbox,
    terminatedQ' = terminatedQ,
    lockedBy' = lockedBy,
    panicked' = panicked,
    lastAction' = "subscribeOnSystemStream",
  }

  // A caller thread changes the bus table (subscribe adds, unsubscribe
  // removes every subscription) and keeps the notice to post next.
  action subscribe(t: int, s: int): bool = all {
    started,
    outbox.get(t).length() == 0,
    subscribed' = subscribed.union(Set(s)),
    outbox' = outbox.set(t, List({ kind: Register, s: s })),
    started' = started,
    alive' = alive,
    watched' = watched,
    pending' = pending,
    terminatedQ' = terminatedQ,
    lockedBy' = lockedBy,
    panicked' = panicked,
    lastAction' = "subscribe",
  }

  action unsubscribe(t: int, s: int): bool = all {
    started,
    subscribed.contains(s),
    outbox.get(t).length() == 0,
    subscribed' = subscribed.exclude(Set(s)),
    outbox' = outbox.set(t, List({ kind: Unregister, s: s })),
    started' = started,
    alive' = alive,
    watched' = watched,
    pending' = pending,
    terminatedQ' = terminatedQ,
    lockedBy' = lockedBy,
    panicked' = panicked,
    lastAction' = "unsubscribe",
  }

  // C2: the caller posts its notice to the shard boundary. No lock.
  action post(t: int): bool = all {
    outbox.get(t).length() > 0,
    pending.length() < MAX_PENDING,
    pending' = pending.append(outbox.get(t).head()),
    outbox' = outbox.set(t, List()),
    started' = started,
    alive' = alive,
    subscribed' = subscribed,
    watched' = watched,
    terminatedQ' = terminatedQ,
    lockedBy' = lockedBy,
    panicked' = panicked,
    lastAction' = "post",
  }

  // Broken shape C, first half: the caller takes the executor's lock to
  // watch at once (Executor::try_lend), when no one else holds it.
  action lockToWatchBug(t: int): bool = all {
    outbox.get(t).length() > 0,
    lockedBy == 0,
    lockedBy' = t,
    started' = started,
    alive' = alive,
    subscribed' = subscribed,
    watched' = watched,
    pending' = pending,
    outbox' = outbox,
    terminatedQ' = terminatedQ,
    panicked' = panicked,
    lastAction' = "lockToWatchBug",
  }

  // Broken shape C, second half: the watch or unwatch at once, then the
  // lock is released.
  action watchAndUnlockBug(t: int): bool = all {
    lockedBy == t,
    val n = outbox.get(t).head()
    all {
      watched' = if (n.kind == Register) watchedAfterWatch(n.s) else watched.exclude(Set(n.s)),
      terminatedQ' = if (n.kind == Register) terminatedAfterWatch(n.s) else terminatedQ,
    },
    outbox' = outbox.set(t, List()),
    lockedBy' = 0,
    started' = started,
    alive' = alive,
    subscribed' = subscribed,
    pending' = pending,
    panicked' = panicked,
    lastAction' = "watchAndUnlockBug",
  }

  // The thread that drives the system lends the executor for each of the
  // steps below. While a caller holds the lock, that lend is refused.
  val driverRefused = lockedBy != 0

  // An actor stops; its watcher (the unsubscriber) is told once, and the
  // watch is consumed.
  action stop(s: int): bool = all {
    alive.contains(s),
    alive' = alive.exclude(Set(s)),
    watched' = watched.exclude(Set(s)),
    terminatedQ' = if (watched.contains(s)) terminatedQ.append(s) else terminatedQ,
    started' = started,
    subscribed' = subscribed,
    pending' = pending,
    outbox' = outbox,
    lockedBy' = lockedBy,
    panicked' = (panicked or driverRefused),
    lastAction' = "stop",
  }

  // executor.deliver carries out the posted notice. With the rechecks on,
  // Register watches only a subscriber that is still subscribed, and
  // Unregister unwatches only one that has no subscription left
  // (EventStreamUnsubscriber.scala:49-57 for the second). With `ownedOnly`
  // (the broken shape before #649), Register also skips a subscriber that
  // another system owns.
  action deliverHead(n: Notice, recheckRegister: bool, recheckUnregister: bool, ownedOnly: bool): bool = all {
    pending' = pending.tail(),
    match n.kind {
      | Register =>
        if ((not(recheckRegister) or subscribed.contains(n.s)) and (not(ownedOnly) or OWNED.contains(n.s))) all {
          watched' = watchedAfterWatch(n.s),
          terminatedQ' = terminatedAfterWatch(n.s),
        } else all {
          watched' = watched,
          terminatedQ' = terminatedQ,
        }
      | Unregister => all {
        watched' = if (not(recheckUnregister) or not(subscribed.contains(n.s))) watched.exclude(Set(n.s)) else watched,
        terminatedQ' = terminatedQ,
      }
    },
    started' = started,
    alive' = alive,
    subscribed' = subscribed,
    outbox' = outbox,
    lockedBy' = lockedBy,
    panicked' = (panicked or driverRefused),
    lastAction' = if (ownedOnly) "deliverNoticeOwnedOnlyBug" else "deliverNotice",
  }

  action deliverNoticeWith(recheckRegister: bool, recheckUnregister: bool): bool = all {
    pending.length() > 0,
    deliverHead(pending.head(), recheckRegister, recheckUnregister, false),
  }

  action deliverNotice = deliverNoticeWith(true, true)

  // Broken shape before #649: the delivery watches on Register only a
  // subscriber of its own system.
  action deliverNoticeOwnedOnlyBug = all {
    pending.length() > 0,
    deliverHead(pending.head(), true, true, true),
  }

  // The unsubscriber receives Terminated and removes every subscription of
  // the actor from the bus (bus.unsubscribe_all, no further notice).
  action deliverTerminatedWith(unsubscribeOnStop: bool): bool = all {
    terminatedQ.length() > 0,
    subscribed' = if (unsubscribeOnStop) subscribed.exclude(Set(terminatedQ.head())) else subscribed,
    terminatedQ' = terminatedQ.tail(),
    started' = started,
    alive' = alive,
    watched' = watched,
    pending' = pending,
    outbox' = outbox,
    lockedBy' = lockedBy,
    panicked' = (panicked or driverRefused),
    lastAction' = if (unsubscribeOnStop) "deliverTerminated" else "discardTerminatedBug",
  }

  action deliverTerminated = deliverTerminatedWith(true)

  action stepWith(recheckRegister: bool, recheckUnregister: bool, takeLock: bool, ownedOnly: bool): bool = {
    nondet s = SUBSCRIBERS.oneOf()
    nondet t = THREADS.oneOf()
    any {
      listenerSubscribesBeforeStart,
      startUnsubscriber,
      subscribe(t, s),
      unsubscribe(t, s),
      if (takeLock) any { lockToWatchBug(t), watchAndUnlockBug(t) } else post(t),
      stop(s),
      if (ownedOnly) deliverNoticeOwnedOnlyBug else deliverNoticeWith(recheckRegister, recheckUnregister),
      deliverTerminated,
    }
  }

  action step = stepWith(true, true, false, false)

  // The broken versions, for `quint run --step=...` by hand (design §5).
  action stepBugNoRegisterRecheck = stepWith(false, true, false, false)
  action stepBugNoUnregisterRecheck = stepWith(true, false, false, false)
  action stepBugLockToWatch = stepWith(true, true, true, false)
  action stepBugOwnedOnly = stepWith(true, true, false, true)

  // The MBT replays one live registration so that file order cannot
  // determine which trace it rejects. The singleton picks carry the IDs
  // into the trace, and each of the four steps has one enabled action.
  action stepBugLockToWatchRegister: bool = {
    nondet s = Set(1).oneOf()
    nondet t = Set(1).oneOf()
    any {
      startUnsubscriber,
      all { not(subscribed.contains(s)), subscribe(t, s) },
      lockToWatchBug(t),
      watchAndUnlockBug(t),
    }
  }

  // The MBT replays the Register of the subscriber of another system under
  // the broken shape before #649, in four steps with one enabled action each.
  action stepBugOwnedOnlyForeignRegister: bool = {
    nondet s = Set(FOREIGN).oneOf()
    nondet t = Set(1).oneOf()
    any {
      startUnsubscriber,
      all { not(subscribed.contains(s)), subscribe(t, s) },
      post(t),
      deliverNoticeOwnedOnlyBug,
    }
  }

  // One action is enabled per step. The picks put the setting and subscriber
  // ID in the trace so Rust can replay the same constructor and calls.
  action stepSystemWith(logging: bool, fault: SystemFault): bool = {
    nondet logDeadLetters = Set(logging).oneOf()
    nondet s = Set(1).oneOf()
    any {
      startSystem(logDeadLetters, fault),
      subscribeOnSystemStream(s),
      all { lastAction == "subscribeOnSystemStream", stop(s) },
      deliverTerminatedWith(fault != KeepStoppedSubscriber),
    }
  }

  action stepSystemStart = stepSystemWith(true, NoSystemFault)
  action stepSystemStartOff = stepSystemWith(false, NoSystemFault)
  action stepBugSystemWithoutUnsubscriber = stepSystemWith(true, SkipUnsubscriber)
  action stepBugSystemWithoutListener = stepSystemWith(true, SkipListener)
  action stepBugSystemKeepsStoppedSubscriber = stepSystemWith(true, KeepStoppedSubscriber)

  // Nothing is in flight: every table change has been posted, and every
  // posted notice and every Terminated has been delivered.
  val quiescent = pending.length() == 0 and terminatedQ.length() == 0
    and THREADS.forall(t => outbox.get(t).length() == 0) and lockedBy == 0

  def systemStartMatchesSettings(logDeadLetters: bool): bool = {
    val listeners = if (logDeadLetters) Set(LISTENER) else Set()
    started and alive.intersect(Set(LISTENER)) == listeners
      and subscribed == listeners and watched == listeners and quiescent
  }

  // #431: a subscriber that stopped is no longer subscribed once the
  // notices are delivered.
  val noStoppedSubscriber = (started and quiescent) implies subscribed.subseteq(alive)

  // Every live subscriber is watched, so its stop will unsubscribe it.
  val liveSubscribersAreWatched = (started and quiescent) implies subscribed.intersect(alive).subseteq(watched)

  // The unsubscriber does not keep watching an actor that has no
  // subscription left. Pekko tolerates such an extra watch
  // (EventStreamUnsubscriber.scala:28-33); the port keeps it out because the
  // executor's watch table would hold it until the actor stops.
  val noWatchWithoutSubscription = (started and quiescent) implies watched.subseteq(subscribed)

  val watchedAreAlive = watched.subseteq(alive)

  // The thread that drives the system is never refused the executor.
  val noRefusedLend = not(panicked)

  val invariant = noStoppedSubscriber and liveSubscribersAreWatched and noWatchWithoutSubscription
    and watchedAreAlive and noRefusedLend

  // Witnesses for `quint run --witnesses` (design §5 (b)).
  val sawStartUnsubscriber = lastAction == "startUnsubscriber"
  val sawListenerBeforeStart = lastAction == "listenerSubscribesBeforeStart"
  val sawStartSystem = lastAction == "startSystem"
  val sawSubscribeOnSystemStream = lastAction == "subscribeOnSystemStream"
  val sawDiscardTerminatedBug = lastAction == "discardTerminatedBug"
  val sawSubscribe = lastAction == "subscribe"
  val sawPost = lastAction == "post"
  val sawTwoThreadsInFlight = THREADS.forall(t => outbox.get(t).length() > 0)
  val sawDeliverNotice = lastAction == "deliverNotice"
  val sawDeliverNoticeOwnedOnlyBug = lastAction == "deliverNoticeOwnedOnlyBug"
  val sawForeignWatched = watched.contains(FOREIGN)
  val sawDeliverTerminated = lastAction == "deliverTerminated"
  val sawStop = lastAction == "stop"
  val sawUnsubscribe = lastAction == "unsubscribe"
  // The quiescent invariants are not vacuous: they are checked in states
  // with a live subscriber and in states after a subscriber stopped.
  val sawQuiescentWithSubscriber = started and quiescent and subscribed.size() > 0
  val sawQuiescentAfterAStop = started and quiescent and alive.size() < SUBSCRIBERS.size()

  // The listener is watched when the unsubscriber starts.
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
      .then(stop(1))
      .then(deliverTerminated)
      .expect(subscribed == Set(LISTENER) and quiescent and invariant)

  run systemStartsUnsubscriberWithLoggingOffTest =
    init
      .then(startSystem(false, NoSystemFault))
      .expect(systemStartMatchesSettings(false))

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
      .then(stop(1))
      .then(deliverTerminatedWith(false))
      .expect(not(noStoppedSubscriber))

  // EventStreamSpec "unsubscribe an actor on its termination".
  run stoppedSubscriberIsRemovedTest =
    init
      .then(startUnsubscriber)
      .then(subscribe(1, 1))
      .then(post(1))
      .then(deliverNotice)
      .then(stop(1))
      .then(deliverTerminated)
      .expect(subscribed == Set() and quiescent and invariant)

  // EventStreamSpec "when it subscribes already in terminated state".
  run alreadyTerminatedSubscriberIsRemovedTest =
    init
      .then(startUnsubscriber)
      .then(stop(2))
      .then(subscribe(1, 2))
      .then(post(1))
      .then(deliverNotice)
      .then(deliverTerminated)
      .expect(subscribed == Set() and invariant)

  // A subscriber that stops while its Register is still posted.
  run stopBeforeTheRegisterIsDeliveredTest =
    init
      .then(startUnsubscriber)
      .then(subscribe(1, 1))
      .then(post(1))
      .then(stop(1))
      .then(deliverNotice)
      .then(deliverTerminated)
      .expect(subscribed == Set() and invariant)

  // A subscriber of another system is watched like any other, and its stop
  // unsubscribes it (EventStreamSpec.scala:349-378 for another system).
  run foreignSubscriberIsWatchedAndRemovedTest =
    init
      .then(startUnsubscriber)
      .then(subscribe(1, FOREIGN))
      .then(post(1))
      .then(deliverNotice)
      .expect(watched == Set(FOREIGN) and invariant)
      .then(stop(FOREIGN))
      .then(deliverTerminated)
      .expect(subscribed == Set() and quiescent and invariant)

  // Two threads: an unsubscribe's table change, then a subscribe's, then the
  // subscribe's post, then the unsubscribe's. The recheck keeps the watch.
  run crossedNoticesKeepTheWatchTest =
    init
      .then(startUnsubscriber)
      .then(subscribe(1, 1))
      .then(post(1))
      .then(deliverNotice)
      .then(unsubscribe(2, 1))
      .then(subscribe(1, 1))
      .then(post(1))
      .then(post(2))
      .then(deliverNotice)
      .then(deliverNotice)
      .expect(watched == Set(1) and subscribed == Set(1) and invariant)

  // (a) Without the recheck on Unregister, the crossed notices drop the
  // watch of a live subscriber, and its stop leaves it subscribed (#431).
  run bugNoUnregisterRecheckKeepsAStoppedSubscriberTest =
    init
      .then(startUnsubscriber)
      .then(subscribe(1, 1))
      .then(post(1))
      .then(deliverNotice)
      .then(unsubscribe(2, 1))
      .then(subscribe(1, 1))
      .then(post(1))
      .then(post(2))
      .then(deliverNoticeWith(true, false))
      .then(deliverNoticeWith(true, false))
      .then(stop(1))
      .expect(not(noStoppedSubscriber))

  // (a) Without the recheck on Register, a subscribe's notice that is
  // posted after a later unsubscribe's leaves a watch with no subscription.
  run bugNoRegisterRecheckLeaksAWatchTest =
    init
      .then(startUnsubscriber)
      .then(subscribe(1, 1))
      .then(unsubscribe(2, 1))
      .then(post(2))
      .then(post(1))
      .then(deliverNoticeWith(false, true))
      .then(deliverNoticeWith(false, true))
      .expect(not(noWatchWithoutSubscription))

  // (a) Before #649, the Register of a subscriber of another system is not
  // watched, and its stop leaves it subscribed (#449).
  run bugOwnedOnlyKeepsAStoppedForeignSubscriberTest =
    init
      .then(startUnsubscriber)
      .then(subscribe(1, FOREIGN))
      .then(post(1))
      .then(deliverNoticeOwnedOnlyBug)
      .expect(not(liveSubscribersAreWatched))
      .then(stop(FOREIGN))
      .expect(not(noStoppedSubscriber))

  // (a) Shape C: a caller thread holds the executor's lock to watch at once
  // while the driving thread delivers; the driver's lend is refused.
  run bugLockToWatchRefusesTheDriverTest =
    init
      .then(listenerSubscribesBeforeStart)
      .then(startUnsubscriber)
      .then(subscribe(1, 1))
      .then(lockToWatchBug(1))
      .then(stop(2))
      .expect(not(noRefusedLend))
}
