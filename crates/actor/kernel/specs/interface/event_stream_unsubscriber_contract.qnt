// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
//
// Public contract of `EventStream` unsubscription and unsubscriber initialization,
// as observed through the public API of `fraktor-actor-kernel`.
//
// The specs of Apache Pekko v2.0.0 (9fbd2283b1cf701c90a1223bf621942c191db61f) that
// state this contract are in
// `actor-tests/src/test/scala/org/apache/pekko/event/EventStreamSpec.scala`:
// - `:320-346`: stopping a subscribed actor unsubscribes it from all channels
//   (`unsubscribing ... from all channels`, `unwatching ...`) and subsequent
//   publications no longer reach it while live subscribers still receive them.
// - `:349-378`: subscribing an already-terminated actor succeeds (`true`), then
//   the unsubscriber immediately removes it (`unsubscribing ... from all channels`),
//   so subscribing it again also returns `true`.
// - `:381-395`: initializing an unsubscriber a second time returns `false`.
// - `:397-413`: subscribing causes the unsubscriber to watch the actor (`watching ...`),
//   and `unsubscribe(actor)` unwatches it (`unwatching ...`).
// - `:415-452`: repeated subscriptions to different channels each emit `watching ...`;
//   unsubscribing one channel while another remains returns `true` without unwatching;
//   unsubscribing the final channel returns `true` and emits `unwatching ...`;
//   unsubscribing again returns `false`.
//
// The public implementation behind these specs is in
// `actor/src/main/scala/org/apache/pekko/event/EventStream.scala:43-172` and
// `actor/src/main/scala/org/apache/pekko/event/EventStreamUnsubscriber.scala:35-96`.
//
// Left open, as in Pekko:
// - The relative order of the stream's own `unsubscribing` debug line and the
//   unsubscriber actor's `unwatching` debug line (`EventStreamSpec.scala:438-446`).
//   This contract tracks counts per event kind rather than interleaving order.
//
// Not modelled: sub-channel class hierarchies (covered by `event_stream_subchannel.qnt`),
// null subscriber panics, and concurrent lock separation inside `initUnsubscriber`
// (covered by `event_stream_init.qnt`).
module event_stream_unsubscriber_contract {
  type Input =
    | Start
    | Subscribe({ sub: str, ch: str })
    | Unsubscribe({ sub: str, ch: str })
    | UnsubscribeAll({ sub: str })
    | Stop({ sub: str })
    | Publish({ ch: str })
    | InitSecond

  type State = {
    // Live subscribers (`!system.is_actor_terminated(sub)`).
    alive: Set[str],
    // Return value of the most recent boolean-returning operation (`subscribe`,
    // `unsubscribe`, `init_unsubscriber`); `false` for other actions.
    lastReturn: bool,
    // Recipients that received the event on the most recent `Publish` step; empty otherwise.
    delivered: Set[str],
    // Count of `"watching ..."` debug events observed per subscriber.
    watchLogs: str -> int,
    // Count of `"unwatching ..."` debug events observed per subscriber.
    unwatchLogs: str -> int,
    // Count of `"unsubscribing ... from all channels"` debug events observed per subscriber.
    unsubAllLogs: str -> int,
    // Count of `"not using unsubscriber ..."` debug events observed from rejected `init_unsubscriber`.
    notUsingLogs: int,
    // Internal model state: current channels held by each subscriber once quiescent.
    subs: str -> Set[str],
    // Internal model state: whether the unsubscriber currently watches each subscriber.
    watched: Set[str],
  }

  var now: State
  var input: Input

  pure val SUBS = Set("s1", "s2")
  pure val CHANNELS = Set("chA", "chB")
  pure val MAX_LOGS = 6

  pure def bump(counts: str -> int, key: str): str -> int =
    counts.set(key, counts.get(key) + 1)

  pure def removeFromAll(s: State, sub: str): State = {
    ...s,
    subs: s.subs.set(sub, Set()),
    watched: s.watched.exclude(Set(sub)),
    unsubAllLogs: bump(s.unsubAllLogs, sub),
    unwatchLogs: bump(s.unwatchLogs, sub),
  }

  action take(taken: Input, state: State): bool = all {
    input' = taken,
    now' = state,
  }

  action init = take(Start, {
    alive: SUBS,
    lastReturn: false,
    delivered: Set(),
    watchLogs: SUBS.mapBy(_ => 0),
    unwatchLogs: SUBS.mapBy(_ => 0),
    unsubAllLogs: SUBS.mapBy(_ => 0),
    notUsingLogs: 0,
    subs: SUBS.mapBy(_ => Set()),
    watched: Set(),
  })

  // `EventStream::subscribe(Some(sub), ch)` on a stream whose unsubscriber is running.
  // A live subscriber stays subscribed and watched; an already-terminated subscriber
  // returns `true`, triggers `watching`, then `Terminated` immediately removes it from
  // all channels and unwatches it (`EventStreamSpec.scala:349-378`).
  action subscribe(sub: str, ch: str): bool = all {
    now.watchLogs.get(sub) < MAX_LOGS,
    val added = not(now.subs.get(sub).contains(ch))
    val base = {
      ...now,
      lastReturn: added,
      delivered: Set(),
      watchLogs: bump(now.watchLogs, sub),
    }
    val after =
      if (now.alive.contains(sub)) {
        ...base,
        subs: base.subs.set(sub, base.subs.get(sub).union(Set(ch))),
        watched: base.watched.union(Set(sub)),
      } else {
        removeFromAll(base, sub)
      }
    take(Subscribe({ sub: sub, ch: ch }), after),
  }

  // `EventStream::unsubscribe(Some(sub), ch)`: removes `ch`, returns whether it was
  // present, and unwatches only if no channels remain (`EventStreamSpec.scala:415-452`).
  action unsubscribe(sub: str, ch: str): bool = all {
    now.unwatchLogs.get(sub) < MAX_LOGS,
    val wasSubscribed = now.subs.get(sub).contains(ch)
    val rest = now.subs.get(sub).exclude(Set(ch))
    val unwatchedNow = rest == Set()
    val after = {
      ...now,
      lastReturn: wasSubscribed,
      delivered: Set(),
      subs: now.subs.set(sub, rest),
      watched: if (unwatchedNow) now.watched.exclude(Set(sub)) else now.watched,
      unwatchLogs: if (unwatchedNow) bump(now.unwatchLogs, sub) else now.unwatchLogs,
    }
    take(Unsubscribe({ sub: sub, ch: ch }), after),
  }

  // `EventStream::unsubscribe_all(Some(sub))`: clears every channel, emits
  // `unsubscribing ... from all channels` and `unwatching ...` (`EventStreamSpec.scala:397-413`).
  action unsubscribeAll(sub: str): bool = all {
    now.unsubAllLogs.get(sub) < MAX_LOGS,
    now.unwatchLogs.get(sub) < MAX_LOGS,
    val after = removeFromAll({ ...now, lastReturn: false, delivered: Set() }, sub)
    take(UnsubscribeAll({ sub: sub }), after),
  }

  // `ActorSystem::stop(&sub)`: stops a live subscriber. If watched, the unsubscriber
  // removes all its subscriptions and logs `unsubscribing` + `unwatching`
  // (`EventStreamSpec.scala:320-346`).
  action stop(sub: str): bool = all {
    now.alive.contains(sub),
    now.unsubAllLogs.get(sub) < MAX_LOGS,
    now.unwatchLogs.get(sub) < MAX_LOGS,
    val stopped = { ...now, alive: now.alive.exclude(Set(sub)), lastReturn: false, delivered: Set() }
    val after = if (now.watched.contains(sub)) removeFromAll(stopped, sub) else stopped
    take(Stop({ sub: sub }), after),
  }

  // `EventStream::publish(ch)`: delivers to every live subscriber of `ch`.
  action publish(ch: str): bool = {
    val recipients = SUBS.filter(s => now.alive.contains(s) and now.subs.get(s).contains(ch))
    take(Publish({ ch: ch }), { ...now, lastReturn: false, delivered: recipients })
  }

  // `EventStream::init_unsubscriber(other)` on an already-initialized stream returns
  // `false` and logs `not using unsubscriber ...` (`EventStreamSpec.scala:381-395`).
  action initSecond: bool = all {
    now.notUsingLogs < MAX_LOGS,
    take(InitSecond, { ...now, lastReturn: false, delivered: Set(), notUsingLogs: now.notUsingLogs + 1 }),
  }

  action step = any {
    { nondet sub = SUBS.oneOf() nondet ch = CHANNELS.oneOf() subscribe(sub, ch) },
    { nondet sub = SUBS.oneOf() nondet ch = CHANNELS.oneOf() unsubscribe(sub, ch) },
    { nondet sub = SUBS.oneOf() unsubscribeAll(sub) },
    { nondet sub = SUBS.oneOf() stop(sub) },
    { nondet ch = CHANNELS.oneOf() publish(ch) },
    initSecond,
  }

  // Terminated actors hold no subscriptions once quiescent.
  val terminatedSubscribersRemoved =
    SUBS.forall(s => not(now.alive.contains(s)) implies now.subs.get(s) == Set())

  // Every subscriber holding at least one channel is alive and watched.
  val liveSubscribersAreWatched =
    SUBS.forall(s => (now.subs.get(s) != Set()) implies (now.alive.contains(s) and now.watched.contains(s)))

  // No unwatched or stopped actor retains a watch.
  val watchesMatchSubscriptions =
    SUBS.forall(s => now.watched.contains(s) implies (now.alive.contains(s) and now.subs.get(s) != Set()))

  // Published events reach only live actors subscribed to the published channel.
  val deliveredMatchesLiveSubscribers = match input {
    | Publish(p) => now.delivered == SUBS.filter(s => now.alive.contains(s) and now.subs.get(s).contains(p.ch))
    | _ => now.delivered == Set()
  }

  // Double initialization is always rejected.
  val doubleInitRejected = match input {
    | InitSecond => not(now.lastReturn) and now.notUsingLogs > 0
    | _ => true
  }

  val invariant = and {
    terminatedSubscribersRemoved,
    liveSubscribersAreWatched,
    watchesMatchSubscriptions,
    deliveredMatchesLiveSubscribers,
    doubleInitRejected,
  }

  // --- Positive runs from EventStreamSpec.scala:320-452 ---

  // EventStreamSpec.scala:320-346: unsubscribe an actor on its termination.
  run unsubscribeOnTerminationTest =
    init
      .then(subscribe("s1", "chA"))
      .expect(now.lastReturn and now.watchLogs.get("s1") == 1 and invariant)
      .then(subscribe("s1", "chA"))
      .expect(not(now.lastReturn) and now.watchLogs.get("s1") == 2 and invariant)
      .then(subscribe("s2", "chA"))
      .then(stop("s1"))
      .expect(now.unsubAllLogs.get("s1") == 1 and now.unwatchLogs.get("s1") == 1 and invariant)
      .then(publish("chA"))
      .expect(now.delivered == Set("s2") and invariant)

  // EventStreamSpec.scala:349-378: unsubscribe when already terminated.
  run subscribeAlreadyTerminatedTest =
    init
      .then(stop("s1"))
      .then(subscribe("s1", "chA"))
      .expect(now.lastReturn and now.unsubAllLogs.get("s1") == 1 and invariant)
      .then(subscribe("s1", "chA"))
      .expect(now.lastReturn and now.unsubAllLogs.get("s1") == 2 and invariant)

  // EventStreamSpec.scala:381-395: reject second init_unsubscriber.
  run rejectDoubleInitTest =
    init
      .then(initSecond)
      .expect(not(now.lastReturn) and now.notUsingLogs == 1 and invariant)

  // EventStreamSpec.scala:397-413: unwatch on unsubscribe_all.
  run unwatchOnUnsubscribeAllTest =
    init
      .then(subscribe("s1", "chA"))
      .expect(now.watchLogs.get("s1") == 1 and invariant)
      .then(unsubscribeAll("s1"))
      .expect(now.unwatchLogs.get("s1") == 1 and now.unsubAllLogs.get("s1") == 1 and invariant)

  // EventStreamSpec.scala:415-452: unwatch only after last channel removed.
  run unwatchAfterLastChannelTest =
    init
      .then(subscribe("s1", "chA"))
      .then(subscribe("s1", "chB"))
      .expect(now.watchLogs.get("s1") == 2 and invariant)
      .then(unsubscribe("s1", "chA"))
      .expect(now.lastReturn and now.unwatchLogs.get("s1") == 0 and invariant)
      .then(unsubscribe("s1", "chB"))
      .expect(now.lastReturn and now.unwatchLogs.get("s1") == 1 and invariant)
      .then(unsubscribe("s1", "chB"))
      .expect(not(now.lastReturn) and invariant)

  // --- Broken runs for negative controls. `step` never takes these. ---

  // Broken: stopping a subscribed actor leaves it subscribed (no cleanup on Terminated).
  run bugStoppedSubscriberNotRemovedTest =
    init
      .then(subscribe("s1", "chA"))
      .then(take(Stop({ sub: "s1" }), { ...now, alive: now.alive.exclude(Set("s1")), lastReturn: false, delivered: Set() }))
      .expect(not(terminatedSubscribersRemoved) and not(invariant))

  // Broken: subscribing an already-terminated actor keeps it subscribed so a second subscribe returns false.
  run bugAlreadyTerminatedNotRemovedTest =
    init
      .then(stop("s1"))
      .then(take(Subscribe({ sub: "s1", ch: "chA" }), {
        ...now,
        lastReturn: true,
        delivered: Set(),
        watchLogs: bump(now.watchLogs, "s1"),
        subs: now.subs.set("s1", Set("chA")),
      }))
      .expect(not(terminatedSubscribersRemoved) and not(invariant))

  // Broken: second `init_unsubscriber` succeeds and returns `true`.
  run bugDoubleInitAcceptedTest =
    init
      .then(take(InitSecond, { ...now, lastReturn: true, delivered: Set() }))
      .expect(not(doubleInitRejected) and not(invariant))

  // Broken: partial unsubscribe unwatches even though another channel remains subscribed.
  run bugPartialUnsubscribeUnwatchesTest =
    init
      .then(subscribe("s1", "chA"))
      .then(subscribe("s1", "chB"))
      .then(take(Unsubscribe({ sub: "s1", ch: "chA" }), {
        ...now,
        lastReturn: true,
        delivered: Set(),
        subs: now.subs.set("s1", Set("chB")),
        watched: now.watched.exclude(Set("s1")),
        unwatchLogs: bump(now.unwatchLogs, "s1"),
      }))
      .expect(not(liveSubscribersAreWatched) and not(invariant))
}

// Contract rules for `event_stream_unsubscriber.qnt` and `event_stream_init.qnt` (#2446 Step 1):
// at most one unsubscriber installs per stream, no stream without an active system installs one,
// and once quiescent every stopped subscriber is removed and every live subscriber is watched.
module event_stream_unsubscriber_rules {
  type Contract = {
    singleWinner: bool,
    stoppedStillSubscribed: bool,
    liveUnwatched: bool,
    installedWithoutSystem: bool,
  }

  pure val fresh: Contract = {
    singleWinner: true,
    stoppedStillSubscribed: false,
    liveUnwatched: false,
    installedWithoutSystem: false,
  }

  pure def observe(
    c: Contract,
    singleWinner: bool,
    stoppedStillSubscribed: bool,
    liveUnwatched: bool,
    installedWithoutSystem: bool,
  ): Contract = {
    singleWinner: c.singleWinner and singleWinner,
    stoppedStillSubscribed: c.stoppedStillSubscribed or stoppedStillSubscribed,
    liveUnwatched: c.liveUnwatched or liveUnwatched,
    installedWithoutSystem: c.installedWithoutSystem or installedWithoutSystem,
  }

  pure def contractHolds(c: Contract): bool = and {
    c.singleWinner,
    not(c.stoppedStillSubscribed),
    not(c.liveUnwatched),
    not(c.installedWithoutSystem),
  }
}
