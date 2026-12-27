// SPDX-License-Identifier: Apache-2.0
// spec-kind: impl
// spec-version: 0.2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2009-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.
//
// How an actor and a function reference keep their subscription to `AddressTerminatedTopic`, and
// what they do with an `AddressTerminated`. There is one remote reference, `far`, and a local one,
// `near`. Each may watch the watcher and be watched by it. `far` may be a child of an actor.
//
// A step `handle` is one run of the mailbox with a throughput of 1. A function reference has no
// mailbox and handles everything at once. The model leaves out an actor that ends or restarts
// with a remote child, for which it would wait, and threads that change the watches at the same
// time. `address_terminated_test.rs` has a test with threads.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: actor/src/main/scala/org/apache/pekko/actor/dungeon/DeathWatch.scala:36-264, actor/src/main/scala/org/apache/pekko/actor/ActorRef.scala:868-1110, actor/src/main/scala/org/apache/pekko/event/AddressTerminatedTopic.scala:51-71
// spec: actor-tests/src/test/scala/org/apache/pekko/event/AddressTerminatedTopicBenchSpec.scala:39-64
// Differences: none.
module address_terminated_impl {
  import address_terminated_rules as contract from "../boundary/address_terminated_boundary"

  // fraktor-added: bound of the messages that wait in the mailbox.
  pure val MAX_MAIL = 3

  // fraktor-added: who watches. The remote reference is a child of `Parent`.
  type Watcher = Plain | Parent | Function

  // fraktor-added: whether the watcher has been stopped.
  type Life = Running | Stopped

  // The flags of a `Terminated`.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/DeathWatch.scala:111
  type Notice = { confirmed: bool, byAddress: bool }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/DeathWatch.scala:100-120
  type Mail = AddressTerminated | Terminated(Notice)

  // `isQueued` is `terminatedQueued` for `far`, and `hasEnded` a `DeathWatchNotification` from
  // `far` that waits. `holdsChild` is whether `far` still has its name among the children.
  // `heard` counts the `Terminated` that the watcher got, and `last` is the latest of them.
  // `told` are the watchers that heard of the end of the watcher.
  // fraktor-added: one record for the watcher, its mailbox, the topic and the contract state.
  type State = {
    watcher: Watcher,
    life: Life,
    watching: Set[str],
    watchedBy: Set[str],
    isQueued: bool,
    hasEnded: bool,
    holdsChild: bool,
    mail: List[Mail],
    subscribed: bool,
    heard: int,
    last: Notice,
    told: Set[str],
    seen: contract::Contract,
  }

  // fraktor-added: the one state variable.
  var state: State

  // fraktor-added: a watcher without a watch.
  pure def startWith(watcher: Watcher): State = {
    watcher: watcher,
    life: Running,
    watching: Set(),
    watchedBy: Set(),
    isQueued: false,
    hasEnded: false,
    holdsChild: watcher == Parent,
    mail: List(),
    subscribed: false,
    heard: 0,
    last: { confirmed: false, byAddress: false },
    told: Set(),
    seen: contract::initial,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/DeathWatch.scala:252
  pure def hasRemote(s: State): bool = s.watching.union(s.watchedBy).contains("far")

  // `after` is `before` with other watches. Only the first and the last remote reference
  // change the subscription.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/DeathWatch.scala:236-264
  pure def maintained(before: State, after: State): State = {
    val had = hasRemote(before)
    val has = hasRemote(after)
    val subscribed = if (had and not(has)) false else if (not(had) and has) true else after.subscribed
    { ...after, subscribed: subscribed, seen: contract::refers(after.seen, has, subscribed) }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/DeathWatch.scala:36-50
  pure def watched(s: State, who: str): State = maintained(s, {
    ...s,
    watching: s.watching.union(Set(who)),
    seen: if (who == "far") contract::watches(s.seen) else s.seen,
  })

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/DeathWatch.scala:68-80
  pure def unwatched(s: State, who: str): State = maintained(s, {
    ...s,
    watching: s.watching.exclude(Set(who)),
    isQueued: s.isQueued and who != "far",
    seen: if (who == "far") contract::unwatches(s.seen) else s.seen,
  })

  // The end of `far` reaches an actor. An actor that watches it queues a `Terminated`.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/DeathWatch.scala:100-120
  pure def farEnded(s: State, notice: Notice): State = {
    val isWatched = s.watching.contains("far")
    val after = maintained(s, { ...s, watching: s.watching.exclude(Set("far")) })
    {
      ...after,
      holdsChild: false,
      isQueued: s.isQueued or isWatched,
      mail: if (isWatched) s.mail.append(Terminated(notice)) else s.mail,
    }
  }

  // The watchers on the dead node are forgotten before the watches end.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/DeathWatch.scala:218-234
  pure def addressTerminated(s: State): State = {
    val forgot = maintained(s, { ...s, watchedBy: s.watchedBy.exclude(Set("far")), seen: contract::farDies(s.seen) })
    val confirmed = forgot.holdsChild
    val reported = { ...forgot, seen: contract::reports(forgot.seen, forgot.holdsChild, confirmed) }
    if (not(forgot.watching.contains("far"))) forgot
    else farEnded(reported, { confirmed: confirmed, byAddress: true })
  }

  // The watcher gets `notice`. A `Terminated` that is not queued any more is dropped.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/DeathWatch.scala:82-95
  pure def receivedTerminated(s: State, notice: Notice): State =
    if (not(s.isQueued)) s
    else {
      ...s,
      isQueued: false,
      heard: s.heard + 1,
      last: notice,
      seen: contract::tellsActor(s.seen),
    }

  // A function reference handles the message on the thread of the publisher. Its flags are
  // always the same, and it goes on watching.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorRef.scala:868-880
  pure def functionAddressTerminated(s: State): State = {
    val forgot = maintained(s, { ...s, watchedBy: s.watchedBy.exclude(Set("far")), seen: contract::farDies(s.seen) })
    if (not(forgot.watching.contains("far"))) forgot
    else {
      ...forgot,
      heard: s.heard + 1,
      last: { confirmed: true, byAddress: false },
      seen: contract::tellsFunction(forgot.seen),
    }
  }

  // The system messages come first, then one message.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/dispatch/Mailbox.scala:261-296
  pure def ranOnce(s: State): State = {
    val ready = if (s.hasEnded) { ...farEnded(s, { confirmed: true, byAddress: false }), hasEnded: false } else s
    if (ready.mail.length() == 0) ready
    else {
      val rest = { ...ready, mail: ready.mail.tail() }
      match ready.mail.head() {
        | AddressTerminated => addressTerminated(rest)
        | Terminated(notice) => receivedTerminated(rest, notice)
      }
    }
  }

  // The watcher tells its end to its watchers and forgets all watches.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/DeathWatch.scala:134-181
  pure def ended(s: State): State = {
    val after = maintained(s, { ...s, watching: Set(), watchedBy: Set() })
    {
      ...after,
      life: Stopped,
      isQueued: false,
      hasEnded: false,
      mail: List(),
      told: s.watchedBy,
      seen: contract::ends(after.seen, s.watchedBy.contains("far")),
    }
  }

  // fraktor-added: the start of a named run.
  action initWith(watcher: Watcher): bool = state' = startWith(watcher)

  // fraktor-added: any watcher.
  action init: bool = {
    nondet watcher = Set(Plain, Parent, Function).oneOf()
    initWith(watcher)
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/DeathWatch.scala:36-50
  action watchOf(who: str): bool = all {
    state.life == Running,
    not(state.watching.contains(who)),
    state' = watched(state, who),
  }

  // fraktor-added: any reference.
  action watch: bool = {
    nondet who = Set("far", "near").oneOf()
    watchOf(who)
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/DeathWatch.scala:68-80
  action unwatchOf(who: str): bool = all {
    state.life == Running,
    state.watching.contains(who) or (who == "far" and state.isQueued),
    state' = unwatched(state, who),
  }

  // fraktor-added: any reference.
  action unwatch: bool = {
    nondet who = Set("far", "near").oneOf()
    unwatchOf(who)
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/DeathWatch.scala:183-198
  action addWatcherOf(who: str): bool = all {
    state.life == Running,
    not(state.watchedBy.contains(who)),
    state' = maintained(state, {
      ...state,
      watchedBy: state.watchedBy.union(Set(who)),
      seen: if (who == "far") contract::farWatches(state.seen) else state.seen,
    }),
  }

  // fraktor-added: any reference.
  action addWatcher: bool = {
    nondet who = Set("far", "near").oneOf()
    addWatcherOf(who)
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/DeathWatch.scala:200-216
  action removeWatcherOf(who: str): bool = all {
    state.life == Running,
    state.watchedBy.contains(who),
    state' = maintained(state, { ...state, watchedBy: state.watchedBy.exclude(Set(who)) }),
  }

  // fraktor-added: any reference.
  action removeWatcher: bool = {
    nondet who = Set("far", "near").oneOf()
    removeWatcherOf(who)
  }

  // Only a subscriber hears that the node of `far` is dead.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/event/AddressTerminatedTopic.scala:67-69
  action publish: bool = all {
    state.mail.length() < MAX_MAIL,
    state' =
      if (not(state.subscribed)) state
      else if (state.watcher == Function) functionAddressTerminated(state)
      else { ...state, mail: state.mail.append(AddressTerminated) },
  }

  // `far` ends itself. Its notice waits for the next run.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/DeathWatch.scala:100-120
  action farEnds: bool = all {
    state.life == Running,
    state.watcher != Function,
    not(state.hasEnded),
    state.mail.length() < MAX_MAIL,
    state' = { ...state, hasEnded: true },
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/dispatch/Mailbox.scala:261-296
  action handle: bool = all {
    state.hasEnded or state.mail.length() > 0,
    state' = ranOnce(state),
  }

  // A restart keeps the watches and the subscription. It comes here with an empty mailbox, so
  // that the replay knows which message fails, and without a child, whose end it would await.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/FaultHandling.scala:92-118
  action restart: bool = all {
    state.life == Running,
    state.watcher != Function,
    not(state.hasEnded),
    not(state.holdsChild),
    state.mail.length() == 0,
    state' = state,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/DeathWatch.scala:134-181
  action stop: bool = all {
    state.life == Running,
    not(state.holdsChild),
    state' = ended(state),
  }

  // fraktor-added: next-state relation of the model.
  action step: bool = any {
    watch, unwatch, addWatcher, removeWatcher, publish, farEnds, handle, restart, stop,
  }

  // The topic has the watcher exactly while it has a remote reference.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/DeathWatch.scala:236-260
  val subscriptionIsRight: bool = state.subscribed == hasRemote(state)

  // fraktor-added: what has stopped keeps nothing.
  val stoppedKeepsNothing: bool = state.life == Stopped implies and {
    not(state.subscribed),
    state.watching == Set(),
    state.watchedBy == Set(),
    state.mail.length() == 0,
  }

  // fraktor-added: every `Terminated` that may still come belongs to a watch.
  val owesWhatItWaitsFor: bool =
    state.seen.owed >= (if (state.watching.contains("far")) 1 else 0) + (if (state.isQueued) 1 else 0)

  // fraktor-added: every rule of the model.
  val invariant: bool = and {
    contract::contractHolds(state.seen),
    subscriptionIsRight,
    stoppedKeepsNothing,
    owesWhatItWaitsFor,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/DeathWatch.scala:218-234
  run deadNodeGivesOneTerminatedTest = initWith(Plain)
    .then(watchOf("far")).then(watchOf("near")).then(publish).then(publish)
    .then(handle).expect(not(state.subscribed) and state.watching == Set("near"))
    .then(2.reps(_ => handle))
    .expect(state.heard == 1 and state.last == { confirmed: false, byAddress: true } and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/DeathWatch.scala:224-233
  run deadNodeFreesTheNameOfAChildTest = initWith(Parent)
    .then(watchOf("far")).then(publish).then(2.reps(_ => handle))
    .expect(state.last == { confirmed: true, byAddress: true } and not(state.holdsChild) and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/DeathWatch.scala:219-222
  run deadWatcherIsToldNothingTest = initWith(Plain)
    .then(addWatcherOf("far")).then(addWatcherOf("near")).then(publish).then(handle)
    .expect(not(state.subscribed))
    .then(stop).expect(state.told == Set("near") and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/DeathWatch.scala:68-80
  run unwatchTakesTheNoticeBackTest = initWith(Plain)
    .then(watchOf("far")).then(publish).then(handle)
    .expect(state.isQueued)
    .then(unwatchOf("far")).then(handle).expect(state.heard == 0 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/DeathWatch.scala:100-120
  run endAndDeadNodeGiveOneTerminatedTest = initWith(Plain)
    .then(watchOf("far")).then(publish).then(farEnds).then(2.reps(_ => handle))
    .expect(state.heard == 1 and state.mail.length() == 0 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorRef.scala:1032-1047
  run functionWatchesOnTest = initWith(Function)
    .then(watchOf("far")).then(addWatcherOf("far")).then(publish).then(publish)
    .expect(state.heard == 2 and state.last == { confirmed: true, byAddress: false } and state.subscribed)
    .then(unwatchOf("far")).then(publish)
    .expect(state.heard == 2 and not(state.subscribed) and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/DeathWatch.scala:236-264
  run stopEndsTheSubscriptionTest = initWith(Plain)
    .then(watchOf("far")).then(addWatcherOf("far")).then(restart).expect(state.subscribed)
    .then(stop).expect(state.told == Set("far") and not(state.subscribed) and invariant)
}
