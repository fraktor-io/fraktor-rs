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

// What the ends of the parts of an event bus leave behind: of an actor bus with one subscriber of its own
// system and one of another system, and of a stream with the forwarder of unhandled messages.
//
// The bus and the stream have separate systems. `home` is the system of the bus.
//
// | spec | Rust |
// |---|---|
// | `isRegistered`, `isMarked` | `Mappings::watches`, for the subscriber of `home` and the one of the other system |
// | `isSubscribed` | the pair of the subscriber of the other system in `Mappings` |
// | `watcher`, `isWatched` | `ActorEventBus::foreign_watcher`, and its watch in the other system |
// | `registerForeign` | `ActorEventBus::subscribe` |
// | `unsubscribeForeign`, `unsubscribeAllForeign` | `ActorEventBus::unsubscribe`, `ActorEventBus::unsubscribe_all` |
// | `stopForeign` | the other system stops the subscriber |
// | `failStopForeign` | the same, while a listener panics at the debug event of the end |
// | `endHome` | the system of the bus terminates |
// | `dropActorBus` | the drop of `ActorEventBus` |
//
// Rust-specific transitions (docs/guides/testing-and-verification.md 4.1): `dropActorBus` runs `Drop`, and
// `failStopForeign` unwinds out of a callback on the thread of the other system. Each step ends before the
// next one. The end of a subscriber that meets its registration on another thread is modelled in
// actor_event_bus_swap_impl.qnt.
//
// The first subscriber of another system after the end of `home` has no step, because `subscribe` panics then.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: actor/src/main/scala/org/apache/pekko/event/EventBus.scala:305-330, actor/src/main/scala/org/apache/pekko/event/EventBus.scala:419-430, actor/src/main/scala/org/apache/pekko/event/ActorClassificationUnsubscriber.scala:44-72, actor/src/main/scala/org/apache/pekko/event/Logging.scala:164-173
// spec: actor-tests/src/test/scala/org/apache/pekko/event/EventBusSpec.scala:201-222
// Differences: a function reference takes the place of the unsubscriber for the subscribers of another system,
// and it stops with the bus. A mark that is left when `home` ends goes when its subscriber leaves the bus.
module event_bus_cleanup_impl {
  import event_bus_cleanup_rules as contract from "../boundary/event_bus_cleanup_rules"

  // fraktor-added: the strong references to the stream that its forwarder holds.
  pure val FORWARDER_STRONG_REFS = 0

  // fraktor-added: a step that nobody hears of.
  pure val QUIET = { failuresReported: 0, failureEscaped: false, debugDeliveries: 0 }

  // fraktor-added: whether the owner of a bus or of a stream still has it.
  type Ownership = Owned | Dropped

  // fraktor-added: the system of the bus.
  type Home = HomeRuns | HomeEnded

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/event/EventBus.scala:305-306
  type Watcher = NoWatcher | WatcherRuns | WatcherStopped

  // fraktor-added: the subscriber of the other system, and what the bus and the watcher know of it.
  type Foreign = { isRunning: bool, isSubscribed: bool, isMarked: bool, isWatched: bool }

  // fraktor-added: the stream with a system of its own.
  type Stream = { ownership: Ownership, hasForwarder: bool, strongRefs: int }

  // fraktor-added: what the replay compares after each step.
  type Observation = {
    actorRegistrationAlive: bool,
    foreignSubscribed: bool,
    foreignMarked: bool,
    foreignWatched: bool,
    watcherRuns: bool,
    watcherHeld: bool,
    failuresReported: int,
    failureEscaped: bool,
    streamSubscriberAlive: bool,
    debugDeliveries: int,
  }

  // fraktor-added: what a step shows and leaves no trace of in the next one.
  type Shown = { failuresReported: int, failureEscaped: bool, debugDeliveries: int }

  // fraktor-added: one record, with the contract state it has to keep.
  type State = {
    bus: Ownership,
    isRegistered: bool,
    home: Home,
    watcher: Watcher,
    foreign: Foreign,
    stream: Stream,
    observed: Observation,
    seen: contract::Contract,
  }

  // fraktor-added: the step that a replay plays.
  type Action = Init | RegisterSubscriber | RegisterForeign | UnsubscribeForeign | UnsubscribeAllForeign
    | StopForeign | FailStopForeign | EndHome | DropActorBus | StartForwarder | PublishUnhandled | DropStreamSystem
    | BugDropActorBusLeaksRegistration | BugDropActorBusKeepsWatcher | BugRegisterForeignMarksUnwatched
    | BugUnsubscribeForeignKeepsWatch | BugFailStopForeignEscapes | BugStartForwarderHoldsStrongRef

  // fraktor-added: the one state variable.
  var state: State

  // fraktor-added: names the step for the replay.
  var lastAction: Action

  // fraktor-added: a new bus and a new stream, and a subscriber that runs in the other system.
  pure val initial: State = {
    bus: Owned,
    isRegistered: false,
    home: HomeRuns,
    watcher: NoWatcher,
    foreign: { isRunning: true, isSubscribed: false, isMarked: false, isWatched: false },
    stream: { ownership: Owned, hasForwarder: false, strongRefs: 1 },
    observed: {
      actorRegistrationAlive: false,
      foreignSubscribed: false,
      foreignMarked: false,
      foreignWatched: false,
      watcherRuns: false,
      watcherHeld: false,
      failuresReported: 0,
      failureEscaped: false,
      streamSubscriberAlive: true,
      debugDeliveries: 0,
    },
    seen: contract::initial,
  }

  // fraktor-added: somebody still holds the watcher. The bus does, and the watcher itself while it runs.
  pure def isWatcherHeld(s: State): bool =
    s.watcher == WatcherRuns or (s.watcher == WatcherStopped and s.bus == Owned)

  // fraktor-added: `s` with what the replay compares.
  pure def withShown(s: State, shown: Shown): State = {
    ...s,
    observed: {
      actorRegistrationAlive: s.isRegistered,
      foreignSubscribed: s.foreign.isSubscribed,
      foreignMarked: s.foreign.isMarked,
      foreignWatched: s.foreign.isWatched,
      watcherRuns: s.watcher == WatcherRuns,
      watcherHeld: isWatcherHeld(s),
      failuresReported: shown.failuresReported,
      failureEscaped: shown.failureEscaped,
      streamSubscriberAlive: s.stream.strongRefs > 0,
      debugDeliveries: shown.debugDeliveries,
    },
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/event/EventBus.scala:305-306
  pure def startedWatcher(watcher: Watcher): Watcher = if (watcher == NoWatcher) WatcherRuns else watcher

  // fraktor-added: a watcher that runs ends, and one that was never made stays so.
  pure def stoppedWatcher(watcher: Watcher): Watcher = if (watcher == WatcherRuns) WatcherStopped else watcher

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/event/EventBus.scala:419-422
  pure def withForeign(s: State, watcher: Watcher, isMarked: bool): State = {
    val isWatched = watcher == WatcherRuns
    {
      ...s,
      watcher: watcher,
      foreign: { ...s.foreign, isSubscribed: true, isMarked: isMarked, isWatched: isWatched },
      seen: contract::registers(s.seen, isMarked, isWatched),
    }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/event/ActorClassificationUnsubscriber.scala:55-61
  pure def withoutForeign(s: State, isWatched: bool): State =
    { ...s, foreign: { ...s.foreign, isSubscribed: false, isMarked: false, isWatched: isWatched } }

  // fraktor-added: the bus is dropped, with its table and its watcher.
  pure def withoutBus(s: State, isRegistered: bool, watcher: Watcher): State = {
    val left = {
      ...s,
      bus: Dropped,
      isRegistered: isRegistered,
      watcher: watcher,
      foreign: {
        ...s.foreign,
        isSubscribed: false,
        isMarked: false,
        isWatched: watcher == WatcherRuns and s.foreign.isWatched,
      },
    }
    { ...left, seen: contract::ownerLeaves(s.seen, isRegistered or isWatcherHeld(left)) }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/event/ActorClassificationUnsubscriber.scala:66-72
  pure def withForeignStopped(s: State, isSubscribed: bool, hasEscaped: bool): State = {
    ...s,
    foreign: {
      isRunning: false,
      isSubscribed: isSubscribed,
      isMarked: s.foreign.isMarked and not(s.foreign.isWatched),
      isWatched: false,
    },
    seen: contract::subscriberStops(s.seen, hasEscaped),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/event/Logging.scala:164-173
  pure def withForwarder(s: State, strongRefs: int): State =
    { ...s, stream: { ...s.stream, hasForwarder: true, strongRefs: s.stream.strongRefs + strongRefs } }

  // fraktor-added: the bus takes a new subscriber of the other system without a panic.
  pure def canRegisterForeign(s: State): bool = and {
    s.bus == Owned,
    s.foreign.isRunning,
    not(s.foreign.isSubscribed),
    s.home == HomeRuns or s.watcher != NoWatcher,
  }

  // fraktor-added: the first state.
  action init: bool = all { state' = initial, lastAction' = Init }

  // fraktor-added: `following` comes, shows `shown`, and the replay plays `label`.
  action become(following: State, shown: Shown, label: Action): bool = all {
    state' = withShown(following, shown),
    lastAction' = label,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/event/ActorClassificationUnsubscriber.scala:44-50
  action registerSubscriber: bool = all {
    state.bus == Owned,
    state.home == HomeRuns,
    not(state.isRegistered),
    become({ ...state, isRegistered: true }, QUIET, RegisterSubscriber),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/event/EventBus.scala:419-422
  action registerForeign: bool = all {
    canRegisterForeign(state),
    val watcher = startedWatcher(state.watcher)
    become(withForeign(state, watcher, watcher == WatcherRuns), QUIET, RegisterForeign),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/event/ActorClassificationUnsubscriber.scala:55-61
  action unsubscribeForeign: bool = all {
    state.foreign.isSubscribed,
    become(withoutForeign(state, false), QUIET, UnsubscribeForeign),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/event/EventBus.scala:332-364
  action unsubscribeAllForeign: bool = all {
    state.foreign.isSubscribed,
    become(withoutForeign(state, false), QUIET, UnsubscribeAllForeign),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/event/ActorClassificationUnsubscriber.scala:66-72
  action stopForeign: bool = all {
    state.foreign.isRunning,
    become(withForeignStopped(state, state.foreign.isSubscribed and not(state.foreign.isWatched), false),
      QUIET, StopForeign),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/event/ActorClassificationUnsubscriber.scala:67-72
  action failStopForeign: bool = all {
    state.foreign.isWatched,
    become(withForeignStopped(state, true, false), { ...QUIET, failuresReported: 1 }, FailStopForeign),
  }

  // fraktor-added: the system of the bus stops its own subscriber and the watcher.
  action endHome: bool = all {
    state.home == HomeRuns,
    become({
      ...state,
      home: HomeEnded,
      isRegistered: false,
      watcher: stoppedWatcher(state.watcher),
      foreign: { ...state.foreign, isWatched: false },
    }, QUIET, EndHome),
  }

  // fraktor-added: nobody can stop the watcher once the bus is gone, so the drop does.
  action dropActorBus: bool = all {
    state.bus == Owned,
    become(withoutBus(state, false, stoppedWatcher(state.watcher)), QUIET, DropActorBus),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/event/Logging.scala:164-173
  action startForwarder: bool = all {
    state.stream.ownership == Owned,
    not(state.stream.hasForwarder),
    become(withForwarder(state, FORWARDER_STRONG_REFS), QUIET, StartForwarder),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/event/Logging.scala:168-171
  action publishUnhandled: bool = all {
    state.stream.ownership == Owned,
    become(state, { ...QUIET, debugDeliveries: if (state.stream.hasForwarder) 1 else 0 }, PublishUnhandled),
  }

  // fraktor-added: the owner drops the stream with its system.
  action dropStreamSystem: bool = all {
    state.stream.ownership == Owned,
    val strongRefs = state.stream.strongRefs - 1
    become({
      ...state,
      stream: { ...state.stream, ownership: Dropped, strongRefs: strongRefs },
      seen: contract::ownerLeaves(state.seen, strongRefs > 0),
    }, QUIET, DropStreamSystem),
  }

  // fraktor-added: next-state relation of the model.
  action step: bool = any {
    registerSubscriber,
    registerForeign,
    unsubscribeForeign,
    unsubscribeAllForeign,
    stopForeign,
    failStopForeign,
    endHome,
    dropActorBus,
    startForwarder,
    publishUnhandled,
    dropStreamSystem,
  }

  // fraktor-added: negative control (GAP-ES-012), a dropped bus that keeps its registration.
  action bugDropActorBusLeaksRegistration: bool = all {
    state.bus == Owned,
    become(withoutBus(state, state.isRegistered, stoppedWatcher(state.watcher)), QUIET,
      BugDropActorBusLeaksRegistration),
  }

  // fraktor-added: negative control (#2830), a dropped bus whose watcher runs on.
  action bugDropActorBusKeepsWatcher: bool = all {
    state.bus == Owned,
    become(withoutBus(state, false, state.watcher), QUIET, BugDropActorBusKeepsWatcher),
  }

  // fraktor-added: negative control (#2830), a stopped watcher is taken for one that watches.
  action bugRegisterForeignMarksUnwatched: bool = all {
    canRegisterForeign(state),
    become(withForeign(state, startedWatcher(state.watcher), true), QUIET, BugRegisterForeignMarksUnwatched),
  }

  // fraktor-added: negative control (#2830), a subscriber that has left the bus stays watched.
  action bugUnsubscribeForeignKeepsWatch: bool = all {
    state.foreign.isSubscribed,
    become(withoutForeign(state, state.foreign.isWatched), QUIET, BugUnsubscribeForeignKeepsWatch),
  }

  // fraktor-added: negative control (#2830), the panic of a listener reaches the system that stops the subscriber.
  action bugFailStopForeignEscapes: bool = all {
    state.foreign.isWatched,
    become(withForeignStopped(state, true, true), { ...QUIET, failureEscaped: true }, BugFailStopForeignEscapes),
  }

  // fraktor-added: negative control (GAP-ES-012), a forwarder that holds the stream strongly.
  action bugStartForwarderHoldsStrongRef: bool = all {
    state.stream.ownership == Owned,
    not(state.stream.hasForwarder),
    become(withForwarder(state, 1), QUIET, BugStartForwarderHoldsStrongRef),
  }

  // fraktor-added: no step has broken what the owner of the bus or of the stream relies on.
  val contractKept: bool = contract::contractHolds(state.seen)

  // fraktor-added: the termination callback holds the table weakly.
  val droppedBusReleasesRegistration: bool = state.bus == Dropped implies not(state.isRegistered)

  // fraktor-added: neither the system of the bus nor the live subscriber keeps the watcher.
  val droppedBusReleasesWatcher: bool =
    state.bus == Dropped implies not(isWatcherHeld(state) or state.foreign.isWatched)

  // fraktor-added: the forwarder holds the stream weakly.
  val droppedStreamReleasesTable: bool = state.stream.ownership == Dropped implies state.stream.strongRefs == 0

  // fraktor-added: a watch needs a watcher that runs, and the bus knows of it.
  val watchedByRunningWatcher: bool =
    state.foreign.isWatched implies (state.watcher == WatcherRuns and state.foreign.isMarked)

  // fraktor-added: the invariant that `quint verify` checks.
  val invariant: bool = and {
    contract::contractHolds(state.seen),
    droppedBusReleasesRegistration,
    droppedBusReleasesWatcher,
    droppedStreamReleasesTable,
    watchedByRunningWatcher,
  }

  // fraktor-added: a dropped bus releases the registration of its own subscriber.
  run droppedActorBusTest = init
    .then(registerSubscriber).expect(state.observed.actorRegistrationAlive)
    .then(dropActorBus).expect(not(state.observed.actorRegistrationAlive) and invariant)

  // fraktor-added: a dropped bus stops its watcher, and the live subscriber lets go of it.
  run droppedBusStopsWatcherTest = init
    .then(registerForeign).expect(state.observed.watcherRuns and state.observed.foreignMarked)
    .then(dropActorBus).expect(not(state.observed.watcherRuns or state.observed.watcherHeld) and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/event/EventBusSpec.scala:201-222
  run stoppedForeignLeavesTest = init
    .then(registerForeign).expect(state.observed.foreignSubscribed)
    .then(stopForeign).expect(not(state.observed.foreignSubscribed or state.observed.foreignMarked) and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/event/ActorClassificationUnsubscriber.scala:55-61
  run unsubscribedForeignIsReleasedTest = init
    .then(registerForeign).expect(state.observed.foreignWatched)
    .then(unsubscribeForeign).expect(state.foreign.isRunning and not(state.observed.foreignWatched) and invariant)
    .then(registerForeign).expect(state.observed.foreignWatched)
    .then(unsubscribeAllForeign).expect(state.foreign.isRunning and not(state.observed.foreignWatched) and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/event/EventBus.scala:419-422
  run endedHomeWatchesNobodyTest = init
    .then(registerForeign)
    .then(unsubscribeForeign).expect(state.observed.watcherRuns and not(state.observed.foreignMarked))
    .then(endHome).expect(state.observed.watcherHeld and not(state.observed.watcherRuns))
    .then(registerForeign).expect(state.observed.foreignSubscribed and not(state.observed.foreignMarked))
    .then(stopForeign).expect(state.observed.foreignSubscribed and invariant)
    .then(dropActorBus).expect(not(state.observed.watcherHeld) and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/event/ActorClassificationUnsubscriber.scala:67-72
  run failingListenerStaysAtHomeTest = init
    .then(registerForeign)
    .then(failStopForeign)
    .expect(state.observed.failuresReported == 1 and not(state.observed.failureEscaped) and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/event/Logging.scala:164-173
  run forwarderReleasesStreamTest = init
    .then(publishUnhandled).expect(state.observed.debugDeliveries == 0)
    .then(startForwarder)
    .then(publishUnhandled).expect(state.observed.debugDeliveries == 1 and state.observed.streamSubscriberAlive)
    .then(dropStreamSystem).expect(not(state.observed.streamSubscriberAlive) and invariant)

  // fraktor-added: the negative control breaks the release of the registration.
  run bugDropActorBusLeaksRegistrationTest = init
    .then(registerSubscriber).expect(invariant)
    .then(bugDropActorBusLeaksRegistration).expect(not(droppedBusReleasesRegistration) and not(invariant))

  // fraktor-added: the negative control breaks the release of the watcher.
  run bugDropActorBusKeepsWatcherTest = init
    .then(registerForeign).expect(invariant)
    .then(bugDropActorBusKeepsWatcher).expect(not(droppedBusReleasesWatcher) and not(invariant))

  // fraktor-added: the negative control breaks the contract.
  run bugRegisterForeignMarksUnwatchedTest = init
    .then(registerForeign)
    .then(unsubscribeForeign)
    .then(endHome).expect(invariant)
    .then(bugRegisterForeignMarksUnwatched).expect(state.seen.falselyWatched and not(contractKept) and not(invariant))

  // fraktor-added: the negative control breaks the release of the subscriber.
  run bugUnsubscribeForeignKeepsWatchTest = init
    .then(registerForeign).expect(invariant)
    .then(bugUnsubscribeForeignKeepsWatch).expect(not(watchedByRunningWatcher) and not(invariant))

  // fraktor-added: the negative control breaks the contract.
  run bugFailStopForeignEscapesTest = init
    .then(registerForeign).expect(invariant)
    .then(bugFailStopForeignEscapes).expect(state.seen.escaped and not(contractKept) and not(invariant))

  // fraktor-added: the negative control breaks the release of the stream.
  run bugForwarderStrongRefLeaksStreamTest = init
    .then(bugStartForwarderHoldsStrongRef)
    .then(publishUnhandled).expect(state.observed.debugDeliveries == 1 and invariant)
    .then(dropStreamSystem).expect(not(droppedStreamReleasesTable) and not(invariant))
}
