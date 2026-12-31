// SPDX-License-Identifier: Apache-2.0
// spec-kind: boundary
// spec-version: 0.2.0
//
// Boundary between the owners of the persistence plugins of a user and the drops of the factories,
// the event adapters, the durable state stores and the overflow response in them (#3974).
//
// The user hands a setup to an actor system. It holds the factories of two plugins, of two event
// adapters and of two durable state stores, and the response for a command that finds the stash full.
// The setup and the system share them. The system alone owns the adapters and the stores that it makes
// from them. A persistent actor owns its behavior and a response of its own. Pekko leaves all of them to
// the garbage collector. Rust drops them with their last owner, and each may own a value of the user
// whose `Drop` panics. Every one of this model does. Dropped in one go, the second panic would end the
// process.
//
// So each value is dropped by itself, and its panic stays inside. The owner ends as if no drop had
// failed. Only the panic of an actor's behavior is an `Error`, because the kernel publishes it like a
// failure of `postStop`.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: persistence/src/main/scala/org/apache/pekko/persistence/Persistence.scala:255-266, persistence/src/main/scala/org/apache/pekko/persistence/Persistence.scala:386-451, persistence/src/main/scala/org/apache/pekko/persistence/PersistencePlugin.scala:57-81, persistence/src/main/scala/org/apache/pekko/persistence/state/DurableStateStoreRegistry.scala:57-107, persistence/src/main/scala/org/apache/pekko/persistence/journal/EventAdapters.scala:32-108, persistence/src/main/scala/org/apache/pekko/persistence/Eventsourced.scala:222-236
// spec: persistence/src/test/scala/org/apache/pekko/persistence/journal/InmemEventAdaptersSpec.scala:63-83, persistence/src/test/scala/org/apache/pekko/persistence/PersistentActorBoundedStashingSpec.scala:164-194
// Differences: a value may fail as it is dropped, which the garbage collector never does.
module persistence_plugin_drop_rules {
  // fraktor-added: a part of what the user gives. The setup holds two plugin factories, two adapter
  // factories, one response and two store factories. `Member` is the behavior and the response of an actor.
  type Part = PluginFactories | AdapterFactories | Response | StoreFactories | Adapters | Stores | Member

  // fraktor-added: what the owners show outside, and what the history of the walk asks of them. `made`
  // holds the parts that exist or existed, `gone` those whose values were each dropped once, and
  // `cutShort` those that lost some of their values, or one of them twice.
  type Contract = {
    setupIsHeld: bool,
    systemRuns: bool,
    made: Set[Part],
    gone: Set[Part],
    cutShort: Set[Part],
    errors: int,
    othersRun: bool,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/Persistence.scala:255-266
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/state/DurableStateStoreRegistry.scala:57-83
  // fraktor-added: what the setup shares with its system.
  pure val SHARED: Set[Part] = Set(PluginFactories, AdapterFactories, Response, StoreFactories)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/Persistence.scala:437-451
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/PersistencePlugin.scala:57-81
  // fraktor-added: what the system makes from the factories and keeps.
  pure val OF_SYSTEM: Set[Part] = Set(Adapters, Stores)

  // fraktor-added: the values of a part go together, each of them once, and only if they were there.
  pure def everyValueGoesOnce(c: Contract): bool = and {
    c.cutShort == Set(),
    c.gone.subseteq(c.made),
  }

  // fraktor-added: the end of one of two owners drops nothing that the other one still has.
  pure def noValueGoesEarly(c: Contract): bool = and {
    (c.setupIsHeld or c.systemRuns) implies c.gone.intersect(SHARED) == Set(),
    c.systemRuns implies c.gone.intersect(OF_SYSTEM) == Set(),
  }

  // fraktor-added: the last owner takes all values with it.
  pure def noValueStays(c: Contract): bool = and {
    c.setupIsHeld or c.systemRuns or c.made.intersect(SHARED).subseteq(c.gone),
    c.systemRuns or c.made.intersect(OF_SYSTEM).subseteq(c.gone),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/Eventsourced.scala:222-236
  // fraktor-added: a stopped actor leaves neither its behavior nor its response.
  pure def actorLeavesNothing(c: Contract): bool = Member.in(c.made) implies Member.in(c.gone)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/FaultHandling.scala:254-257
  // fraktor-added: the behavior that panics as its actor stops is an `Error`, and no other value is.
  pure def onlyBehaviorIsAnError(c: Contract): bool = c.errors == (if (Member.in(c.made)) 1 else 0)

  // fraktor-added: the end of an owner never ends the process.
  pure def systemGoesOn(c: Contract): bool = c.othersRun

  // fraktor-added: all six rules together.
  pure def contractHolds(c: Contract): bool = and {
    everyValueGoesOnce(c),
    noValueGoesEarly(c),
    noValueStays(c),
    actorLeavesNothing(c),
    onlyBehaviorIsAnError(c),
    systemGoesOn(c),
  }
}

module persistence_plugin_drop_boundary {
  import persistence_plugin_drop_rules.*

  // fraktor-added: whether the test still holds its setup.
  type Handle = Held | Released

  // fraktor-added: the life of the actor system that gets the setup.
  type System = Waiting | Running | Ended

  // fraktor-added: the input that a replay gives to the test, to the system or to an actor.
  type Action = Init | Start | LookUpAdapters | LookUpStores | StartPlugins | RunActor | Release | End | Rest

  // fraktor-added: the two owners, and what the drops have shown so far.
  type State = {
    handle: Handle,
    system: System,
    made: Set[Part],
    gone: Set[Part],
    cutShort: Set[Part],
    errors: int,
    othersRun: bool,
  }

  // fraktor-added: the single state variable.
  var state: State

  // fraktor-added: names the step for the replay.
  var lastAction: Action

  // fraktor-added: the test has a setup, and no system has it yet.
  pure val initial: State = {
    handle: Held,
    system: Waiting,
    made: SHARED,
    gone: Set(),
    cutShort: Set(),
    errors: 0,
    othersRun: true,
  }

  // fraktor-added: projects the state into the boundary contract.
  pure def view(s: State): Contract = {
    setupIsHeld: s.handle == Held,
    systemRuns: s.system == Running,
    made: s.made,
    gone: s.gone,
    cutShort: s.cutShort,
    errors: s.errors,
    othersRun: s.othersRun,
  }

  // fraktor-added: the values of `parts` go one after the other.
  pure def dropped(s: State, parts: Set[Part]): State = { ...s, gone: s.gone.union(parts) }

  // fraktor-added: the shared values go once neither the test nor the system has them.
  pure def settled(s: State): State =
    if (s.handle == Held or s.system == Running) s else dropped(s, SHARED)

  // fraktor-added: the system takes what it made with it.
  pure def ended(s: State): State =
    settled(dropped({ ...s, system: Ended }, s.made.intersect(OF_SYSTEM)))

  // fraktor-added: sets the state and the label of a replay.
  action take(a: Action, s: State): bool = all { state' = s, lastAction' = a }

  // fraktor-added: the test has a setup.
  action init: bool = take(Init, initial)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/Persistence.scala:255-266
  // fraktor-added: a system gets the setup.
  action start: bool = all {
    state.handle == Held,
    state.system == Waiting,
    take(Start, { ...state, system: Running }),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/Persistence.scala:298-311
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/journal/EventAdapters.scala:75-108
  // fraktor-added: somebody asks for the adapters of the journal. The first one makes them.
  action lookUpAdapters: bool = all {
    state.system == Running,
    take(LookUpAdapters, { ...state, made: state.made.union(Set(Adapters)) }),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/state/DurableStateStoreRegistry.scala:94-96
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/PersistencePlugin.scala:57-81
  // fraktor-added: somebody asks for both stores. The first one makes them.
  action lookUpStores: bool = all {
    state.system == Running,
    take(LookUpStores, { ...state, made: state.made.union(Set(Stores)) }),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/Persistence.scala:362-384
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/Persistence.scala:437-451
  // fraktor-added: the journal, which has the adapters, and the snapshot store start.
  action startPlugins: bool = all {
    state.system == Running,
    take(StartPlugins, { ...state, made: state.made.union(Set(Adapters)) }),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/Eventsourced.scala:222-236
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/FaultHandling.scala:254-257
  // fraktor-added: a persistent actor with a response of its own starts, recovers from the journal and stops.
  // The kernel publishes the panic of its behavior.
  action runActor: bool = all {
    state.system == Running,
    not(Member.in(state.made)),
    take(RunActor, dropped({ ...state, made: state.made.union(Set(Adapters, Member)), errors: state.errors + 1 }, Set(Member))),
  }

  // fraktor-added: the test drops its setup.
  action release: bool = all {
    state.handle == Held,
    take(Release, settled({ ...state, handle: Released })),
  }

  // fraktor-added: the system terminates, and the test drops it.
  action end: bool = all {
    state.system == Running,
    take(End, ended(state)),
  }

  // fraktor-added: stutters once no owner is left.
  action rest: bool = all { state.handle == Released, state.system != Running, take(Rest, state) }

  // fraktor-added: next-state relation of the model.
  action step: bool = any { start, lookUpAdapters, lookUpStores, startPlugins, runActor, release, end, rest }

  // fraktor-added: `everyValueGoesOnce` of the contract in the current state.
  val everyValueGoesOnceNow: bool = everyValueGoesOnce(view(state))

  // fraktor-added: `noValueGoesEarly` of the contract in the current state.
  val noValueGoesEarlyNow: bool = noValueGoesEarly(view(state))

  // fraktor-added: `noValueStays` of the contract in the current state.
  val noValueStaysNow: bool = noValueStays(view(state))

  // fraktor-added: `actorLeavesNothing` of the contract in the current state.
  val actorLeavesNothingNow: bool = actorLeavesNothing(view(state))

  // fraktor-added: `onlyBehaviorIsAnError` of the contract in the current state.
  val onlyBehaviorIsAnErrorNow: bool = onlyBehaviorIsAnError(view(state))

  // fraktor-added: `systemGoesOn` of the contract in the current state.
  val systemGoesOnNow: bool = systemGoesOn(view(state))

  // fraktor-added: invariant checked by `quint verify`.
  val invariant: bool = and {
    contractHolds(view(state)),
    state.system == Waiting implies state.made == SHARED,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/Persistence.scala:437-451
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/PersistencePlugin.scala:57-81
  // fraktor-added: the system is the last owner of everything.
  run systemEndsLastTest = init
    .then(start)
    .then(lookUpStores)
    .then(startPlugins)
    .then(release)
    .expect(state.gone == Set())
    .then(end)
    .expect(state.gone == SHARED.union(OF_SYSTEM) and invariant)

  // fraktor-added: the setup outlives the system, which takes only what it made.
  run setupEndsLastTest = init
    .then(start)
    .then(lookUpAdapters)
    .then(lookUpStores)
    .then(end)
    .expect(state.gone == OF_SYSTEM and invariant)
    .then(release)
    .expect(state.gone == SHARED.union(OF_SYSTEM) and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/PersistencePlugin.scala:57-81
  // fraktor-added: a second look-up makes nothing.
  run secondLookUpMakesNothingTest = init
    .then(start)
    .then(lookUpAdapters)
    .then(lookUpAdapters)
    .then(lookUpStores)
    .then(lookUpStores)
    .then(startPlugins)
    .then(release)
    .then(end)
    .expect(state.gone == SHARED.union(OF_SYSTEM) and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/Eventsourced.scala:222-236
  // fraktor-added: a persistent actor stops while the plugins go on.
  run actorStopsTest = init
    .then(start)
    .then(runActor)
    .expect(state.gone == Set(Member) and state.errors == 1 and invariant)
    .then(release)
    .then(end)
    .expect(state.gone == SHARED.union(Set(Adapters, Member)) and invariant)

  // fraktor-added: nobody asks for an adapter or a store.
  run nothingIsMadeTest = init
    .then(start)
    .then(end)
    .expect(state.gone == Set() and invariant)
    .then(release)
    .expect(state.gone == SHARED and invariant)

  // fraktor-added: nobody starts a system.
  run setupIsUnusedTest = init
    .then(release)
    .expect(state.gone == SHARED and invariant)
}
