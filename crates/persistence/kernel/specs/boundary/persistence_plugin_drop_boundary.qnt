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
// Three more places hold such values for the user alone: the overrides of a configuration, which share them
// with the setup that is made from them, the result of a command in the test kit, and the stack of its
// processing policies. They have no part in the life of a system, so the model lets the test hold one of them
// in place of a system.
//
// So each value is dropped by itself, and its panic stays inside. The owner ends as if no drop had
// failed. Only the panic of an actor's behavior is an `Error`, because the kernel publishes it like a
// failure of `postStop`.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: persistence/src/main/scala/org/apache/pekko/persistence/Persistence.scala:255-266, persistence/src/main/scala/org/apache/pekko/persistence/Persistence.scala:386-451, persistence/src/main/scala/org/apache/pekko/persistence/PersistencePlugin.scala:57-81, persistence/src/main/scala/org/apache/pekko/persistence/state/DurableStateStoreRegistry.scala:57-107, persistence/src/main/scala/org/apache/pekko/persistence/journal/EventAdapters.scala:32-108, persistence/src/main/scala/org/apache/pekko/persistence/Eventsourced.scala:222-236, persistence-testkit/src/main/scala/org/apache/pekko/persistence/testkit/internal/DurableStateBehaviorTestKitImpl.scala:47-77, persistence-testkit/src/main/scala/org/apache/pekko/persistence/testkit/ProcessingPolicy.scala:93-135
// spec: persistence/src/test/scala/org/apache/pekko/persistence/journal/InmemEventAdaptersSpec.scala:63-83, persistence/src/test/scala/org/apache/pekko/persistence/PersistentActorBoundedStashingSpec.scala:164-194
// Differences: a value may fail as it is dropped, which the garbage collector never does.
module persistence_plugin_drop_rules {
  // fraktor-added: a part of what the user gives. The setup holds two plugin factories, two adapter
  // factories, one response and two store factories. `Member` is the behavior and the response of an actor.
  type Part = PluginFactories | AdapterFactories | Response | StoreFactories | Adapters | Stores | Member

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/Persistence.scala:255-266
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-testkit/src/main/scala/org/apache/pekko/persistence/testkit/internal/DurableStateBehaviorTestKitImpl.scala:47-77
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-testkit/src/main/scala/org/apache/pekko/persistence/testkit/ProcessingPolicy.scala:93-135
  // fraktor-added: what holds values for the user alone.
  type Owner = Overrides | CommandResult | CommandResultWithReply | PolicyStack

  // fraktor-added: what the owners show outside, and what the history of the walk asks of them. `made`
  // holds the parts that exist or existed, `gone` those whose values were each dropped once, and
  // `cutShort` those that lost some of their values, or one of them twice. An owner of the user alone has
  // `owned` values until nobody holds them, and has let `released` of them go. `escaped` tells whether the
  // panic of one of them has left its drop.
  type Contract = {
    setupIsHeld: bool,
    systemRuns: bool,
    made: Set[Part],
    gone: Set[Part],
    cutShort: Set[Part],
    errors: int,
    othersRun: bool,
    isOwned: bool,
    owned: int,
    released: int,
    escaped: bool,
  }

  // fraktor-added: the owners of the user alone.
  pure val OWNERS: Set[Owner] = Set(Overrides, CommandResult, CommandResultWithReply, PolicyStack)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/Persistence.scala:255-266
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-testkit/src/main/scala/org/apache/pekko/persistence/testkit/internal/DurableStateBehaviorTestKitImpl.scala:47-77
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-testkit/src/main/scala/org/apache/pekko/persistence/testkit/ProcessingPolicy.scala:93-135
  // fraktor-added: how many values the test gives to an owner. The overrides have the factories of two plugins
  // and two stores, and a response. A result has the command, the state and maybe the reply. The stack has a
  // policy and the conditions of two counted policies on top of it.
  pure def valuesOf(owner: Owner): int = match owner {
    | Overrides => 5
    | CommandResult => 2
    | CommandResultWithReply => 3
    | PolicyStack => 3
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

  // fraktor-added: an owner keeps its values as long as somebody holds them.
  pure def ownerKeepsItsValues(c: Contract): bool = c.isOwned implies c.released == 0

  // fraktor-added: an owner takes each of its values with it.
  pure def ownerLeavesNothing(c: Contract): bool = c.isOwned or c.released == c.owned

  // fraktor-added: whoever drops an owner never hears of the panic of a value.
  pure def panicStaysInside(c: Contract): bool = not(c.escaped)

  // fraktor-added: all nine rules together.
  pure def contractHolds(c: Contract): bool = and {
    everyValueGoesOnce(c),
    noValueGoesEarly(c),
    noValueStays(c),
    actorLeavesNothing(c),
    onlyBehaviorIsAnError(c),
    systemGoesOn(c),
    ownerKeepsItsValues(c),
    ownerLeavesNothing(c),
    panicStaysInside(c),
  }
}

module persistence_plugin_drop_boundary {
  import persistence_plugin_drop_rules.*

  // fraktor-added: whether the test still holds its setup.
  type Handle = Held | Released

  // fraktor-added: the life of the actor system that gets the setup.
  type System = Waiting | Running | Ended

  // fraktor-added: who holds the values of an owner of the user alone. The overrides share them with the setup
  // that is made from them, and each of the two may go first.
  type Tenure = Nobody | Alone(Owner) | WithSetup | SetupAlone | Left(Owner)

  // fraktor-added: the input that a replay gives to the test, to the system, to an actor or to an owner of the
  // user alone.
  type Action =
    | Init
    | Start
    | LookUpAdapters
    | LookUpStores
    | StartPlugins
    | RunActor
    | Release
    | End
    | Hold({ owner: Owner })
    | MakeSetup
    | LetGo
    | LetSetupGo
    | Rest

  // fraktor-added: the owners, and what the drops have shown so far.
  type State = {
    handle: Handle,
    system: System,
    made: Set[Part],
    gone: Set[Part],
    cutShort: Set[Part],
    errors: int,
    othersRun: bool,
    tenure: Tenure,
    released: int,
    escaped: bool,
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
    tenure: Nobody,
    released: 0,
    escaped: false,
  }

  // fraktor-added: whether somebody still holds the values of an owner.
  pure def isOwned(tenure: Tenure): bool = match tenure {
    | Nobody => false
    | Alone(_) => true
    | WithSetup => true
    | SetupAlone => true
    | Left(_) => false
  }

  // fraktor-added: how many values the owner of this walk has got.
  pure def ownedBy(tenure: Tenure): int = match tenure {
    | Nobody => 0
    | Alone(owner) => valuesOf(owner)
    | WithSetup => valuesOf(Overrides)
    | SetupAlone => valuesOf(Overrides)
    | Left(owner) => valuesOf(owner)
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
    isOwned: isOwned(s.tenure),
    owned: ownedBy(s.tenure),
    released: s.released,
    escaped: s.escaped,
  }

  // fraktor-added: the values of `parts` go one after the other.
  pure def dropped(s: State, parts: Set[Part]): State = { ...s, gone: s.gone.union(parts) }

  // fraktor-added: the shared values go once neither the test nor the system has them.
  pure def settled(s: State): State =
    if (s.handle == Held or s.system == Running) s else dropped(s, SHARED)

  // fraktor-added: the system takes what it made with it.
  pure def ended(s: State): State =
    settled(dropped({ ...s, system: Ended }, s.made.intersect(OF_SYSTEM)))

  // fraktor-added: the last one who held the values of `owner` is gone.
  pure def emptied(s: State, owner: Owner): State =
    { ...s, tenure: Left(owner), released: valuesOf(owner), escaped: false }

  // fraktor-added: sets the state and the label of a replay.
  action take(a: Action, s: State): bool = all { state' = s, lastAction' = a }

  // fraktor-added: the test has a setup.
  action init: bool = take(Init, initial)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/Persistence.scala:255-266
  // fraktor-added: a system gets the setup.
  action start: bool = all {
    state.tenure == Nobody,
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
    state.tenure == Nobody,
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

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/Persistence.scala:255-266
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-testkit/src/main/scala/org/apache/pekko/persistence/testkit/internal/DurableStateBehaviorTestKitImpl.scala:47-77
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-testkit/src/main/scala/org/apache/pekko/persistence/testkit/ProcessingPolicy.scala:93-135
  // fraktor-added: in place of a system, the test makes overrides, runs a command, or sets policies.
  action hold(owner: Owner): bool = all {
    state == initial,
    take(Hold({ owner: owner }), { ...state, tenure: Alone(owner) }),
  }

  // fraktor-added: any owner.
  action holdAny: bool = {
    nondet owner = OWNERS.oneOf()
    hold(owner)
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/Persistence.scala:255-266
  // fraktor-added: the overrides and a configuration give a setup.
  action makeSetup: bool = all {
    state.tenure == Alone(Overrides),
    take(MakeSetup, { ...state, tenure: WithSetup }),
  }

  // fraktor-added: the test drops the overrides or the result, or resets the policies.
  action letGo: bool = match state.tenure {
    | Nobody => all { false, take(LetGo, state) }
    | Alone(owner) => take(LetGo, emptied(state, owner))
    | WithSetup => take(LetGo, { ...state, tenure: SetupAlone })
    | SetupAlone => all { false, take(LetGo, state) }
    | Left(_) => all { false, take(LetGo, state) }
  }

  // fraktor-added: the test drops the setup that was made from the overrides.
  action letSetupGo: bool = match state.tenure {
    | Nobody => all { false, take(LetSetupGo, state) }
    | Alone(_) => all { false, take(LetSetupGo, state) }
    | WithSetup => take(LetSetupGo, { ...state, tenure: Alone(Overrides) })
    | SetupAlone => take(LetSetupGo, emptied(state, Overrides))
    | Left(_) => all { false, take(LetSetupGo, state) }
  }

  // fraktor-added: stutters once the values of the owner are gone.
  action restOfOwner: bool = all {
    state.tenure != Nobody,
    not(isOwned(state.tenure)),
    take(Rest, state),
  }

  // fraktor-added: the life of a setup and its system, which the replay of the kernel walks through.
  action pluginStep: bool = any { start, lookUpAdapters, lookUpStores, startPlugins, runActor, release, end, rest }

  // fraktor-added: the life of an owner of the user alone, which the replay of the bundle and the test kit walks
  // through.
  action ownerStep: bool = any { holdAny, makeSetup, letGo, letSetupGo, restOfOwner }

  // fraktor-added: next-state relation of the model.
  action step: bool = any { pluginStep, ownerStep }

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

  // fraktor-added: `ownerKeepsItsValues` of the contract in the current state.
  val ownerKeepsItsValuesNow: bool = ownerKeepsItsValues(view(state))

  // fraktor-added: `ownerLeavesNothing` of the contract in the current state.
  val ownerLeavesNothingNow: bool = ownerLeavesNothing(view(state))

  // fraktor-added: `panicStaysInside` of the contract in the current state.
  val panicStaysInsideNow: bool = panicStaysInside(view(state))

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

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/Persistence.scala:255-266
  // fraktor-added: nobody makes a setup from the overrides.
  run overridesAreUnusedTest = init
    .then(hold(Overrides))
    .then(letGo)
    .expect(state.released == 5 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/Persistence.scala:255-266
  // fraktor-added: the setup outlives the overrides that it is made from.
  run overridesEndFirstTest = init
    .then(hold(Overrides))
    .then(makeSetup)
    .then(letGo)
    .expect(state.released == 0 and invariant)
    .then(letSetupGo)
    .expect(state.released == 5 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/Persistence.scala:255-266
  // fraktor-added: the overrides outlive the setup.
  run overridesEndLastTest = init
    .then(hold(Overrides))
    .then(makeSetup)
    .then(letSetupGo)
    .expect(state.released == 0 and invariant)
    .then(letGo)
    .expect(state.released == 5 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-testkit/src/main/scala/org/apache/pekko/persistence/testkit/internal/DurableStateBehaviorTestKitImpl.scala:47-77
  // fraktor-added: the test drops the result of a command.
  run resultEndsTest = init
    .then(hold(CommandResult))
    .expect(state.released == 0 and invariant)
    .then(letGo)
    .expect(state.released == 2 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-testkit/src/main/scala/org/apache/pekko/persistence/testkit/internal/DurableStateBehaviorTestKitImpl.scala:47-77
  // fraktor-added: the test drops the result of a command that was answered.
  run resultWithReplyEndsTest = init
    .then(hold(CommandResultWithReply))
    .expect(state.released == 0 and invariant)
    .then(letGo)
    .expect(state.released == 3 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-testkit/src/main/scala/org/apache/pekko/persistence/testkit/ProcessingPolicy.scala:93-135
  // fraktor-added: the test resets its policies.
  run policiesEndTest = init
    .then(hold(PolicyStack))
    .expect(state.released == 0 and invariant)
    .then(letGo)
    .expect(state.released == 3 and invariant)
}
