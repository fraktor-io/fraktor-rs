// SPDX-License-Identifier: Apache-2.0
// spec-kind: boundary
// spec-version: 0.2.0
//
// The provider of the actor references in the life of an actor system (#2500): the start
// selects and makes it beside a running scheduler, and the parent of a new actor asks it
// while the name is reserved.
//
// | spec | Rust |
// |---|---|
// | `start` | `ActorSystem::try_with_setup`, with `SystemProvider::select` |
// | `create` | `ActorSystem::actor_of_named`, with `ActorRefProvider::actor_of` |
// | `release` | `ActorSystem::terminate` |
// | `scheduler` | `LightArrayRevolverScheduler::is_closed` of the scheduler of the last start |
// | `name` | whether the parent refuses the name for another actor |
//
// One name is enough: the parent keeps a reservation for each name alone.
//
// The replay is crates/actor/testkit/tests/actor_ref_provider_lifecycle_mbt_test.rs.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: actor/src/main/scala/org/apache/pekko/actor/ActorSystem.scala:996-1011, actor/src/main/scala/org/apache/pekko/actor/ActorSystem.scala:1193-1196, actor/src/main/scala/org/apache/pekko/actor/dungeon/Children.scala:159-167, actor/src/main/scala/org/apache/pekko/actor/dungeon/Children.scala:308-348
// spec: actor-tests/src/test/scala/org/apache/pekko/actor/LocalActorRefProviderSpec.scala:133-165
// Differences: Pekko loads the class that the selection names. Rust loads no class by
// name, so a start gets a factory, and a selection without one fails as a class that is
// not found does.
module actor_ref_provider_lifecycle_rules {
  // fraktor-added: a flag for each broken promise.
  type Contract = { schedulerLeft: bool, providerReplaced: bool, nameLost: bool, askedUnreserved: bool }

  // fraktor-added: nobody has asked for a system.
  pure val initial: Contract =
    { schedulerLeft: false, providerReplaced: false, nameLost: false, askedUnreserved: false }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorSystem.scala:1007-1011
  pure def startFailed(c: Contract, schedulerRuns: bool): Contract =
    { ...c, schedulerLeft: c.schedulerLeft or schedulerRuns }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorSystem.scala:998-1006
  pure def startEnded(c: Contract, isLocalWanted: bool, isLocalUsed: bool): Contract =
    { ...c, providerReplaced: c.providerReplaced or (isLocalUsed and not(isLocalWanted)) }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/Children.scala:316-323
  pure def providerAsked(c: Contract, isReserved: bool): Contract =
    { ...c, askedUnreserved: c.askedUnreserved or not(isReserved) }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/Children.scala:327-335
  pure def creationFailed(c: Contract, isReserved: bool): Contract =
    { ...c, nameLost: c.nameLost or isReserved }

  // fraktor-added: every promise is kept.
  pure def contractHolds(c: Contract): bool =
    not(c.schedulerLeft or c.providerReplaced or c.nameLost or c.askedUnreserved)
}

module actor_ref_provider_lifecycle_boundary {
  import actor_ref_provider_lifecycle_rules as contract
  import actor_ref_provider_lifecycle_rules.contractHolds

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorSystem.scala:106-143
  type Selection = LocalSelection | RemoteSelection

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorSystem.scala:998-1006
  type Factory = NoFactory | FactoryMakes | FactoryFails | FactoryPanics

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorSystem.scala:1007-1011
  type System = NoSystem | Running | RefusedSelection | RefusedByFactory | Unwound

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorSystem.scala:996
  type Scheduler = NoScheduler | Open | Closed

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorSystem.scala:998-1006
  type Provider = NoProvider | LocalProvider | GivenProvider

  // fraktor-added: whether the factory was called, and whether the scheduler ran then.
  type FactoryCall = NotCalled | CalledBesideScheduler | CalledWithoutScheduler

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/Children.scala:159-167
  type Name = Free | Held

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/Children.scala:317-335
  type Answer = Creates | Refuses | Panics

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/Children.scala:308-348
  type Outcome = NoOutcome | Created | NameTaken | RefusedByProvider | ProviderUnwound

  // fraktor-added: whether the given provider was asked in the last creation, and what the
  // parent said about the name meanwhile.
  type Ask = NotAsked | AskedWhileHeld | AskedWhileFree

  // fraktor-added: one record: the last start, the last creation, and the contract.
  type State = {
    system: System,
    scheduler: Scheduler,
    provider: Provider,
    factoryCall: FactoryCall,
    name: Name,
    outcome: Outcome,
    ask: Ask,
    seen: contract::Contract,
  }

  // fraktor-added: the one state variable.
  var state: State

  // fraktor-added: nobody has asked for a system.
  pure val initial: State = {
    system: NoSystem,
    scheduler: NoScheduler,
    provider: NoProvider,
    factoryCall: NotCalled,
    name: Free,
    outcome: NoOutcome,
    ask: NotAsked,
    seen: contract::initial,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorSystem.scala:998-1011
  pure def systemOf(selection: Selection, factory: Factory): System =
    if (factory == FactoryMakes) Running
    else if (factory == FactoryFails) RefusedByFactory
    else if (factory == FactoryPanics) Unwound
    else if (selection == LocalSelection) Running
    else RefusedSelection

  // fraktor-added: the caller has the end of a start.
  pure def started(s: State, system: System, scheduler: Scheduler, selection: Selection, factory: Factory): State = {
    val isLocalUsed = system == Running and factory == NoFactory
    val seen =
      if (system == Running) contract::startEnded(s.seen, selection == LocalSelection, isLocalUsed)
      else contract::startFailed(s.seen, scheduler == Open)
    {
      system: system,
      scheduler: scheduler,
      provider: if (system != Running) NoProvider else if (isLocalUsed) LocalProvider else GivenProvider,
      factoryCall: if (factory == NoFactory) NotCalled else CalledBesideScheduler,
      name: Free,
      outcome: NoOutcome,
      ask: NotAsked,
      seen: seen,
    }
  }

  // fraktor-added: the given provider has been asked. The local one shows no call.
  pure def askOf(s: State): Ask = if (s.provider == GivenProvider) AskedWhileHeld else NotAsked

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/Children.scala:327-335
  pure def failed(s: State, outcome: Outcome, name: Name): State =
    { ...s, name: name, outcome: outcome, ask: askOf(s), seen: contract::creationFailed(s.seen, name == Held) }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/Children.scala:308-348
  pure def created(s: State, answer: Answer): State =
    if (s.name == Held) { ...s, outcome: NameTaken, ask: NotAsked }
    else if (answer == Refuses) failed(s, RefusedByProvider, Free)
    else if (answer == Panics) failed(s, ProviderUnwound, Free)
    else { ...s, name: Held, outcome: Created, ask: askOf(s), seen: contract::providerAsked(s.seen, true) }

  // fraktor-added: the first state.
  action init: bool = state' = initial

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorSystem.scala:996-1011
  action start(selection: Selection, factory: Factory): bool = {
    val system = systemOf(selection, factory)
    all {
      state.system != Running,
      state' = started(state, system, if (system == Running) Open else Closed, selection, factory),
    }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/Children.scala:308-348
  action create(answer: Answer): bool = all {
    state.system == Running,
    answer == Creates or state.provider == GivenProvider,
    state' = created(state, answer),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorSystem.scala:1193-1196
  action release: bool = all {
    state.system == Running,
    state' = { ...initial, scheduler: Closed, seen: state.seen },
  }

  // fraktor-added: next-state relation of the model.
  action step: bool = {
    nondet selection = Set(LocalSelection, RemoteSelection).oneOf()
    nondet factory = Set(NoFactory, FactoryMakes, FactoryFails, FactoryPanics).oneOf()
    nondet answer = Set(Creates, Refuses, Panics).oneOf()
    any { start(selection, factory), create(answer), release }
  }

  // fraktor-added: negative control, a start whose provider cannot be made leaves its
  // scheduler running.
  action mutantStartLeavesTheScheduler(broken: Factory): bool = all {
    state.system != Running,
    state' = started(state, systemOf(RemoteSelection, broken), Open, RemoteSelection, broken),
  }

  // fraktor-added: negative control, the local provider steps in for a selection without a
  // factory.
  action mutantStartFallsBack: bool = all {
    state.system != Running,
    state' = started(state, Running, Open, RemoteSelection, NoFactory),
  }

  // fraktor-added: negative control, a name stays reserved after the provider refused.
  action mutantRefusalKeepsTheName: bool = all {
    state.provider == GivenProvider,
    state.name == Free,
    state' = failed(state, RefusedByProvider, Held),
  }

  // fraktor-added: negative control, a name stays reserved after the provider unwound.
  action mutantUnwindKeepsTheName: bool = all {
    state.provider == GivenProvider,
    state.name == Free,
    state' = failed(state, ProviderUnwound, Held),
  }

  // fraktor-added: negative control, the parent reserves the name after the provider has
  // answered.
  action mutantAskComesFirst: bool = all {
    state.provider == GivenProvider,
    state.name == Free,
    state' = {
      ...state,
      name: Held,
      outcome: Created,
      ask: AskedWhileFree,
      seen: contract::providerAsked(state.seen, false),
    },
  }

  // fraktor-added: the walks of `mutantStartLeavesTheScheduler`.
  action mutantStepStartLeavesTheScheduler: bool = {
    nondet broken = Set(NoFactory, FactoryFails, FactoryPanics).oneOf()
    any { step, mutantStartLeavesTheScheduler(broken) }
  }

  // fraktor-added: the walks of `mutantStartFallsBack`.
  action mutantStepStartFallsBack: bool = any { step, mutantStartFallsBack }

  // fraktor-added: the walks of `mutantRefusalKeepsTheName`.
  action mutantStepRefusalKeepsTheName: bool = any { step, mutantRefusalKeepsTheName }

  // fraktor-added: the walks of `mutantUnwindKeepsTheName`.
  action mutantStepUnwindKeepsTheName: bool = any { step, mutantUnwindKeepsTheName }

  // fraktor-added: the walks of `mutantAskComesFirst`.
  action mutantStepAskComesFirst: bool = any { step, mutantAskComesFirst }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorSystem.scala:996-1011
  val schedulerLivesWithTheSystem: bool = (state.scheduler == Open) == (state.system == Running)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorSystem.scala:996-1006
  val factoryRunsBesideTheScheduler: bool = state.factoryCall != CalledWithoutScheduler

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/Children.scala:317-335
  val onlyAnActorKeepsTheName: bool =
    (state.outcome == RefusedByProvider or state.outcome == ProviderUnwound) implies state.name == Free

  // fraktor-added: only a running system has a provider or a name in use.
  val onlyARunningSystemCreates: bool = and {
    (state.system == Running) == (state.provider != NoProvider),
    state.name == Held implies state.system == Running,
  }

  // fraktor-added: the promises to the caller, and what they rest on.
  val invariant: bool = and {
    contractHolds(state.seen),
    schedulerLivesWithTheSystem,
    factoryRunsBesideTheScheduler,
    onlyAnActorKeepsTheName,
    onlyARunningSystemCreates,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorSystem.scala:1007-1011
  run aStartWithoutAProviderClosesTheSchedulerTest = init
    .then(start(RemoteSelection, NoFactory)).expect(state.system == RefusedSelection and invariant)
    .then(start(RemoteSelection, FactoryFails)).expect(state.system == RefusedByFactory and invariant)
    .then(start(LocalSelection, FactoryPanics)).expect(state.system == Unwound and state.scheduler == Closed and invariant)
    .then(start(LocalSelection, NoFactory)).expect(state.provider == LocalProvider and state.scheduler == Open and invariant)
    .then(release).expect(state.scheduler == Closed and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/Children.scala:327-335
  run aProviderThatFailsFreesTheNameTest = init
    .then(start(RemoteSelection, FactoryMakes)).expect(state.provider == GivenProvider and invariant)
    .then(create(Refuses)).expect(state.outcome == RefusedByProvider and state.name == Free and invariant)
    .then(create(Panics)).expect(state.outcome == ProviderUnwound and state.name == Free and invariant)
    .then(create(Creates)).expect(state.outcome == Created and state.ask == AskedWhileHeld and invariant)
    .then(create(Creates)).expect(state.outcome == NameTaken and state.ask == NotAsked and invariant)

  // fraktor-added: the negative control breaks the first promise.
  run mutantStartLeavesTheSchedulerTest = init
    .then(mutantStartLeavesTheScheduler(FactoryFails)).expect(state.seen.schedulerLeft and not(invariant))

  // fraktor-added: the negative control breaks the second promise.
  run mutantStartFallsBackTest = init
    .then(mutantStartFallsBack).expect(state.seen.providerReplaced and not(invariant))

  // fraktor-added: the negative control breaks the third promise.
  run mutantRefusalKeepsTheNameTest = init
    .then(start(RemoteSelection, FactoryMakes)).then(mutantRefusalKeepsTheName)
    .expect(state.seen.nameLost and not(invariant))

  // fraktor-added: the negative control breaks the third promise.
  run mutantUnwindKeepsTheNameTest = init
    .then(start(RemoteSelection, FactoryMakes)).then(mutantUnwindKeepsTheName)
    .expect(state.seen.nameLost and not(invariant))

  // fraktor-added: the negative control breaks the fourth promise.
  run mutantAskComesFirstTest = init
    .then(start(RemoteSelection, FactoryMakes)).then(mutantAskComesFirst)
    .expect(state.seen.askedUnreserved and not(invariant))
}
