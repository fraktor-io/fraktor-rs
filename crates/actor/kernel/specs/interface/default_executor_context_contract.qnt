// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// spec-version: 0.2.0
//
// Which dispatchers run on the execution context that a system was given, and
// which of them cannot be configured.
//
// Pekko always has its fork-join executor. A platform of fraktor may have no
// threads, so there `fork-join-executor` is a name that nothing can make, as
// the name of a missing class is in Pekko. A system without a context on such
// a platform is driven by its caller and is no part of this contract.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: actor/src/main/scala/org/apache/pekko/dispatch/AbstractDispatcher.scala:410-449, actor/src/main/scala/org/apache/pekko/dispatch/AbstractDispatcher.scala:602-624, actor/src/main/scala/org/apache/pekko/dispatch/Dispatchers.scala:126-136, actor/src/main/scala/org/apache/pekko/dispatch/Dispatchers.scala:149-232, actor/src/main/resources/reference.conf:388-400, actor/src/main/resources/reference.conf:641-651
// spec: actor-tests/src/test/scala/org/apache/pekko/actor/ActorSystemDispatcherSpec.scala:53-98, actor-tests/src/test/scala/org/apache/pekko/actor/ActorSystemDispatcherSpec.scala:121-150
// Differences: none.
module default_executor_context_contract {
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/dispatch/Dispatchers.scala:64
  pure val DEFAULT = "default"

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/dispatch/Dispatchers.scala:77
  pure val INTERNAL = "internal"

  // fraktor-added: a dispatcher with a section of its own.
  pure val WORKER = "worker"

  // fraktor-added: every dispatcher of the model.
  pure val DISPATCHERS = Set(DEFAULT, INTERNAL, WORKER)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/dispatch/AbstractDispatcher.scala:441-446
  type Section = NamesNone | NamesDefaultExecutor | NamesForkJoin

  // fraktor-added: whether the system was given a context, and what makes its other executors. The default
  // dispatcher may have a configurator that was registered for it (`Dispatchers.scala:212-213`).
  type Host = WithoutContext | WithContext | WithRegisteredDefault | WithoutThreads

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/actor/ActorSystemDispatcherSpec.scala:70
  type Place = Nowhere | GivenContext | OwnThreads | Refused

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/actor/ActorSystemDispatcherSpec.scala:128-136
  type Setup = { host: Host, internalIsDefault: bool, default: Section, worker: Section }

  // fraktor-added: how the system was made, and where the last actor of each dispatcher ran.
  type State = { setup: Setup, ran: str -> Place }

  // fraktor-added: the one state variable.
  var state: State

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/dispatch/Dispatchers.scala:218-232
  pure def merged(own: Section, fallback: Section): Section =
    if (own == NamesNone) fallback else own

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/resources/reference.conf:388
  pure def sectionOf(setup: Setup, dispatcher: str): Section = {
    val default = merged(setup.default, NamesDefaultExecutor)
    if (dispatcher == WORKER) merged(setup.worker, default)
    else if (dispatcher == INTERNAL and not(setup.internalIsDefault)) NamesForkJoin
    else default
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/dispatch/Dispatchers.scala:159-196
  pure def isRegistered(setup: Setup, dispatcher: str): bool = and {
    setup.host == WithRegisteredDefault,
    dispatcher == DEFAULT or (dispatcher == INTERNAL and setup.internalIsDefault),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/dispatch/AbstractDispatcher.scala:426-448
  pure def configured(setup: Setup, dispatcher: str): Place =
    if (isRegistered(setup, dispatcher)) OwnThreads
    else if (setup.host != WithoutContext and sectionOf(setup, dispatcher) == NamesDefaultExecutor) GivenContext
    else if (setup.host == WithoutThreads) Refused
    else OwnThreads

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/dispatch/Dispatchers.scala:129-136
  pure def starts(setup: Setup): bool =
    configured(setup, DEFAULT) != Refused and configured(setup, INTERNAL) != Refused

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/dispatch/Dispatchers.scala:149
  pure def placeOf(setup: Setup, dispatcher: str): Place =
    if (starts(setup)) configured(setup, dispatcher) else Refused

  // fraktor-added: a system that was made with `setup`. One that does not start refuses every actor.
  action start(setup: Setup): bool =
    state' = { setup: setup, ran: DISPATCHERS.mapBy(_ => if (starts(setup)) Nowhere else Refused) }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/actor/ActorSystemDispatcherSpec.scala:126-132
  action init: bool = {
    nondet host = Set(WithoutContext, WithContext, WithRegisteredDefault, WithoutThreads).oneOf()
    nondet internalIsDefault = Set(true, false).oneOf()
    nondet default = Set(NamesNone, NamesDefaultExecutor, NamesForkJoin).oneOf()
    nondet worker = Set(NamesNone, NamesDefaultExecutor, NamesForkJoin).oneOf()
    start({ host: host, internalIsDefault: internalIsDefault, default: default, worker: worker })
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/actor/ActorSystemDispatcherSpec.scala:88-94
  action tellOn(dispatcher: str): bool =
    state' = { ...state, ran: state.ran.set(dispatcher, placeOf(state.setup, dispatcher)) }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/actor/ActorSystemDispatcherSpec.scala:88-94
  action tellDefault: bool = tellOn(DEFAULT)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/actor/ActorSystemDispatcherSpec.scala:135-146
  action tellInternal: bool = tellOn(INTERNAL)

  // fraktor-added: a message to an actor of the dispatcher with a section of its own.
  action tellWorker: bool = tellOn(WORKER)

  // fraktor-added: next-state relation of the model.
  action step: bool = any { tellDefault, tellInternal, tellWorker }

  // fraktor-added: negative control, the default dispatcher takes the context whichever executor it names.
  action mutantTellIgnoresTheExecutor: bool = all {
    state.setup.host == WithContext,
    sectionOf(state.setup, DEFAULT) == NamesForkJoin,
    state' = { ...state, ran: state.ran.set(DEFAULT, GivenContext) },
  }

  // fraktor-added: negative control, a dispatcher runs where the default one does although it names its own executor.
  action mutantTellInheritsTheContext: bool = all {
    state.setup.host == WithContext,
    placeOf(state.setup, DEFAULT) == GivenContext,
    state.setup.worker == NamesForkJoin,
    state' = { ...state, ran: state.ran.set(WORKER, GivenContext) },
  }

  // fraktor-added: negative control, a default dispatcher with its own executor keeps the context from all others.
  action mutantTellForgetsTheContext: bool = all {
    state.setup.host == WithContext,
    sectionOf(state.setup, DEFAULT) == NamesForkJoin,
    state.setup.worker == NamesDefaultExecutor,
    state' = { ...state, ran: state.ran.set(WORKER, OwnThreads) },
  }

  // fraktor-added: negative control, a registered default dispatcher keeps the context from all others.
  action mutantTellFollowsTheRegistration: bool = all {
    state.setup.host == WithRegisteredDefault,
    state.setup.worker == NamesDefaultExecutor,
    state' = { ...state, ran: state.ran.set(WORKER, OwnThreads) },
  }

  // fraktor-added: negative control, a system starts on the context although nothing makes the executor of its
  // default dispatcher.
  action mutantTellStartsOnTheContext: bool = all {
    state.setup.host == WithoutThreads,
    sectionOf(state.setup, DEFAULT) == NamesForkJoin,
    state' = { ...state, ran: state.ran.set(DEFAULT, GivenContext) },
  }

  // fraktor-added: negative control, a dispatcher takes the context when nothing makes the executor that it names.
  action mutantTellFallsBackToTheContext: bool = all {
    state.setup.host == WithoutThreads,
    starts(state.setup),
    state.setup.worker == NamesForkJoin,
    state' = { ...state, ran: state.ran.set(WORKER, GivenContext) },
  }

  // fraktor-added: walks that may take the mutant.
  action mutantStepIgnoresTheExecutor: bool = any { step, mutantTellIgnoresTheExecutor }

  // fraktor-added: walks that may take the mutant.
  action mutantStepInheritsTheContext: bool = any { step, mutantTellInheritsTheContext }

  // fraktor-added: walks that may take the mutant.
  action mutantStepForgetsTheContext: bool = any { step, mutantTellForgetsTheContext }

  // fraktor-added: walks that may take the mutant.
  action mutantStepFollowsTheRegistration: bool = any { step, mutantTellFollowsTheRegistration }

  // fraktor-added: walks that may take the mutant.
  action mutantStepStartsOnTheContext: bool = any { step, mutantTellStartsOnTheContext }

  // fraktor-added: walks that may take the mutant.
  action mutantStepFallsBackToTheContext: bool = any { step, mutantTellFallsBackToTheContext }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/actor/ActorSystemDispatcherSpec.scala:93
  val namedExecutorKeepsOffTheContext: bool = and {
    state.setup.default == NamesForkJoin implies state.ran.get(DEFAULT) != GivenContext,
    state.setup.worker == NamesForkJoin implies state.ran.get(WORKER) != GivenContext,
    not(state.setup.internalIsDefault) implies state.ran.get(INTERNAL) != GivenContext,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/dispatch/AbstractDispatcher.scala:430-438
  val missingExecutorIsRefused: bool = state.setup.host == WithoutThreads implies and {
    DISPATCHERS.forall(d => state.ran.get(d) != OwnThreads),
    state.setup.worker == NamesForkJoin implies Set(Nowhere, Refused).contains(state.ran.get(WORKER)),
    state.setup.default == NamesForkJoin or not(state.setup.internalIsDefault) implies
      DISPATCHERS.forall(d => state.ran.get(d) == Refused),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/dispatch/AbstractDispatcher.scala:430-438
  val onlyMissingExecutorsAreRefused: bool =
    DISPATCHERS.exists(d => state.ran.get(d) == Refused) implies state.setup.host == WithoutThreads

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/resources/reference.conf:391-397
  val defaultExecutorIsTheContext: bool = state.setup.host != WithoutContext implies and {
    state.setup.host != WithRegisteredDefault and state.setup.default != NamesForkJoin implies
      state.ran.get(DEFAULT) != OwnThreads,
    state.setup.worker == NamesDefaultExecutor implies state.ran.get(WORKER) != OwnThreads,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/dispatch/Dispatchers.scala:212-213
  val registeredDefaultKeepsItsExecutor: bool =
    state.setup.host == WithRegisteredDefault implies state.ran.get(DEFAULT) != GivenContext

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/resources/reference.conf:396-397
  val noContextRunsNothing: bool =
    state.setup.host == WithoutContext implies DISPATCHERS.forall(d => state.ran.get(d) != GivenContext)

  // fraktor-added: all rules together.
  val invariant: bool = and {
    namedExecutorKeepsOffTheContext,
    missingExecutorIsRefused,
    onlyMissingExecutorsAreRefused,
    defaultExecutorIsTheContext,
    registeredDefaultKeepsItsExecutor,
    noContextRunsNothing,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/actor/ActorSystemDispatcherSpec.scala:53-75
  run passedInContextTest = start({ host: WithContext, internalIsDefault: false, default: NamesNone, worker: NamesNone })
    .then(tellDefault)
    .expect(state.ran.get(DEFAULT) == GivenContext and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/actor/ActorSystemDispatcherSpec.scala:77-98
  run configuredExecutorTest = start({ host: WithContext, internalIsDefault: false, default: NamesForkJoin, worker: NamesNone })
    .then(tellDefault)
    .then(tellWorker)
    .expect(state.ran.get(DEFAULT) == OwnThreads and state.ran.get(WORKER) == OwnThreads and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/actor/ActorSystemDispatcherSpec.scala:121-150
  run internalOnTheContextTest = start({ host: WithContext, internalIsDefault: true, default: NamesNone, worker: NamesNone })
    .then(tellInternal)
    .expect(state.ran.get(INTERNAL) == GivenContext and invariant)

  // fraktor-added: only the section of a dispatcher decides, not the one of the default dispatcher.
  run onlyTheOwnSectionDecidesTest = start({ host: WithContext, internalIsDefault: false, default: NamesForkJoin, worker: NamesDefaultExecutor })
    .then(tellDefault)
    .then(tellWorker)
    .then(tellInternal)
    .expect(and {
      state.ran.get(DEFAULT) == OwnThreads,
      state.ran.get(WORKER) == GivenContext,
      state.ran.get(INTERNAL) == OwnThreads,
      invariant,
    })

  // fraktor-added: a configurator that is registered for the default dispatcher is not in the section of the others.
  run registeredDefaultLeavesTheContextTest = start({ host: WithRegisteredDefault, internalIsDefault: true, default: NamesNone, worker: NamesDefaultExecutor })
    .then(tellDefault)
    .then(tellInternal)
    .then(tellWorker)
    .expect(and {
      state.ran.get(DEFAULT) == OwnThreads,
      state.ran.get(INTERNAL) == OwnThreads,
      state.ran.get(WORKER) == GivenContext,
      invariant,
    })

  // fraktor-added: nothing makes the executor of the default dispatcher, so the system does not start.
  run missingExecutorStopsTheStartTest = start({ host: WithoutThreads, internalIsDefault: true, default: NamesForkJoin, worker: NamesDefaultExecutor })
    .expect(DISPATCHERS.forall(d => state.ran.get(d) == Refused) and invariant)

  // fraktor-added: nothing makes the executor of the internal dispatcher, so the system does not start.
  run missingInternalExecutorStopsTheStartTest = start({ host: WithoutThreads, internalIsDefault: false, default: NamesNone, worker: NamesNone })
    .expect(DISPATCHERS.forall(d => state.ran.get(d) == Refused) and invariant)

  // fraktor-added: nothing makes the executor of another dispatcher, so only its lookup fails.
  run missingExecutorFailsTheLookupTest = start({ host: WithoutThreads, internalIsDefault: true, default: NamesNone, worker: NamesForkJoin })
    .then(tellWorker)
    .then(tellDefault)
    .expect(state.ran.get(WORKER) == Refused and state.ran.get(DEFAULT) == GivenContext and invariant)

  // fraktor-added: the negative control breaks the invariant.
  run mutantIgnoresTheExecutorTest = start({ host: WithContext, internalIsDefault: false, default: NamesForkJoin, worker: NamesNone })
    .then(mutantTellIgnoresTheExecutor)
    .expect(not(invariant))

  // fraktor-added: the negative control breaks the invariant.
  run mutantInheritsTheContextTest = start({ host: WithContext, internalIsDefault: false, default: NamesNone, worker: NamesForkJoin })
    .then(mutantTellInheritsTheContext)
    .expect(not(invariant))

  // fraktor-added: the negative control breaks the invariant.
  run mutantForgetsTheContextTest = start({ host: WithContext, internalIsDefault: false, default: NamesForkJoin, worker: NamesDefaultExecutor })
    .then(mutantTellForgetsTheContext)
    .expect(not(invariant))

  // fraktor-added: the negative control breaks the invariant.
  run mutantFollowsTheRegistrationTest = start({ host: WithRegisteredDefault, internalIsDefault: false, default: NamesNone, worker: NamesDefaultExecutor })
    .then(mutantTellFollowsTheRegistration)
    .expect(not(invariant))

  // fraktor-added: the negative control breaks the invariant.
  run mutantStartsOnTheContextTest = start({ host: WithoutThreads, internalIsDefault: true, default: NamesForkJoin, worker: NamesNone })
    .then(mutantTellStartsOnTheContext)
    .expect(not(invariant))

  // fraktor-added: the negative control breaks the invariant.
  run mutantFallsBackToTheContextTest = start({ host: WithoutThreads, internalIsDefault: true, default: NamesNone, worker: NamesForkJoin })
    .then(mutantTellFallsBackToTheContext)
    .expect(not(invariant))
}
