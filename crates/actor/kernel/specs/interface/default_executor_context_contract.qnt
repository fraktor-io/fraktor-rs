// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// spec-version: 0.2.0
//
// Which dispatchers run on the execution context that a system was given.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: actor/src/main/scala/org/apache/pekko/dispatch/AbstractDispatcher.scala:441-446, actor/src/main/scala/org/apache/pekko/dispatch/AbstractDispatcher.scala:602-624, actor/src/main/scala/org/apache/pekko/dispatch/Dispatchers.scala:218-232, actor/src/main/resources/reference.conf:388-400, actor/src/main/resources/reference.conf:641-651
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

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/actor/ActorSystemDispatcherSpec.scala:70
  type Place = Nowhere | GivenContext | OwnThreads

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/actor/ActorSystemDispatcherSpec.scala:128-136
  type Setup = { given: bool, internalIsDefault: bool, default: Section, worker: Section }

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

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/dispatch/AbstractDispatcher.scala:607-620
  pure def placeOf(setup: Setup, dispatcher: str): Place =
    if (setup.given and sectionOf(setup, dispatcher) == NamesDefaultExecutor) GivenContext else OwnThreads

  // fraktor-added: a system that was made with `setup`.
  action start(setup: Setup): bool =
    state' = { setup: setup, ran: DISPATCHERS.mapBy(_ => Nowhere) }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/actor/ActorSystemDispatcherSpec.scala:126-132
  action init: bool = {
    nondet given = Set(true, false).oneOf()
    nondet internalIsDefault = Set(true, false).oneOf()
    nondet default = Set(NamesNone, NamesDefaultExecutor, NamesForkJoin).oneOf()
    nondet worker = Set(NamesNone, NamesDefaultExecutor, NamesForkJoin).oneOf()
    start({ given: given, internalIsDefault: internalIsDefault, default: default, worker: worker })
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
    state.setup.given,
    sectionOf(state.setup, DEFAULT) == NamesForkJoin,
    state' = { ...state, ran: state.ran.set(DEFAULT, GivenContext) },
  }

  // fraktor-added: negative control, a dispatcher runs where the default one does although it names its own executor.
  action mutantTellInheritsTheContext: bool = all {
    placeOf(state.setup, DEFAULT) == GivenContext,
    state.setup.worker == NamesForkJoin,
    state' = { ...state, ran: state.ran.set(WORKER, GivenContext) },
  }

  // fraktor-added: negative control, a default dispatcher with its own executor keeps the context from all others.
  action mutantTellForgetsTheContext: bool = all {
    state.setup.given,
    sectionOf(state.setup, DEFAULT) == NamesForkJoin,
    state.setup.worker == NamesDefaultExecutor,
    state' = { ...state, ran: state.ran.set(WORKER, OwnThreads) },
  }

  // fraktor-added: walks that may take the mutant.
  action mutantStepIgnoresTheExecutor: bool = any { step, mutantTellIgnoresTheExecutor }

  // fraktor-added: walks that may take the mutant.
  action mutantStepInheritsTheContext: bool = any { step, mutantTellInheritsTheContext }

  // fraktor-added: walks that may take the mutant.
  action mutantStepForgetsTheContext: bool = any { step, mutantTellForgetsTheContext }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/actor/ActorSystemDispatcherSpec.scala:93
  val namedExecutorKeepsOffTheContext: bool = and {
    state.setup.default == NamesForkJoin implies state.ran.get(DEFAULT) != GivenContext,
    state.setup.worker == NamesForkJoin implies state.ran.get(WORKER) != GivenContext,
    not(state.setup.internalIsDefault) implies state.ran.get(INTERNAL) != GivenContext,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/resources/reference.conf:391-397
  val defaultExecutorIsTheContext: bool = state.setup.given implies and {
    state.setup.default != NamesForkJoin implies state.ran.get(DEFAULT) != OwnThreads,
    state.setup.worker == NamesDefaultExecutor implies state.ran.get(WORKER) != OwnThreads,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/resources/reference.conf:396-397
  val noContextRunsNothing: bool =
    not(state.setup.given) implies DISPATCHERS.forall(d => state.ran.get(d) != GivenContext)

  // fraktor-added: all rules together.
  val invariant: bool = and { namedExecutorKeepsOffTheContext, defaultExecutorIsTheContext, noContextRunsNothing }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/actor/ActorSystemDispatcherSpec.scala:53-75
  run passedInContextTest = start({ given: true, internalIsDefault: false, default: NamesNone, worker: NamesNone })
    .then(tellDefault)
    .expect(state.ran.get(DEFAULT) == GivenContext and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/actor/ActorSystemDispatcherSpec.scala:77-98
  run configuredExecutorTest = start({ given: true, internalIsDefault: false, default: NamesForkJoin, worker: NamesNone })
    .then(tellDefault)
    .then(tellWorker)
    .expect(state.ran.get(DEFAULT) == OwnThreads and state.ran.get(WORKER) == OwnThreads and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/actor/ActorSystemDispatcherSpec.scala:121-150
  run internalOnTheContextTest = start({ given: true, internalIsDefault: true, default: NamesNone, worker: NamesNone })
    .then(tellInternal)
    .expect(state.ran.get(INTERNAL) == GivenContext and invariant)

  // fraktor-added: only the section of a dispatcher decides, not the one of the default dispatcher.
  run onlyTheOwnSectionDecidesTest = start({ given: true, internalIsDefault: false, default: NamesForkJoin, worker: NamesDefaultExecutor })
    .then(tellDefault)
    .then(tellWorker)
    .then(tellInternal)
    .expect(and {
      state.ran.get(DEFAULT) == OwnThreads,
      state.ran.get(WORKER) == GivenContext,
      state.ran.get(INTERNAL) == OwnThreads,
      invariant,
    })

  // fraktor-added: the negative control breaks the invariant.
  run mutantIgnoresTheExecutorTest = start({ given: true, internalIsDefault: false, default: NamesForkJoin, worker: NamesNone })
    .then(mutantTellIgnoresTheExecutor)
    .expect(not(invariant))

  // fraktor-added: the negative control breaks the invariant.
  run mutantInheritsTheContextTest = start({ given: true, internalIsDefault: false, default: NamesNone, worker: NamesForkJoin })
    .then(mutantTellInheritsTheContext)
    .expect(not(invariant))

  // fraktor-added: the negative control breaks the invariant.
  run mutantForgetsTheContextTest = start({ given: true, internalIsDefault: false, default: NamesForkJoin, worker: NamesDefaultExecutor })
    .then(mutantTellForgetsTheContext)
    .expect(not(invariant))
}
