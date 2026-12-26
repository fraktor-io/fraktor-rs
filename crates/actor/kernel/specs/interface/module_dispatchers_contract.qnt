// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// spec-version: 0.2.0
//
// The dispatcher that a system starts with when both the application and a module define it.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: actor/src/main/scala/org/apache/pekko/actor/ActorSystem.scala:855-860, actor/src/main/scala/org/apache/pekko/dispatch/Dispatchers.scala:159-196, actor/src/main/scala/org/apache/pekko/dispatch/Dispatchers.scala:212-213, actor/src/main/scala/org/apache/pekko/dispatch/Dispatchers.scala:225-232
// spec: actor-tests/src/test/scala/org/apache/pekko/actor/dispatch/DispatchersSpec.scala:148, actor-tests/src/test/scala/org/apache/pekko/actor/dispatch/DispatchersSpec.scala:158-175
// Differences: none.
module module_dispatchers_contract {
  // fraktor-added: the sizes that a definition of the application gives.
  pure val APPLICATION_SIZES = Set(NoSize, Size(3))

  // fraktor-added: the sizes that a definition of a module gives.
  pure val MODULE_SIZES = Set(NoSize, Size(5))

  // fraktor-added: a definition that says nothing.
  pure val NOTHING: Definition = { named: NoType, minimum: NoSize, maximum: NoSize, registration: NotRegistered }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/dispatch/Dispatchers.scala:260-271
  type Threads = SharedThreads | OneThreadPerActor

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/dispatch/Dispatchers.scala:268-271
  type NamedType = NoType | Dispatcher | PinnedDispatcher

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorSystem.scala:855-860
  type OptionalSize = NoSize | Size(int)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/dispatch/Dispatchers.scala:212-213
  // `Watched` has an interceptor. `InterceptorAlone` has one, but no executor that it could watch.
  type Registration = NotRegistered | Plain | Watched | Pinned | InterceptorAlone

  // fraktor-added: what one side says about the dispatcher.
  type Definition = { named: NamedType, minimum: OptionalSize, maximum: OptionalSize, registration: Registration }

  // fraktor-added: who made the executor. `DefaultFactory` is the one of the default dispatcher.
  type Maker = DefaultFactory | ApplicationFactory | ModuleFactory

  // fraktor-added: what a caller sees of the dispatcher.
  type Running = { maker: Maker, threads: Threads, minimum: OptionalSize, maximum: OptionalSize, watched: bool }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/dispatch/Dispatchers.scala:189
  type Outcome = NotStarted | Refused | NotConfigured | Runs(Running)

  // fraktor-added: the definition of the application, the one of the module (`reference`, for `reference.conf`), and
  // what the system made of them.
  type State = { application: Definition, reference: Definition, outcome: Outcome }

  // fraktor-added: the one state variable.
  var state: State

  // fraktor-added: no definition yet, and no system.
  pure val initial: State = { application: NOTHING, reference: NOTHING, outcome: NotStarted }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/dispatch/Dispatchers.scala:212-213
  pure def registers(d: Definition): bool = d.registration.in(Set(Plain, Watched, Pinned))

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/dispatch/Dispatchers.scala:157
  pure def configures(d: Definition): bool = d.named != NoType or d.minimum != NoSize or d.maximum != NoSize

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorSystem.scala:855-860
  pure def firstSize(own: OptionalSize, fallback: OptionalSize): OptionalSize = if (own != NoSize) own else fallback

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/dispatch/Dispatchers.scala:159-164
  pure def registered(maker: Maker, d: Definition): Outcome = Runs({
    maker: maker,
    threads: if (d.registration == Pinned) OneThreadPerActor else SharedThreads,
    minimum: NoSize,
    maximum: NoSize,
    watched: d.registration == Watched,
  })

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/dispatch/Dispatchers.scala:225-232
  // A pinned dispatcher has one thread for each actor, whatever the sizes are.
  pure def configured(own: Definition, reference: Definition): Outcome = {
    pure val isPinned = (if (own.named != NoType) own.named else reference.named) == PinnedDispatcher
    Runs({
      maker: DefaultFactory,
      threads: if (isPinned) OneThreadPerActor else SharedThreads,
      minimum: if (isPinned) NoSize else firstSize(own.minimum, reference.minimum),
      maximum: if (isPinned) NoSize else firstSize(own.maximum, reference.maximum),
      watched: false,
    })
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/dispatch/Dispatchers.scala:159-196
  // The first registration goes ahead of the second, and both go ahead of the configuration.
  pure def started(own: Definition, reference: Definition): Outcome =
    if (own.registration == InterceptorAlone) Refused
    else if (registers(own)) registered(ApplicationFactory, own)
    else if (reference.registration == InterceptorAlone) Refused
    else if (registers(reference)) registered(ModuleFactory, reference)
    else if (configures(own) or configures(reference)) configured(own, reference)
    else NotConfigured

  // fraktor-added: no definition yet, and no system.
  action init: bool = state' = initial

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorSystem.scala:855-860
  action defines(own: Definition, reference: Definition): bool = all {
    state.outcome == NotStarted,
    state' = { application: own, reference: reference, outcome: NotStarted },
  }

  // fraktor-added: picks one definition for each side.
  action define: bool = {
    nondet ownType = Set(NoType, Dispatcher, PinnedDispatcher).oneOf()
    nondet ownMinimum = APPLICATION_SIZES.oneOf()
    nondet ownMaximum = APPLICATION_SIZES.oneOf()
    nondet ownRegistration = Set(NotRegistered, Plain, Watched, Pinned, InterceptorAlone).oneOf()
    nondet moduleType = Set(NoType, Dispatcher, PinnedDispatcher).oneOf()
    nondet moduleMinimum = MODULE_SIZES.oneOf()
    nondet moduleMaximum = MODULE_SIZES.oneOf()
    nondet moduleRegistration = Set(NotRegistered, Plain, Watched, Pinned, InterceptorAlone).oneOf()
    defines(
      { named: ownType, minimum: ownMinimum, maximum: ownMaximum, registration: ownRegistration },
      { named: moduleType, minimum: moduleMinimum, maximum: moduleMaximum, registration: moduleRegistration }
    )
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/dispatch/Dispatchers.scala:159-196
  action start: bool = all {
    state.outcome == NotStarted,
    state' = { ...state, outcome: started(state.application, state.reference) },
  }

  // fraktor-added: ends the system, so that a walk can start another one.
  action stop: bool = all { state.outcome != NotStarted, state' = initial }

  // fraktor-added: next-state relation of the model.
  action step: bool = any { define, start, stop }

  // fraktor-added: starts with a wrong outcome, and only where it is wrong.
  action mutantStarts(wrong: Outcome): bool = all {
    state.outcome == NotStarted,
    wrong != started(state.application, state.reference),
    state' = { ...state, outcome: wrong },
  }

  // fraktor-added: negative control, whatever the application configures drops the executor of the module.
  action mutantDropsModuleExecutor: bool = all {
    configures(state.application),
    registers(state.reference),
    not(registers(state.application)),
    state.application.registration != InterceptorAlone,
    mutantStarts(configured(state.application, state.reference)),
  }

  // fraktor-added: negative control, an executor of the application does not lift the refusal of the module.
  action mutantKeepsModuleRefusal: bool = all {
    state.reference.registration == InterceptorAlone,
    mutantStarts(Refused),
  }

  // fraktor-added: negative control, the module goes ahead of the application in every setting.
  action mutantPrefersModule: bool = all {
    not(registers(state.application)),
    not(registers(state.reference)),
    state.application.registration == NotRegistered,
    state.reference.registration == NotRegistered,
    configures(state.application),
    mutantStarts(configured(state.reference, state.application)),
  }

  // fraktor-added: negative control, any setting of the application hides the whole section of the module.
  action mutantHidesModuleSection: bool = all {
    state.application.registration == NotRegistered,
    state.reference.registration == NotRegistered,
    configures(state.application),
    mutantStarts(configured(state.application, NOTHING)),
  }

  // fraktor-added: the walks of `mutantDropsModuleExecutor`.
  action mutantStepDropsModuleExecutor: bool = any { define, stop, mutantDropsModuleExecutor }

  // fraktor-added: the walks of `mutantKeepsModuleRefusal`.
  action mutantStepKeepsModuleRefusal: bool = any { define, stop, mutantKeepsModuleRefusal }

  // fraktor-added: the walks of `mutantPrefersModule`.
  action mutantStepPrefersModule: bool = any { define, stop, mutantPrefersModule }

  // fraktor-added: the walks of `mutantHidesModuleSection`.
  action mutantStepHidesModuleSection: bool = any { define, stop, mutantHidesModuleSection }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/dispatch/Dispatchers.scala:212-213
  val firstRegistrationWins: bool = match state.outcome {
    | Runs(running) => and {
        registers(state.application) iff running.maker == ApplicationFactory,
        (registers(state.reference) and not(registers(state.application))) iff running.maker == ModuleFactory,
      }
    | _ => true
  }

  // fraktor-added: only an interceptor that nothing replaces refuses the start.
  val refusesLostInterceptors: bool = state.outcome == Refused implies or {
    state.application.registration == InterceptorAlone,
    state.reference.registration == InterceptorAlone and not(registers(state.application)),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorSystem.scala:855-860
  val eachSettingHasItsSource: bool = match state.outcome {
    | Runs(running) => (running.maker == DefaultFactory and running.threads == SharedThreads) implies and {
        state.application.minimum != NoSize implies running.minimum == state.application.minimum,
        state.application.minimum == NoSize implies running.minimum == state.reference.minimum,
        state.application.maximum != NoSize implies running.maximum == state.application.maximum,
        state.application.maximum == NoSize implies running.maximum == state.reference.maximum,
      }
    | _ => true
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/dispatch/Dispatchers.scala:268-271
  val applicationNamesTheType: bool = match state.outcome {
    | Runs(running) => (running.maker == DefaultFactory and state.application.named != NoType) implies
        (running.threads == OneThreadPerActor iff state.application.named == PinnedDispatcher)
    | _ => true
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/dispatch/Dispatchers.scala:159-196
  val invariant: bool = and {
    firstRegistrationWins,
    refusesLostInterceptors,
    eachSettingHasItsSource,
    applicationNamesTheType,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorSystem.scala:855-860
  run settingsMergeOneByOneTest = init
    .then(defines({ ...NOTHING, maximum: Size(3) }, { ...NOTHING, minimum: Size(5), maximum: Size(5) }))
    .then(start)
    .expect(and {
      state.outcome == configured({ ...NOTHING, minimum: Size(5), maximum: Size(3) }, NOTHING),
      invariant,
    })

  // fraktor-added: the application only configures, so the executor of the module stays.
  run moduleExecutorStaysTest = init
    .then(defines({ ...NOTHING, named: PinnedDispatcher }, { ...NOTHING, registration: Watched }))
    .then(start)
    .expect(state.outcome == registered(ModuleFactory, state.reference) and invariant)

  // fraktor-added: the definition of the module goes with its refusal.
  run applicationExecutorLiftsRefusalTest = init
    .then(defines({ ...NOTHING, registration: Plain }, { ...NOTHING, registration: InterceptorAlone }))
    .then(start)
    .expect(state.outcome == registered(ApplicationFactory, state.application) and invariant)

  // fraktor-added: the first negative control breaks the invariant.
  run mutantDropsModuleExecutorTest = init
    .then(defines({ ...NOTHING, maximum: Size(3) }, { ...NOTHING, registration: Watched }))
    .then(mutantDropsModuleExecutor)
    .expect(not(firstRegistrationWins))

  // fraktor-added: the second negative control breaks the invariant.
  run mutantKeepsModuleRefusalTest = init
    .then(defines({ ...NOTHING, registration: Plain }, { ...NOTHING, registration: InterceptorAlone }))
    .then(mutantKeepsModuleRefusal)
    .expect(not(refusesLostInterceptors))

  // fraktor-added: the third negative control breaks the invariant.
  run mutantPrefersModuleTest = init
    .then(defines({ ...NOTHING, maximum: Size(3) }, { ...NOTHING, maximum: Size(5) }))
    .then(mutantPrefersModule)
    .expect(not(eachSettingHasItsSource))

  // fraktor-added: the fourth negative control breaks the invariant.
  run mutantHidesModuleSectionTest = init
    .then(defines({ ...NOTHING, maximum: Size(3) }, { ...NOTHING, minimum: Size(5) }))
    .then(mutantHidesModuleSection)
    .expect(not(eachSettingHasItsSource))
}
