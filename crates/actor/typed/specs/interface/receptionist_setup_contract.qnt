// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// spec-version: 0.2.0
//
// The receptionist of a typed system and the `ReceptionistSetup` that replaces it (#2502). A setup wins over
// the default, the receptionist of a system is created once, and a factory that fails leaves its error.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/ExtensionsImpl.scala:88-139, actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/receptionist/ReceptionistImpl.scala:27-51, actor-typed/src/main/scala/org/apache/pekko/actor/typed/receptionist/Receptionist.scala:32-34, actor-typed/src/main/scala/org/apache/pekko/actor/typed/receptionist/Receptionist.scala:465-477, actor-typed/src/main/scala/org/apache/pekko/actor/typed/ActorSystem.scala:199-202, actor-typed/src/main/resources/reference.conf:20-21
// spec: actor-typed-tests/src/test/scala/org/apache/pekko/actor/typed/ExtensionsSpec.scala:105-120, actor-typed-tests/src/test/scala/org/apache/pekko/actor/typed/ExtensionsSpec.scala:137-154, actor-typed-tests/src/test/scala/org/apache/pekko/actor/typed/ExtensionsSpec.scala:237-256
// Differences: an actor in a classic system without a typed adapter cannot reach the setup.
//
// CAUTION (2026-12-27, #3277): In a classic system that has a `ReceptionistSetup` and was neither prepared nor
// converted with `to_typed`, an actor started through `PropsAdapter` alone cannot reach its receptionist:
// `context.system().receptionist()` panics with `TypedSystemNotCreated`. Pekko creates the typed adapter when the
// actor asks for its system (`ActorContextAdapter.scala:65`). The factory is not called and no failure is kept,
// so an access after the conversion succeeds. The owner approved this as a temporary difference until #3277
// creates the adapter lazily. This model is of a system whose typed adapter exists. Recorded in
// docs/pekko-differences/2535-actor-without-typed-adapter.yaml.
//
// Pekko has no spec for `ReceptionistSetup` itself. The cited cases are the ones of any `ExtensionSetup`.
//
// A loaded system has the receptionist in its list of library extensions, as `reference.conf` gives it. An
// unloaded one does not, so that its first access creates the receptionist (`ExtensionsImpl.scala:88-92`).
// Which systems of fraktor are loaded is the subject of `docs/pekko-differences/`, not of this contract.
module receptionist_setup_contract {
  // fraktor-added: bound of the callers that wait at the same time, and of the registrations.
  pure val MAX_CALLS: int = 2

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/receptionist/Receptionist.scala:465-467
  // What the setup of the system says about the receptionist. The factory fails or supplies an actor.
  type Setup = NoSetup | SuppliesActor | FailsToCreate

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/ExtensionsImpl.scala:97-125
  // An unstarted system may still fail to start, and an ended one has let its receptionist go.
  type System = Unstarted | Running | StartFailed | Ended

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/ExtensionsImpl.scala:132-139
  // What the system keeps for the id of the receptionist.
  type Receptionist = Absent | InCreation | SuppliedActor | LocalActor | CreationFailed

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/ExtensionsImpl.scala:83-92
  // What the last caller got: an actor of the setup, the local receptionist, or the error of the factory.
  type Answer = NoAnswer | FromSetup | FromLocal | FactoryError

  // fraktor-added: what the callers, the factory and the supplied actor see of one system.
  type State = {
    system: System, setup: Setup, receptionist: Receptionist, factoryCalls: int, localRuns: bool,
    waiting: int, registered: int, answer: Answer,
  }

  // fraktor-added: the one state variable.
  var state: State

  // fraktor-added: no system yet.
  pure val initial: State = {
    system: Unstarted, setup: NoSetup, receptionist: Absent, factoryCalls: 0, localRuns: false,
    waiting: 0, registered: 0, answer: NoAnswer,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/ExtensionsImpl.scala:99-104
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/receptionist/ReceptionistImpl.scala:46-49
  // The setup comes first. Only a system without one starts the actor `localReceptionist`.
  pure def created(s: State): State = match s.setup {
    | NoSetup => { ...s, receptionist: LocalActor, localRuns: true, answer: FromLocal }
    | SuppliesActor =>
      { ...s, receptionist: SuppliedActor, factoryCalls: s.factoryCalls + 1, answer: FromSetup }
    | FailsToCreate =>
      { ...s, receptionist: CreationFailed, factoryCalls: s.factoryCalls + 1, answer: FactoryError }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/ExtensionsImpl.scala:43-46
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/ExtensionsImpl.scala:114-117
  // The system creates its receptionist while it starts, and an error of the factory leaves no system.
  pure def loaded(setup: Setup): State = {
    pure val started = created({ ...initial, system: Running, setup: setup })
    if (started.receptionist == CreationFailed) { ...started, system: StartFailed, receptionist: Absent }
    else started
  }

  // fraktor-added: starts each walk without a system.
  action init: bool = state' = initial

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/resources/reference.conf:20-21
  action startLoadedPlain: bool = all { state.system == Unstarted, state' = loaded(NoSetup) }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed-tests/src/test/scala/org/apache/pekko/actor/typed/ExtensionsSpec.scala:237-256
  action startLoadedSupplied: bool = all { state.system == Unstarted, state' = loaded(SuppliesActor) }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed-tests/src/test/scala/org/apache/pekko/actor/typed/ExtensionsSpec.scala:137-154
  action startLoadedFailing: bool = all { state.system == Unstarted, state' = loaded(FailsToCreate) }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/ExtensionsImpl.scala:88-92
  action startUnloadedPlain: bool = all {
    state.system == Unstarted,
    state' = { ...state, system: Running, setup: NoSetup },
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/ExtensionsImpl.scala:88-92
  action startUnloadedSupplied: bool = all {
    state.system == Unstarted,
    state' = { ...state, system: Running, setup: SuppliesActor },
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/ExtensionsImpl.scala:88-92
  action startUnloadedFailing: bool = all {
    state.system == Unstarted,
    state' = { ...state, system: Running, setup: FailsToCreate },
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/ActorSystem.scala:199-202
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/ExtensionsImpl.scala:88-92
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/ExtensionsImpl.scala:137
  // The first access creates, and every other one gets what the first one left, the error included.
  action access: bool = all {
    state.system == Running,
    state.receptionist != InCreation,
    state' = if (state.receptionist == Absent) created(state) else state,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/ExtensionsImpl.scala:94-104
  // A first access whose factory has not returned yet.
  action beginAccess: bool = all {
    state.system == Running,
    state.receptionist == Absent,
    state.setup != NoSetup,
    state' = { ...state, receptionist: InCreation, factoryCalls: state.factoryCalls + 1 },
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/ExtensionsImpl.scala:132-136
  // Another caller waits for the creation and does not call the factory.
  action joinAccess: bool = all {
    state.receptionist == InCreation,
    state.waiting < MAX_CALLS,
    state' = { ...state, waiting: state.waiting + 1 },
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/ExtensionsImpl.scala:107-121
  // The factory returns, and the first caller and those who wait get the same answer.
  action finishAccess: bool = all {
    state.receptionist == InCreation,
    state' = { ...created({ ...state, factoryCalls: state.factoryCalls - 1 }), waiting: 0 },
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/receptionist/Receptionist.scala:32-34
  // An actor sends a registration to the receptionist of its system, and the supplied actor receives it.
  action registerService: bool = all {
    state.system == Running,
    state.receptionist == SuppliedActor,
    state.registered < MAX_CALLS,
    state' = { ...state, registered: state.registered + 1 },
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/adapter/ActorSystemAdapter.scala:120
  // The registry of a system is a field of it (`ExtensionsImpl.scala:37`) and ends with it, as its actors do.
  action end: bool = all {
    state.system == Running,
    state.receptionist != InCreation,
    state' = { ...state, system: Ended, receptionist: Absent, localRuns: false },
  }

  // fraktor-added: a walk can always go on.
  action rest: bool = all { Set(StartFailed, Ended).contains(state.system), state' = state }

  // fraktor-added: next-state relation of the model.
  action step: bool = any {
    startLoadedPlain, startLoadedSupplied, startLoadedFailing, startUnloadedPlain, startUnloadedSupplied,
    startUnloadedFailing, access, beginAccess, joinAccess, finishAccess, registerService, end, rest,
  }

  // fraktor-added: negative control, the first access starts the local receptionist in spite of the setup.
  action mutantIgnoresSetup: bool = all {
    state.system == Running,
    state.receptionist == Absent,
    state.setup == SuppliesActor,
    state' = { ...state, receptionist: LocalActor, localRuns: true, answer: FromLocal },
  }

  // fraktor-added: negative control, a caller that meets the creation calls the factory again.
  action mutantCreatesTwice: bool = all {
    state.receptionist == InCreation,
    state.waiting < MAX_CALLS,
    state' = { ...state, waiting: state.waiting + 1, factoryCalls: state.factoryCalls + 1 },
  }

  // fraktor-added: negative control, the local receptionist takes the place of the one that failed.
  action mutantFallsBack: bool = all {
    state.system == Running,
    state.receptionist == Absent,
    state.setup == FailsToCreate,
    state' = {
      ...state, receptionist: LocalActor, factoryCalls: state.factoryCalls + 1, localRuns: true, answer: FromLocal,
    },
  }

  // fraktor-added: negative control, an access after the failure calls the factory again.
  action mutantRetriesFailure: bool = all {
    state.system == Running,
    state.receptionist == CreationFailed,
    state' = { ...state, factoryCalls: state.factoryCalls + 1 },
  }

  // fraktor-added: negative control, the supplied receptionist outlives its system.
  action mutantOutlivesSystem: bool = all {
    state.system == Running,
    state.receptionist == SuppliedActor,
    state' = { ...state, system: Ended },
  }

  // fraktor-added: walks with one broken rule, which the negative controls replay.
  action mutantIgnoresSetupStep: bool = any { step, mutantIgnoresSetup }

  // fraktor-added: walks with one broken rule, which the negative controls replay.
  action mutantCreatesTwiceStep: bool = any { step, mutantCreatesTwice }

  // fraktor-added: walks with one broken rule, which the negative controls replay.
  action mutantFallsBackStep: bool = any { step, mutantFallsBack }

  // fraktor-added: walks with one broken rule, which the negative controls replay.
  action mutantRetriesFailureStep: bool = any { step, mutantRetriesFailure }

  // fraktor-added: walks with one broken rule, which the negative controls replay.
  action mutantOutlivesSystemStep: bool = any { step, mutantOutlivesSystem }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/ExtensionsImpl.scala:99-104
  // A setup wins over the default: a system that has one never runs the local receptionist.
  val setupWins: bool = and {
    state.setup != NoSetup implies (not(state.localRuns) and state.answer != FromLocal),
    state.setup == NoSetup implies (state.factoryCalls == 0 and state.answer != FromSetup),
    state.localRuns iff state.receptionist == LocalActor,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/ExtensionsImpl.scala:94-125
  val createdOnce: bool = and {
    state.factoryCalls <= 1,
    Set(InCreation, SuppliedActor, CreationFailed).contains(state.receptionist) implies state.factoryCalls == 1,
    state.waiting > 0 implies state.receptionist == InCreation,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/ExtensionsImpl.scala:83-92
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/ExtensionsImpl.scala:137
  // A caller gets what the system keeps.
  val answersWithTheKeptOne: bool = and {
    state.receptionist == SuppliedActor implies state.answer == FromSetup,
    state.receptionist == LocalActor implies state.answer == FromLocal,
    state.receptionist == CreationFailed implies state.answer == FactoryError,
    state.receptionist == InCreation implies state.answer == NoAnswer,
    state.answer == FromSetup implies state.setup == SuppliesActor,
    state.answer == FactoryError implies state.setup == FailsToCreate,
  }

  // fraktor-added: conjunction of the observable guarantees.
  val invariant: bool = and {
    setupWins,
    createdOnce,
    answersWithTheKeptOne,
    Set(Unstarted, StartFailed, Ended).contains(state.system) implies state.receptionist == Absent,
    state.registered > 0 implies state.setup == SuppliesActor,
    and { 0 <= state.waiting, state.waiting <= MAX_CALLS },
    and { 0 <= state.registered, state.registered <= MAX_CALLS },
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed-tests/src/test/scala/org/apache/pekko/actor/typed/ExtensionsSpec.scala:237-256
  run setupReplacesTheReceptionistTest = init.then(startLoadedSupplied)
    .expect(state.receptionist == SuppliedActor and not(state.localRuns) and state.factoryCalls == 1)
    .then(access).expect(state.answer == FromSetup and state.factoryCalls == 1)
    .then(registerService).expect(state.registered == 1)
    .then(end).expect(state.receptionist == Absent and invariant)
    .then(rest).expect(invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/receptionist/ReceptionistImpl.scala:46-49
  run defaultWithoutSetupTest = init.then(startLoadedPlain)
    .expect(state.receptionist == LocalActor and state.localRuns and state.factoryCalls == 0 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed-tests/src/test/scala/org/apache/pekko/actor/typed/ExtensionsSpec.scala:137-154
  run failingFactoryFailsTheStartTest = init.then(startLoadedFailing)
    .expect(state.system == StartFailed and state.answer == FactoryError and not(state.localRuns) and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed-tests/src/test/scala/org/apache/pekko/actor/typed/ExtensionsSpec.scala:105-120
  run concurrentAccessesCreateOnceTest = init.then(startUnloadedSupplied).expect(state.factoryCalls == 0)
    .then(beginAccess).then(joinAccess).then(joinAccess).expect(state.factoryCalls == 1 and state.waiting == 2)
    .then(finishAccess)
    .expect(state.factoryCalls == 1 and state.waiting == 0 and state.answer == FromSetup and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/ExtensionsImpl.scala:114-117
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/ExtensionsImpl.scala:137
  run failureIsKeptTest = init.then(startUnloadedFailing)
    .then(access).expect(state.answer == FactoryError and state.factoryCalls == 1)
    .then(access).expect(state.answer == FactoryError and state.factoryCalls == 1 and invariant)

  // fraktor-added: the invariant refuses a system that ignores its setup.
  run mutantIgnoresSetupTest = init.then(startUnloadedSupplied).then(mutantIgnoresSetup).expect(not(setupWins))

  // fraktor-added: the invariant refuses a second creation.
  run mutantCreatesTwiceTest = init.then(startUnloadedSupplied).then(beginAccess).then(mutantCreatesTwice)
    .expect(not(createdOnce))

  // fraktor-added: the invariant refuses a local receptionist after an error of the factory.
  run mutantFallsBackTest = init.then(startUnloadedFailing).then(mutantFallsBack).expect(not(setupWins))

  // fraktor-added: the invariant refuses a second call after a failure.
  run mutantRetriesFailureTest = init.then(startUnloadedFailing).then(access).then(mutantRetriesFailure)
    .expect(not(createdOnce))

  // fraktor-added: the invariant refuses a receptionist that outlives its system.
  run mutantOutlivesSystemTest = init.then(startLoadedSupplied).then(mutantOutlivesSystem)
    .expect(not(invariant))
}
