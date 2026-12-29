// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// spec-version: 0.2.0
//
// The system that `context.system` gives an actor of a `BehaviorTestKit` (#1363): its name, address, settings
// and end, as the actor, its child and the test read them.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: actor-testkit-typed/src/main/scala/org/apache/pekko/actor/testkit/typed/internal/ActorSystemStub.scala:50-119, actor-testkit-typed/src/main/scala/org/apache/pekko/actor/testkit/typed/internal/StubbedActorContext.scala:74-130, actor-testkit-typed/src/main/scala/org/apache/pekko/actor/testkit/typed/scaladsl/BehaviorTestKit.scala:35-45, actor-typed/src/main/scala/org/apache/pekko/actor/typed/ActorSystem.scala:51-57
// spec: actor-testkit-typed/src/test/scala/docs/org/apache/pekko/actor/testkit/typed/scaladsl/SyncTestingExampleSpec.scala:98-114, actor-testkit-typed/src/test/scala/docs/org/apache/pekko/actor/testkit/typed/scaladsl/SyncTestingExampleSpec.scala:226-245
// Differences: the protocol of the address of the stub.
//
// CAUTION (2026-12-21, #2109): Pekko's stub has an address of the protocol `pekko`. The systems of the port, the
// stub included, have the protocol `fraktor` unless `ActorProtocol::Pekko` is chosen
// (`docs/pekko-differences/2109-fraktor-uri-default.yaml`).
//
// - The settings hold the configuration that the test gave the test kit, or the default one, and the name of
//   the system. The port has no HOCON configuration, and the typed setups of the system stand for it.
// - A child gets the system of its parent, so it reads the same settings, in its setup and later.
// - `terminate` and `close` end the system for good and change nothing else of it. The system of a stopped
//   actor can still be read.
module actor_context_system_stub_contract {
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-testkit-typed/src/main/scala/org/apache/pekko/actor/testkit/typed/internal/ActorSystemStub.scala:51-52
  type Config = DefaultReference | CustomConfig

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-testkit-typed/src/main/scala/org/apache/pekko/actor/testkit/typed/internal/ActorSystemStub.scala:58
  type Address = { protocol: str, system: str, local: bool }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/ActorSystem.scala:339-354
  type Settings = { name: str, config: Config }

  // What a reader of the system gets.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/ActorSystem.scala:44-179
  type View = { name: str, address: Address, path: str, settings: Settings, terminated: bool }

  // fraktor-added: the configuration of the test, the system, what the last reader saw, and the two actors.
  type State = { given: Config, system: View, seen: View, actorAlive: bool, childSpawned: bool }

  // fraktor-added: the one state variable.
  var state: State

  // The protocol is the one of the header.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-testkit-typed/src/main/scala/org/apache/pekko/actor/testkit/typed/scaladsl/BehaviorTestKit.scala:36
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-testkit-typed/src/main/scala/org/apache/pekko/actor/testkit/typed/internal/ActorSystemStub.scala:58-69
  pure def stub(config: Config): View = {
    name: "StubbedActorContext",
    address: { protocol: "fraktor", system: "StubbedActorContext", local: true },
    path: "/user",
    settings: { name: "StubbedActorContext", config: config },
    terminated: false,
  }

  // fraktor-added: a test kit whose actor reads the system in its setup.
  pure def started(config: Config): State =
    { given: config, system: stub(config), seen: stub(config), actorAlive: true, childSpawned: false }

  // fraktor-added: starts a test kit with `config`.
  action startWith(config: Config): bool = state' = started(config)

  // A test kit with the configuration of the test, or without one.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-testkit-typed/src/main/scala/org/apache/pekko/actor/testkit/typed/scaladsl/BehaviorTestKit.scala:35-42
  action init: bool = {
    nondet config = Set(DefaultReference, CustomConfig).oneOf()
    startWith(config)
  }

  // The actor reads its system, or the test does so once the actor has stopped.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/scaladsl/ActorContext.scala:78
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-testkit-typed/src/main/scala/org/apache/pekko/actor/testkit/typed/internal/StubbedActorContext.scala:75
  action readSystemFromContext: bool = state' = { ...state, seen: state.system }

  // The child starts at once and reads the system in its setup.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-testkit-typed/src/main/scala/org/apache/pekko/actor/testkit/typed/internal/StubbedActorContext.scala:121-128
  action spawnChildAndReadSystem: bool = all {
    state.actorAlive,
    not(state.childSpawned),
    state' = { ...state, seen: state.system, childSpawned: true },
  }

  // The test lets the child read the system through the test kit of the child.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-testkit-typed/src/test/scala/docs/org/apache/pekko/actor/testkit/typed/scaladsl/SyncTestingExampleSpec.scala:235-244
  action readSystemFromChildKit: bool = all {
    state.childSpawned,
    state' = { ...state, seen: state.system },
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-testkit-typed/src/main/scala/org/apache/pekko/actor/testkit/typed/internal/ActorSystemStub.scala:113
  action terminateSystem: bool = state' = { ...state, system: { ...state.system, terminated: true } }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-testkit-typed/src/main/scala/org/apache/pekko/actor/testkit/typed/internal/ActorSystemStub.scala:116-119
  action closeSystem: bool = state' = { ...state, system: { ...state.system, terminated: true } }

  // fraktor-added: the behavior stops, which the stub does not notice.
  action stopActor: bool = all { state.actorAlive, state' = { ...state, actorAlive: false } }

  // fraktor-added: next-state relation of the model.
  action step: bool = any {
    readSystemFromContext, spawnChildAndReadSystem, readSystemFromChildKit, terminateSystem, closeSystem, stopActor,
  }

  // fraktor-added: negative control, an actor that reads the address of a Pekko stub.
  action mutantReadsPekkoProtocol: bool =
    state' = { ...state, seen: { ...state.system, address: { ...state.system.address, protocol: "pekko" } } }

  // fraktor-added: negative control, a child whose system has the default settings.
  action mutantChildReadsDefaultSettings: bool = all {
    state.actorAlive,
    not(state.childSpawned),
    state.given == CustomConfig,
    state' = {
      ...state,
      seen: { ...state.system, settings: { ...state.system.settings, config: DefaultReference } },
      childSpawned: true,
    },
  }

  // fraktor-added: negative control, an end that clears the address.
  action mutantTerminateClearsAddress: bool = state' = {
    ...state,
    system: { ...state.system, address: { ...state.system.address, system: "" }, terminated: true },
  }

  // fraktor-added: negative control, a close that brings an ended system back.
  action mutantCloseRevivesSystem: bool = all {
    state.system.terminated,
    state' = { ...state, system: { ...state.system, terminated: false } },
  }

  // fraktor-added: walks that may take the mutant.
  action mutantStepReadsPekkoProtocol: bool = any { step, mutantReadsPekkoProtocol }

  // fraktor-added: walks that may take the mutant.
  action mutantStepChildReadsDefaultSettings: bool = any { step, mutantChildReadsDefaultSettings }

  // fraktor-added: walks that may take the mutant.
  action mutantStepTerminateClearsAddress: bool = any { step, mutantTerminateClearsAddress }

  // fraktor-added: walks that may take the mutant.
  action mutantStepCloseRevivesSystem: bool = any { step, mutantCloseRevivesSystem }

  // Only the end of the system changes.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-testkit-typed/src/main/scala/org/apache/pekko/actor/testkit/typed/internal/ActorSystemStub.scala:51-69
  val systemKeepsItsIdentity: bool = state.system == { ...stub(state.given), terminated: state.system.terminated }

  // Whoever reads, sees the one system with the configuration of the test.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-testkit-typed/src/main/scala/org/apache/pekko/actor/testkit/typed/internal/StubbedActorContext.scala:115-130
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-testkit-typed/src/test/scala/docs/org/apache/pekko/actor/testkit/typed/scaladsl/SyncTestingExampleSpec.scala:226-245
  val readersSeeTheSystem: bool = state.seen == { ...stub(state.given), terminated: state.seen.terminated }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-testkit-typed/src/main/scala/org/apache/pekko/actor/testkit/typed/internal/ActorSystemStub.scala:112-114
  val endIsFinal: bool = state.seen.terminated implies state.system.terminated

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-testkit-typed/src/main/scala/org/apache/pekko/actor/testkit/typed/internal/ActorSystemStub.scala:50-119
  val invariant: bool = and { systemKeepsItsIdentity, readersSeeTheSystem, endIsFinal }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-testkit-typed/src/test/scala/docs/org/apache/pekko/actor/testkit/typed/scaladsl/SyncTestingExampleSpec.scala:226-245
  run childReadsTheGivenConfigTest = startWith(CustomConfig)
    .then(readSystemFromContext)
    .expect(state.seen.settings.config == CustomConfig and invariant)
    .then(spawnChildAndReadSystem).expect(state.seen.settings.config == CustomConfig and invariant)
    .then(readSystemFromChildKit).expect(state.seen.settings.config == CustomConfig and invariant)

  // fraktor-added: the system of a stopped actor, and a system that has ended, read as before.
  run endAndStopKeepTheSystemTest = init
    .then(spawnChildAndReadSystem).then(stopActor).then(readSystemFromContext)
    .expect(not(state.actorAlive) and not(state.seen.terminated) and invariant)
    .then(terminateSystem).then(readSystemFromContext).expect(state.seen.terminated and invariant)
    .then(closeSystem).then(readSystemFromChildKit).expect(state.seen.terminated and invariant)

  // fraktor-added: the negative control breaks its invariant.
  run mutantReadsPekkoProtocolTest = init
    .then(mutantReadsPekkoProtocol).expect(not(readersSeeTheSystem) and not(invariant))

  // fraktor-added: the negative control breaks its invariant.
  run mutantChildReadsDefaultSettingsTest = startWith(CustomConfig)
    .then(mutantChildReadsDefaultSettings).expect(not(readersSeeTheSystem) and not(invariant))

  // fraktor-added: the negative control breaks its invariant.
  run mutantTerminateClearsAddressTest = init
    .then(mutantTerminateClearsAddress).expect(not(systemKeepsItsIdentity) and not(invariant))

  // fraktor-added: the negative control breaks its invariant.
  run mutantCloseRevivesSystemTest = init
    .then(terminateSystem).then(readSystemFromContext)
    .then(mutantCloseRevivesSystem).expect(not(endIsFinal) and not(invariant))
}
