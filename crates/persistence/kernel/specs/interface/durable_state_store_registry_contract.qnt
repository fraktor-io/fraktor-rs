// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// spec-version: 0.2.0
//
// How an actor system finds its durable state stores by plugin id, and what the stores keep.
//
// The system knows one configured store. A second store is only configured by a caller at runtime. The
// default plugin is unset, or names either of them. A runtime configuration always belongs to the path
// that its lookup ends at.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: persistence/src/main/scala/org/apache/pekko/persistence/state/DurableStateStoreRegistry.scala:38-133, persistence/src/main/scala/org/apache/pekko/persistence/PersistencePlugin.scala:53-117, persistence/src/main/scala/org/apache/pekko/persistence/Persistence.scala:184-199, actor/src/main/scala/org/apache/pekko/actor/ActorSystem.scala:1208-1251
// spec: persistence-typed-tests/src/test/scala/org/apache/pekko/persistence/typed/state/scaladsl/RuntimeDurableStateStoreSpec.scala:75-97
// Differences: none.
module durable_state_store_registry_contract {
  // fraktor-added: bound of the writes to one store in one run.
  pure val MAX_REVISION = 3

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-testkit/src/main/scala/org/apache/pekko/persistence/testkit/state/scaladsl/PersistenceTestKitDurableStateStore.scala:77
  pure val NOTHING: Object = { value: 0, revision: 0 }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/PersistencePlugin.scala:66-67
  pure val UNUSED: Slot = { store: NotCreated, creations: 0, object: NOTHING }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/state/DurableStateStoreRegistry.scala:74-78
  type PluginId = Unnamed | InSystem | OnlyAtRuntime

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/state/DurableStateStoreRegistry.scala:64-69
  type DefaultPlugin = NoDefault | DefaultInSystem | DefaultOnlyAtRuntime

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/state/DurableStateStoreRegistry.scala:94-107
  type Configuration = SystemOnly | WithRuntime | WithBrokenRuntime

  // fraktor-added: the two paths of the model.
  type PluginPath = SystemPath | RuntimePath

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/PersistencePlugin.scala:61-77
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorSystem.scala:1226-1245
  type Store = NotCreated | FromSystem | FromRuntime | Failed

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/Persistence.scala:184-199
  type Answer = NotAsked | DefaultNotDefined | NotConfigured(PluginPath) | CreationFailed | Found(PluginPath)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/state/scaladsl/DurableStateStore.scala:35
  type Object = { value: int, revision: int }

  // fraktor-added: a path of the registry with the object that its store keeps.
  type Slot = { store: Store, creations: int, object: Object }

  // fraktor-added: one record for what a caller can see.
  type State = { defaultPlugin: DefaultPlugin, system: Slot, runtime: Slot, answer: Answer, loaded: Object }

  // fraktor-added: the input of each step, for the replay.
  type Action =
    | Start({ defaultPlugin: DefaultPlugin })
    | Lookup({ id: PluginId, configuration: Configuration })
    | Upsert({ value: int })
    | Delete
    | Load

  // fraktor-added: the one state variable.
  var state: State

  // fraktor-added: names the step and its input for the replay.
  var lastAction: Action

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/state/DurableStateStoreRegistry.scala:64-69
  pure def started(defaultPlugin: DefaultPlugin): State =
    { defaultPlugin: defaultPlugin, system: UNUSED, runtime: UNUSED, answer: NotAsked, loaded: NOTHING }

  // fraktor-added: reads the slot of a path.
  pure def slotAt(s: State, path: PluginPath): Slot = match path {
    | SystemPath => s.system
    | RuntimePath => s.runtime
  }

  // fraktor-added: replaces the slot of a path.
  pure def withSlot(s: State, path: PluginPath, slot: Slot): State = match path {
    | SystemPath => { ...s, system: slot }
    | RuntimePath => { ...s, runtime: slot }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/state/DurableStateStoreRegistry.scala:64-69
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/state/DurableStateStoreRegistry.scala:74-78
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/Persistence.scala:188-199
  pure def selected(defaultPlugin: DefaultPlugin, id: PluginId, configuration: Configuration): Answer = match id {
    | Unnamed => match defaultPlugin {
        | NoDefault => DefaultNotDefined
        | DefaultInSystem => Found(SystemPath)
        | DefaultOnlyAtRuntime => NotConfigured(RuntimePath)
      }
    | InSystem => Found(SystemPath)
    | OnlyAtRuntime => if (configuration == SystemOnly) NotConfigured(RuntimePath) else Found(RuntimePath)
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/PersistencePlugin.scala:79-114
  pure def created(configuration: Configuration): Store = match configuration {
    | SystemOnly => FromSystem
    | WithRuntime => FromRuntime
    | WithBrokenRuntime => Failed
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/PersistencePlugin.scala:61-77
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorSystem.scala:1208-1245
  pure def reached(s: State, path: PluginPath, configuration: Configuration): State = {
    val slot = slotAt(s, path)
    val used = if (slot.store == NotCreated) { ...slot, store: created(configuration), creations: slot.creations + 1 } else slot
    { ...withSlot(s, path, used), answer: if (used.store == Failed) CreationFailed else Found(path) }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/state/DurableStateStoreRegistry.scala:94-107
  pure def lookedUp(s: State, id: PluginId, configuration: Configuration): State =
    match selected(s.defaultPlugin, id, configuration) {
      | Found(path) => reached(s, path, configuration)
      | NotConfigured(path) => { ...s, answer: NotConfigured(path) }
      | DefaultNotDefined => { ...s, answer: DefaultNotDefined }
      | CreationFailed => s
      | NotAsked => s
    }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/state/scaladsl/DurableStateUpdateStore.scala:30-37
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/state/scaladsl/DurableStateUpdateStore.scala:63
  pure def written(s: State, path: PluginPath, value: int): State = {
    val slot = slotAt(s, path)
    withSlot(s, path, { ...slot, object: { value: value, revision: slot.object.revision + 1 } })
  }

  // fraktor-added: the object that the store of the last lookup keeps.
  pure def foundObject(s: State): Object = if (s.answer == Found(RuntimePath)) s.runtime.object else s.system.object

  // fraktor-added: sets the state and the label of a replay.
  action take(a: Action, after: State): bool = all { state' = after, lastAction' = a }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/state/DurableStateStoreRegistry.scala:64-69
  action start(defaultPlugin: DefaultPlugin): bool = take(Start({ defaultPlugin: defaultPlugin }), started(defaultPlugin))

  // fraktor-added: every default plugin.
  action init: bool = {
    nondet defaultPlugin = Set(NoDefault, DefaultInSystem, DefaultOnlyAtRuntime).oneOf()
    start(defaultPlugin)
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/state/DurableStateStoreRegistry.scala:94-107
  action lookup(id: PluginId, configuration: Configuration): bool =
    take(Lookup({ id: id, configuration: configuration }), lookedUp(state, id, configuration))

  // fraktor-added: takes a step on the store that the last lookup found.
  action onFoundStore(a: Action, after: (PluginPath) => State): bool = any {
    all { state.answer == Found(SystemPath), take(a, after(SystemPath)) },
    all { state.answer == Found(RuntimePath), take(a, after(RuntimePath)) },
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/state/scaladsl/DurableStateUpdateStore.scala:30-37
  action upsert(value: int): bool = all {
    foundObject(state).revision < MAX_REVISION,
    onFoundStore(Upsert({ value: value }), path => written(state, path, value)),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/state/scaladsl/DurableStateUpdateStore.scala:49-63
  action delete: bool = all {
    foundObject(state).revision > 0,
    foundObject(state).revision < MAX_REVISION,
    onFoundStore(Delete, path => written(state, path, 0)),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/state/scaladsl/DurableStateStore.scala:31
  action load: bool = onFoundStore(Load, path => { ...state, loaded: slotAt(state, path).object })

  // fraktor-added: next-state relation of the model.
  action step: bool = {
    nondet id = Set(Unnamed, InSystem, OnlyAtRuntime).oneOf()
    nondet configuration = Set(SystemOnly, WithRuntime, WithBrokenRuntime).oneOf()
    nondet value = Set(1, 2).oneOf()
    any { lookup(id, configuration), upsert(value), delete, load }
  }

  // fraktor-added: negative control, a later configuration replaces the store.
  action mutantLastConfigurationWins(id: PluginId, configuration: Configuration): bool =
    take(Lookup({ id: id, configuration: configuration }),
      reached({ ...state, system: { ...state.system, store: NotCreated } }, SystemPath, configuration))

  // fraktor-added: negative control, a store that could not be created is tried again.
  action mutantFailureIsTriedAgain(configuration: Configuration): bool = all {
    state.runtime.store == Failed,
    take(Lookup({ id: OnlyAtRuntime, configuration: configuration }),
      reached({ ...state, runtime: { ...state.runtime, store: NotCreated } }, RuntimePath, configuration)),
  }

  // fraktor-added: negative control, a runtime configuration is enough for the default plugin.
  action mutantRuntimeDefinesTheDefault: bool =
    take(Lookup({ id: Unnamed, configuration: WithRuntime }), reached(state, RuntimePath, WithRuntime))

  // fraktor-added: negative control, a created store is found without any configuration.
  action mutantCreatedStoreNeedsNoConfiguration: bool =
    take(Lookup({ id: OnlyAtRuntime, configuration: SystemOnly }), reached(state, RuntimePath, SystemOnly))

  // fraktor-added: negative control, an undefined default reads as a path that is not configured.
  action mutantUndefinedDefaultIsAPath: bool =
    take(Lookup({ id: Unnamed, configuration: SystemOnly }), { ...state, answer: NotConfigured(SystemPath) })

  // fraktor-added: negative control, a write reaches both stores.
  action mutantStoresShareTheirObjects(value: int): bool =
    take(Upsert({ value: value }), written(written(state, SystemPath, value), RuntimePath, value))

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/PersistencePlugin.scala:61-77
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorSystem.scala:1220
  val aPathIsCreatedOnce: bool = and {
    state.system.creations == (if (state.system.store == NotCreated) 0 else 1),
    state.runtime.creations == (if (state.runtime.store == NotCreated) 0 else 1),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/state/DurableStateStoreRegistry.scala:64-69
  val theDefaultComesFromTheSystem: bool = match lastAction {
    | Lookup(input) => input.id == Unnamed implies match state.defaultPlugin {
        | NoDefault => state.answer == DefaultNotDefined
        | DefaultInSystem => state.answer == Found(SystemPath) or state.answer == CreationFailed
        | DefaultOnlyAtRuntime => state.answer == NotConfigured(RuntimePath)
      }
    | Start(_) => true
    | Upsert(_) => true
    | Delete => true
    | Load => true
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/state/DurableStateStoreRegistry.scala:74-78
  val everyLookupNeedsAConfiguration: bool =
    lastAction == Lookup({ id: OnlyAtRuntime, configuration: SystemOnly }) implies
      state.answer == NotConfigured(RuntimePath)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/PersistencePlugin.scala:79-86
  val aRuntimeStoreIsNotFromTheSystem: bool = state.runtime.store != FromSystem

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed-tests/src/test/scala/org/apache/pekko/persistence/typed/state/scaladsl/RuntimeDurableStateStoreSpec.scala:75-97
  val aStoreWithoutCreationIsEmpty: bool = and {
    Set(NotCreated, Failed).contains(state.system.store) implies state.system.object == NOTHING,
    Set(NotCreated, Failed).contains(state.runtime.store) implies state.runtime.object == NOTHING,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-testkit/src/main/scala/org/apache/pekko/persistence/testkit/state/scaladsl/PersistenceTestKitDurableStateStore.scala:73-79
  val aLoadReturnsTheObject: bool = lastAction == Load implies state.loaded == foundObject(state)

  // fraktor-added: joint safety property.
  val invariant: bool = and {
    aPathIsCreatedOnce,
    theDefaultComesFromTheSystem,
    everyLookupNeedsAConfiguration,
    aRuntimeStoreIsNotFromTheSystem,
    aStoreWithoutCreationIsEmpty,
    aLoadReturnsTheObject,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/state/DurableStateStoreRegistry.scala:64-69
  run defaultPluginTest = start(DefaultInSystem)
    .then(lookup(Unnamed, SystemOnly)).expect(invariant and state.answer == Found(SystemPath))
    .then(lookup(InSystem, SystemOnly)).expect(invariant and state.system.creations == 1)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/Persistence.scala:196-199
  run undefinedDefaultTest = start(NoDefault)
    .then(lookup(Unnamed, SystemOnly)).expect(invariant and state.answer == DefaultNotDefined)
    .then(lookup(Unnamed, WithRuntime)).expect(invariant and state.answer == DefaultNotDefined)
    .then(lookup(InSystem, SystemOnly)).expect(invariant and state.answer == Found(SystemPath))

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/state/DurableStateStoreRegistry.scala:67
  run missingDefaultTest = start(DefaultOnlyAtRuntime)
    .then(lookup(Unnamed, SystemOnly)).expect(invariant and state.answer == NotConfigured(RuntimePath))
    .then(lookup(Unnamed, WithRuntime)).expect(invariant and state.answer == NotConfigured(RuntimePath))
    .then(lookup(OnlyAtRuntime, WithRuntime)).expect(invariant and state.answer == Found(RuntimePath))
    .then(lookup(OnlyAtRuntime, SystemOnly)).expect(invariant and state.answer == NotConfigured(RuntimePath))

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/PersistencePlugin.scala:64-66
  run firstConfigurationWinsTest = start(DefaultInSystem)
    .then(lookup(InSystem, WithRuntime)).expect(invariant and state.system.store == FromRuntime)
    .then(lookup(Unnamed, SystemOnly)).expect(invariant and state.system.store == FromRuntime)
    .then(lookup(InSystem, WithBrokenRuntime)).expect(invariant and state.answer == Found(SystemPath))

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorSystem.scala:1220
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorSystem.scala:1241-1243
  run failureIsKeptTest = start(NoDefault)
    .then(lookup(OnlyAtRuntime, WithBrokenRuntime)).expect(invariant and state.answer == CreationFailed)
    .then(lookup(OnlyAtRuntime, WithRuntime)).expect(invariant and state.answer == CreationFailed)
    .then(lookup(OnlyAtRuntime, SystemOnly)).expect(invariant and state.answer == NotConfigured(RuntimePath))

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed-tests/src/test/scala/org/apache/pekko/persistence/typed/state/scaladsl/RuntimeDurableStateStoreSpec.scala:75-97
  run isolatedStoresTest = start(NoDefault)
    .then(lookup(InSystem, WithRuntime)).then(upsert(1))
    .then(lookup(OnlyAtRuntime, WithRuntime)).then(load).expect(invariant and state.loaded == NOTHING)
    .then(upsert(2)).then(load).expect(invariant and state.loaded == { value: 2, revision: 1 })
    .then(lookup(InSystem, WithRuntime)).then(load).expect(invariant and state.loaded == { value: 1, revision: 1 })

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/state/scaladsl/DurableStateUpdateStore.scala:49-63
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-testkit/src/main/scala/org/apache/pekko/persistence/testkit/state/scaladsl/PersistenceTestKitDurableStateStore.scala:73-103
  run writtenObjectsTest = start(DefaultInSystem)
    .then(lookup(Unnamed, SystemOnly)).then(upsert(1)).then(upsert(2)).then(load)
    .expect(invariant and state.loaded == { value: 2, revision: 2 })
    .then(delete).then(load).expect(invariant and state.loaded == { value: 0, revision: 3 })

  // fraktor-added: the negative control breaks aPathIsCreatedOnce.
  run mutantLastConfigurationWinsTest = start(NoDefault)
    .then(lookup(InSystem, SystemOnly)).then(mutantLastConfigurationWins(InSystem, WithRuntime))
    .expect(not(aPathIsCreatedOnce))

  // fraktor-added: the negative control breaks aPathIsCreatedOnce.
  run mutantFailureIsTriedAgainTest = start(NoDefault)
    .then(lookup(OnlyAtRuntime, WithBrokenRuntime)).then(mutantFailureIsTriedAgain(WithRuntime))
    .expect(not(aPathIsCreatedOnce))

  // fraktor-added: the negative control breaks theDefaultComesFromTheSystem.
  run mutantRuntimeDefinesTheDefaultTest = start(DefaultOnlyAtRuntime)
    .then(mutantRuntimeDefinesTheDefault).expect(not(theDefaultComesFromTheSystem))

  // fraktor-added: the negative control breaks everyLookupNeedsAConfiguration.
  run mutantCreatedStoreNeedsNoConfigurationTest = start(NoDefault)
    .then(lookup(OnlyAtRuntime, WithRuntime)).then(mutantCreatedStoreNeedsNoConfiguration)
    .expect(not(everyLookupNeedsAConfiguration))

  // fraktor-added: the negative control breaks theDefaultComesFromTheSystem.
  run mutantUndefinedDefaultIsAPathTest = start(NoDefault)
    .then(mutantUndefinedDefaultIsAPath).expect(not(theDefaultComesFromTheSystem))

  // fraktor-added: the negative control breaks aStoreWithoutCreationIsEmpty.
  run mutantStoresShareTheirObjectsTest = start(NoDefault)
    .then(lookup(InSystem, SystemOnly)).then(mutantStoresShareTheirObjects(1))
    .expect(not(aStoreWithoutCreationIsEmpty))
}
