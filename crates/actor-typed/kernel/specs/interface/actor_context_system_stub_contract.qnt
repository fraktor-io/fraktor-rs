// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// Clean-room model of typed `ActorContext::system` and `ActorSystemStub` (#1363),
// mirroring Pekko v2.0.0:
// - `actor-typed/src/main/scala/org/apache/pekko/actor/typed/scaladsl/ActorContext.scala`
//   (`system`)
// - `actor-testkit-typed/src/main/scala/org/apache/pekko/actor/testkit/typed/internal/ActorSystemStub.scala`
//   (`name`, `address`, `path`, `terminate`, `close`, `isTerminated`)
// - `actor-testkit-typed/src/main/scala/org/apache/pekko/actor/testkit/typed/internal/StubbedActorContext.scala`
//   (`system = new ActorSystemStub("StubbedActorContext")`)
//
// Invariants:
// - The stub system's address defaults to protocol `"fraktor"` (#2109), system name equal
//   to `systemName` (`"StubbedActorContext"` by default), and local scope.
// - The guardian path is `"/user"`.
// - `terminate()` and `close()` transition `terminated` monotonically from
//   `false` to `true` and are idempotent; they never clear or alter `address`.
// - Reading `context.system().address()` from the parent actor, from a spawned
//   child during setup (`ErasedContextView` / `StartingChild`), after the actor
//   stops (`Behaviors::stopped()`), or after system termination always observes
//   the same `fraktor://<systemName>` address.
//
// Scope & check size: one stubbed actor context and optional spawned child,
// bounded by `max_steps` in `quint-verify/actor_context_system_stub.json`.
module actor_context_system_stub {
  pure val DefaultSystemName = "StubbedActorContext"
  pure val DefaultProtocol = "fraktor"
  pure val UserGuardianPath = "/user"

  var systemName: str
  var addressProtocol: str
  var addressSystem: str
  var addressLocal: bool
  var guardianPath: str
  var terminated: bool
  var actorAlive: bool
  var childSpawned: bool
  var lastObservedProtocol: str
  var lastObservedSystem: str
  var lastObservedTerminated: bool

  action init = all {
    systemName' = DefaultSystemName,
    addressProtocol' = DefaultProtocol,
    addressSystem' = DefaultSystemName,
    addressLocal' = true,
    guardianPath' = UserGuardianPath,
    terminated' = false,
    actorAlive' = true,
    childSpawned' = false,
    lastObservedProtocol' = DefaultProtocol,
    lastObservedSystem' = DefaultSystemName,
    lastObservedTerminated' = false,
  }

  // Read `context.system().address()` and `is_terminated()` via `ActorContext::system`.
  action readSystemFromContext: bool = all {
    systemName' = systemName,
    addressProtocol' = addressProtocol,
    addressSystem' = addressSystem,
    addressLocal' = addressLocal,
    guardianPath' = guardianPath,
    terminated' = terminated,
    actorAlive' = actorAlive,
    childSpawned' = childSpawned,
    lastObservedProtocol' = addressProtocol,
    lastObservedSystem' = addressSystem,
    lastObservedTerminated' = terminated,
  }

  // Spawn a child whose setup reads `context.system().address()` through
  // `ErasedContextView` / `StartingChild`.
  action spawnChildAndReadSystem: bool = all {
    actorAlive,
    not(childSpawned),
    systemName' = systemName,
    addressProtocol' = addressProtocol,
    addressSystem' = addressSystem,
    addressLocal' = addressLocal,
    guardianPath' = guardianPath,
    terminated' = terminated,
    actorAlive' = actorAlive,
    childSpawned' = true,
    lastObservedProtocol' = addressProtocol,
    lastObservedSystem' = addressSystem,
    lastObservedTerminated' = terminated,
  }

  // Call `ActorSystemStub::terminate()` (idempotent, preserves address).
  action terminateSystem: bool = all {
    systemName' = systemName,
    addressProtocol' = addressProtocol,
    addressSystem' = addressSystem,
    addressLocal' = addressLocal,
    guardianPath' = guardianPath,
    terminated' = true,
    actorAlive' = actorAlive,
    childSpawned' = childSpawned,
    lastObservedProtocol' = lastObservedProtocol,
    lastObservedSystem' = lastObservedSystem,
    lastObservedTerminated' = lastObservedTerminated,
  }

  // Call `ActorSystemStub::close()` (delegates to `terminate()`, preserves address).
  action closeSystem: bool = all {
    systemName' = systemName,
    addressProtocol' = addressProtocol,
    addressSystem' = addressSystem,
    addressLocal' = addressLocal,
    guardianPath' = guardianPath,
    terminated' = true,
    actorAlive' = actorAlive,
    childSpawned' = childSpawned,
    lastObservedProtocol' = lastObservedProtocol,
    lastObservedSystem' = lastObservedSystem,
    lastObservedTerminated' = lastObservedTerminated,
  }

  // Stop the behavior (`Behaviors::stopped()`); context's stub system remains queryable.
  action stopActor: bool = all {
    actorAlive,
    systemName' = systemName,
    addressProtocol' = addressProtocol,
    addressSystem' = addressSystem,
    addressLocal' = addressLocal,
    guardianPath' = guardianPath,
    terminated' = terminated,
    actorAlive' = false,
    childSpawned' = childSpawned,
    lastObservedProtocol' = lastObservedProtocol,
    lastObservedSystem' = lastObservedSystem,
    lastObservedTerminated' = lastObservedTerminated,
  }

  action step = any {
    readSystemFromContext,
    spawnChildAndReadSystem,
    terminateSystem,
    closeSystem,
    stopActor,
  }

  val invariant = all {
    addressProtocol == "fraktor",
    addressSystem == systemName,
    addressLocal,
    guardianPath == UserGuardianPath,
    lastObservedProtocol == "fraktor",
    lastObservedSystem == systemName,
    lastObservedTerminated implies terminated,
  }

  run defaultAddressAndChildReadTest =
    init
      .then(readSystemFromContext)
      .then(spawnChildAndReadSystem)
      .then(stopActor)
      .then(readSystemFromContext)
      .expect(
        not(actorAlive)
          and childSpawned
          and lastObservedProtocol == DefaultProtocol
          and lastObservedSystem == DefaultSystemName
          and not(lastObservedTerminated)
      )

  run terminateAndClosePreserveAddressTest =
    init
      .then(readSystemFromContext)
      .then(terminateSystem)
      .then(readSystemFromContext)
      .then(closeSystem)
      .then(readSystemFromContext)
      .expect(
        terminated
          and lastObservedTerminated
          and lastObservedProtocol == DefaultProtocol
          and lastObservedSystem == DefaultSystemName
      )
}
