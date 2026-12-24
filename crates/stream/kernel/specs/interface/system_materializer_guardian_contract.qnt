// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
//
// `SystemMaterializer` eager startup (`pekko.library-extensions`), `/system/Materializers`
// `MaterializerGuardian` hierarchy, additional system materializer isolation, context-bound
// materializer lifecycle, and out-of-the-box `materialize_graph` contract.
//
// Pekko v2.0.0 references (commit 9fbd2283b1cf701c90a1223bf621942c191db61f):
// - `stream/src/main/resources/reference.conf:8` (eager `SystemMaterializer` library extension)
// - `stream/src/main/scala/org/apache/pekko/stream/SystemMaterializer.scala:40-115`
// - `stream/src/main/scala/org/apache/pekko/stream/impl/MaterializerGuardian.scala:32-85`
// - `stream/src/main/scala/org/apache/pekko/stream/impl/PhasedFusingActorMaterializer.scala:111-133`
// - `stream/src/main/scala/org/apache/pekko/stream/Materializer.scala:195-295`
// - `stream-tests/src/test/scala/org/apache/pekko/stream/SystemMaterializerSpec.scala:26-55`
// - `stream-typed/src/test/scala/org/apache/pekko/stream/typed/scaladsl/MaterializerForTypedSpec.scala:36-78`
//
// Changed on purpose: none at the public interface level; internal guardian child attachment uses
// non-blocking `try_spawn_child` for `no_std` and manual-dispatcher compatibility while preserving
// the `/system/Materializers/StreamSupervisor-*` actor hierarchy and lifecycle semantics.
// Pekko has no counterpart for the `graphsMaterialized` counter, which is an observation counter
// for verifying out-of-the-box `ClosedGraph` hosting across default, additional, and context-bound
// materializers.

module system_materializer_guardian_contract {
  type Action =
    | Init
    | CreateAdditional
    | CreateContextMat
    | MaterializeOnDefault
    | MaterializeOnAdditional
    | MaterializeOnContext
    | ShutdownAdditional
    | StopParentActor
    | TerminateSystem
    | MaterializeAfterSystemTerminate

  var lastAction: Action
  var systemAlive: bool
  var eagerExtensionLoaded: bool
  var defaultAlive: bool
  var additionalAlive: int
  var parentAlive: bool
  var contextMatAlive: bool
  var graphsMaterialized: int
  var lastGraphAccepted: bool

  action init = all {
    lastAction' = Init,
    systemAlive' = true,
    eagerExtensionLoaded' = true,
    defaultAlive' = true,
    additionalAlive' = 0,
    parentAlive' = true,
    contextMatAlive' = false,
    graphsMaterialized' = 0,
    lastGraphAccepted' = true,
  }

  action createAdditional = all {
    systemAlive,
    additionalAlive < 3,
    lastAction' = CreateAdditional,
    systemAlive' = systemAlive,
    eagerExtensionLoaded' = eagerExtensionLoaded,
    defaultAlive' = defaultAlive,
    additionalAlive' = additionalAlive + 1,
    parentAlive' = parentAlive,
    contextMatAlive' = contextMatAlive,
    graphsMaterialized' = graphsMaterialized,
    lastGraphAccepted' = lastGraphAccepted,
  }

  action createContextMat = all {
    systemAlive,
    parentAlive,
    not(contextMatAlive),
    lastAction' = CreateContextMat,
    systemAlive' = systemAlive,
    eagerExtensionLoaded' = eagerExtensionLoaded,
    defaultAlive' = defaultAlive,
    additionalAlive' = additionalAlive,
    parentAlive' = parentAlive,
    contextMatAlive' = true,
    graphsMaterialized' = graphsMaterialized,
    lastGraphAccepted' = lastGraphAccepted,
  }

  action materializeOnDefault = all {
    systemAlive,
    defaultAlive,
    lastAction' = MaterializeOnDefault,
    systemAlive' = systemAlive,
    eagerExtensionLoaded' = eagerExtensionLoaded,
    defaultAlive' = defaultAlive,
    additionalAlive' = additionalAlive,
    parentAlive' = parentAlive,
    contextMatAlive' = contextMatAlive,
    graphsMaterialized' = graphsMaterialized + 1,
    lastGraphAccepted' = true,
  }

  action materializeOnAdditional = all {
    systemAlive,
    additionalAlive > 0,
    lastAction' = MaterializeOnAdditional,
    systemAlive' = systemAlive,
    eagerExtensionLoaded' = eagerExtensionLoaded,
    defaultAlive' = defaultAlive,
    additionalAlive' = additionalAlive,
    parentAlive' = parentAlive,
    contextMatAlive' = contextMatAlive,
    graphsMaterialized' = graphsMaterialized + 1,
    lastGraphAccepted' = true,
  }

  action materializeOnContext = all {
    systemAlive,
    contextMatAlive,
    lastAction' = MaterializeOnContext,
    systemAlive' = systemAlive,
    eagerExtensionLoaded' = eagerExtensionLoaded,
    defaultAlive' = defaultAlive,
    additionalAlive' = additionalAlive,
    parentAlive' = parentAlive,
    contextMatAlive' = contextMatAlive,
    graphsMaterialized' = graphsMaterialized + 1,
    lastGraphAccepted' = true,
  }

  action shutdownAdditional = all {
    systemAlive,
    additionalAlive > 0,
    lastAction' = ShutdownAdditional,
    systemAlive' = systemAlive,
    eagerExtensionLoaded' = eagerExtensionLoaded,
    defaultAlive' = defaultAlive,
    additionalAlive' = additionalAlive - 1,
    parentAlive' = parentAlive,
    contextMatAlive' = contextMatAlive,
    graphsMaterialized' = graphsMaterialized,
    lastGraphAccepted' = lastGraphAccepted,
  }

  action stopParentActor = all {
    systemAlive,
    parentAlive,
    lastAction' = StopParentActor,
    systemAlive' = systemAlive,
    eagerExtensionLoaded' = eagerExtensionLoaded,
    defaultAlive' = defaultAlive,
    additionalAlive' = additionalAlive,
    parentAlive' = false,
    contextMatAlive' = false,
    graphsMaterialized' = graphsMaterialized,
    lastGraphAccepted' = lastGraphAccepted,
  }

  action terminateSystem = all {
    systemAlive,
    lastAction' = TerminateSystem,
    systemAlive' = false,
    eagerExtensionLoaded' = eagerExtensionLoaded,
    defaultAlive' = false,
    additionalAlive' = 0,
    parentAlive' = false,
    contextMatAlive' = false,
    graphsMaterialized' = graphsMaterialized,
    lastGraphAccepted' = lastGraphAccepted,
  }

  action materializeAfterSystemTerminate = all {
    not(systemAlive),
    lastAction' = MaterializeAfterSystemTerminate,
    systemAlive' = systemAlive,
    eagerExtensionLoaded' = eagerExtensionLoaded,
    defaultAlive' = defaultAlive,
    additionalAlive' = additionalAlive,
    parentAlive' = parentAlive,
    contextMatAlive' = contextMatAlive,
    graphsMaterialized' = graphsMaterialized,
    lastGraphAccepted' = false,
  }

  action step = any {
    createAdditional,
    createContextMat,
    materializeOnDefault,
    materializeOnAdditional,
    materializeOnContext,
    shutdownAdditional,
    stopParentActor,
    terminateSystem,
    materializeAfterSystemTerminate,
  }

  val inv_eager_loaded =
    eagerExtensionLoaded

  val inv_terminated_system_stops_all =
    not(systemAlive) implies (not(defaultAlive) and additionalAlive == 0 and not(contextMatAlive))

  val inv_stopped_parent_stops_context_mat =
    not(parentAlive) implies not(contextMatAlive)

  val inv_additional_shutdown_isolates_default =
    (lastAction == ShutdownAdditional and systemAlive) implies defaultAlive

  val inv_no_materialize_after_terminate =
    (lastAction == MaterializeAfterSystemTerminate) implies not(lastGraphAccepted)

  val invariant = all {
    inv_eager_loaded,
    inv_terminated_system_stops_all,
    inv_stopped_parent_stops_context_mat,
    inv_additional_shutdown_isolates_default,
    inv_no_materialize_after_terminate,
  }

  run eagerStartupAndDefaultMaterializeTest =
    init
      .then(materializeOnDefault)
      .expect(eagerExtensionLoaded and defaultAlive and graphsMaterialized == 1 and lastGraphAccepted)

  run shutdownAdditionalAloneTest =
    init
      .then(createAdditional)
      .then(shutdownAdditional)
      .expect(defaultAlive and additionalAlive == 0)

  run additionalShutdownIsolatesDefaultTest =
    init
      .then(createAdditional)
      .then(materializeOnAdditional)
      .then(shutdownAdditional)
      .then(materializeOnDefault)
      .expect(defaultAlive and additionalAlive == 0 and graphsMaterialized == 2)

  run contextBoundStopsWithParentTest =
    init
      .then(createContextMat)
      .then(materializeOnContext)
      .then(stopParentActor)
      .expect(not(parentAlive) and not(contextMatAlive) and defaultAlive and graphsMaterialized == 1)

  run systemTerminationCascadesToAllMaterializersTest =
    init
      .then(createAdditional)
      .then(createContextMat)
      .then(terminateSystem)
      .then(materializeAfterSystemTerminate)
      .expect(not(systemAlive) and not(defaultAlive) and additionalAlive == 0 and not(contextMatAlive) and not(lastGraphAccepted))
}
