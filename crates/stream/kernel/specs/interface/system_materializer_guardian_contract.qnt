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
// The guardian starts each `StreamSupervisor` itself, in its constructor and in `receive`
// (`MaterializerGuardian.scala:62-72`), and the caller waits for the answer
// (`SystemMaterializer.scala:77-91,106-113`). `awaited` says whether the last creation waited so.
//
// CAUTION (2026-12-26, #3022): On `no_std` and on a manually driven `ChannelBoundary`, no thread
// but the caller's could run the guardian, so waiting for it would never end. There the caller
// attaches the `StreamSupervisor` below `/system/Materializers` itself and does not wait
// (`autoDriven == false`). Parent, names, isolation, and termination are the same. Recorded in
// `docs/pekko-differences/2787-materializer-guardian-nonblocking-attach.yaml`.
//
// Pekko has no counterpart for the `graphsMaterialized` counter, which is an observation counter
// for verifying out-of-the-box `ClosedGraph` hosting across default, additional, and context-bound
// materializers.

module system_materializer_guardian_contract {
  type Action =
    | Init
    | InitManual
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
  // Whether threads of its own run the internal dispatcher of the system.
  var autoDriven: bool
  // Whether the caller of the last creation waited until the guardian had started the supervisor.
  var awaited: bool
  var systemAlive: bool
  var eagerExtensionLoaded: bool
  var defaultAlive: bool
  var additionalAlive: int
  var parentAlive: bool
  var contextMatAlive: bool
  var graphsMaterialized: int
  var lastGraphAccepted: bool

  action startSystem(started: Action, auto: bool): bool = all {
    lastAction' = started,
    autoDriven' = auto,
    awaited' = auto,
    systemAlive' = true,
    eagerExtensionLoaded' = true,
    defaultAlive' = true,
    additionalAlive' = 0,
    parentAlive' = true,
    contextMatAlive' = false,
    graphsMaterialized' = 0,
    lastGraphAccepted' = true,
  }

  action initAuto = startSystem(Init, true)

  action initManual = startSystem(InitManual, false)

  action init = any { initAuto, initManual }

  action createAdditional = all {
    systemAlive,
    additionalAlive < 3,
    lastAction' = CreateAdditional,
    autoDriven' = autoDriven,
    awaited' = autoDriven,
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
    autoDriven' = autoDriven,
    awaited' = awaited,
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
    autoDriven' = autoDriven,
    awaited' = awaited,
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
    autoDriven' = autoDriven,
    awaited' = awaited,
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
    autoDriven' = autoDriven,
    awaited' = awaited,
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
    autoDriven' = autoDriven,
    awaited' = awaited,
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
    autoDriven' = autoDriven,
    awaited' = awaited,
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
    autoDriven' = autoDriven,
    awaited' = awaited,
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
    autoDriven' = autoDriven,
    awaited' = awaited,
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

  val inv_creation_awaits_guardian_when_auto_driven =
    awaited == autoDriven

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
    inv_creation_awaits_guardian_when_auto_driven,
    inv_eager_loaded,
    inv_terminated_system_stops_all,
    inv_stopped_parent_stops_context_mat,
    inv_additional_shutdown_isolates_default,
    inv_no_materialize_after_terminate,
  }

  run creationAwaitsGuardianTest =
    initAuto
      .then(createAdditional)
      .expect(awaited and additionalAlive == 1)

  run creationAwaitsGuardianManualTest =
    initManual
      .then(createAdditional)
      .expect(not(awaited) and additionalAlive == 1)

  run eagerStartupAndDefaultMaterializeTest =
    initAuto
      .then(materializeOnDefault)
      .expect(eagerExtensionLoaded and defaultAlive and graphsMaterialized == 1 and lastGraphAccepted)

  run shutdownAdditionalAloneTest =
    initAuto
      .then(createAdditional)
      .then(shutdownAdditional)
      .expect(defaultAlive and additionalAlive == 0)

  run additionalShutdownIsolatesDefaultTest =
    initAuto
      .then(createAdditional)
      .then(materializeOnAdditional)
      .then(shutdownAdditional)
      .then(materializeOnDefault)
      .expect(defaultAlive and additionalAlive == 0 and graphsMaterialized == 2)

  run contextBoundStopsWithParentTest =
    initAuto
      .then(createContextMat)
      .then(materializeOnContext)
      .then(stopParentActor)
      .expect(not(parentAlive) and not(contextMatAlive) and defaultAlive and graphsMaterialized == 1)

  run systemTerminationCascadesToAllMaterializersTest =
    initAuto
      .then(createAdditional)
      .then(createContextMat)
      .then(terminateSystem)
      .then(materializeAfterSystemTerminate)
      .expect(not(systemAlive) and not(defaultAlive) and additionalAlive == 0 and not(contextMatAlive) and not(lastGraphAccepted))

  run eagerStartupAndDefaultMaterializeManualTest =
    initManual
      .then(materializeOnDefault)
      .expect(eagerExtensionLoaded and defaultAlive and graphsMaterialized == 1 and lastGraphAccepted)

  run shutdownAdditionalAloneManualTest =
    initManual
      .then(createAdditional)
      .then(shutdownAdditional)
      .expect(defaultAlive and additionalAlive == 0)

  run additionalShutdownIsolatesDefaultManualTest =
    initManual
      .then(createAdditional)
      .then(materializeOnAdditional)
      .then(shutdownAdditional)
      .then(materializeOnDefault)
      .expect(defaultAlive and additionalAlive == 0 and graphsMaterialized == 2)

  run contextBoundStopsWithParentManualTest =
    initManual
      .then(createContextMat)
      .then(materializeOnContext)
      .then(stopParentActor)
      .expect(not(parentAlive) and not(contextMatAlive) and defaultAlive and graphsMaterialized == 1)

  run systemTerminationCascadesToAllMaterializersManualTest =
    initManual
      .then(createAdditional)
      .then(createContextMat)
      .then(terminateSystem)
      .then(materializeAfterSystemTerminate)
      .expect(not(systemAlive) and not(defaultAlive) and additionalAlive == 0 and not(contextMatAlive) and not(lastGraphAccepted))
}
