// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
//
// The stage reference registration of an actor-backed stage on the stream supervisor's cell,
// raced with the supervisor's stop, the system's end and the materializer's shutdown (#1898, #2787).
//
// `owner` is the supervisor cell. `Stopping` is the window between its `Terminate` and its
// `finishTerminate`, while its children (the interpreters in Pekko) are still stopping. The cell
// still takes references then (`Children.scala:81-95` adds without checking the cell), and
// `finishTerminate` closes the table and ends every reference on it after `postStop`
// (`FaultHandling.scala:247-260`, `Children.scala:115-120`). `StreamSupervisor.postStop` sets
// `haveShutDown = true` (`ActorMaterializerImpl.scala:250`, `PhasedFusingActorMaterializer.scala:450`),
// so `materializerOpen` becomes `false` once `owner` reaches `Stopped`. A registration after that
// is refused: that is this port's contract, where Pekko adds a reference nothing ever stops.
//
// `materialization` is one traversal that registers one stage reference from its factory.
// `returnTraversal` starts the actor of its island below the supervisor
// (`PhasedFusingActorMaterializer.scala:866`, `ActorMaterializerImpl.scala:80`) and checks the
// materializer (`PhasedFusingActorMaterializer.scala:583-594`). A cell that is stopping or stopped
// takes no child (`Children.scala:313-314`), and neither does a shut-down materializer. The failed
// traversal drops the stage, which removes the reference. `releaseStage` is that `postStop` after a finished traversal.
// `reclaimed` counts the ends of the registered reference, so it never exceeds one.
//
// Rust-specific abnormal transitions:
//   - in-flight / deferred callback: the factory runs inside the materialization, so a stop that
//     lands between `tryRegister` and `returnTraversal` is a step of its own.
//   - Drop not yet run: `returnTraversal` with a shut-down materializer reclaims through the
//     dropped stage, not through the supervisor (`shutdownDuringMaterializationTest`).
//   - callback reentry: a second removal of an ended reference is a no-op; `releaseStage` and the
//     stop paths all assign `reclaimed' = registrations`, never add to it.
module actor_ref_materializer_supervisor {
  type Owner = Open | Stopping | Stopped
  type Materialization = Pending | Registered | Rejected | Finished | Released
  type Action =
    | Init
    | TryRegister
    | BeginStop
    | EndStop
    | EndSystem
    | ShutdownMaterializer
    | ReturnTraversal
    | ReleaseStage
    | Idle

  var lastAction: Action
  var owner: Owner
  var materialization: Materialization
  var materializerOpen: bool
  var registrations: int
  var reclaimed: int

  action init = all {
    lastAction' = Init,
    owner' = Open,
    materialization' = Pending,
    materializerOpen' = true,
    registrations' = 0,
    reclaimed' = 0,
  }

  // The stage factory registers its reference on the supervisor's cell.
  action tryRegister = all {
    materialization == Pending,
    lastAction' = TryRegister,
    owner' = owner,
    materialization' = if (owner != Stopped) Registered else Rejected,
    materializerOpen' = materializerOpen,
    registrations' = if (owner != Stopped) 1 else 0,
    reclaimed' = reclaimed,
  }

  action beginStop = all {
    owner == Open,
    lastAction' = BeginStop,
    owner' = Stopping,
    materialization' = materialization,
    materializerOpen' = materializerOpen,
    registrations' = registrations,
    reclaimed' = reclaimed,
  }

  action endStop = all {
    owner == Stopping,
    lastAction' = EndStop,
    owner' = Stopped,
    materialization' = materialization,
    materializerOpen' = false,
    registrations' = registrations,
    reclaimed' = registrations,
  }

  // The owning system ends: every cell stops, the supervisor's included.
  action endSystem = all {
    owner != Stopped,
    lastAction' = EndSystem,
    owner' = Stopped,
    materialization' = materialization,
    materializerOpen' = false,
    registrations' = registrations,
    reclaimed' = registrations,
  }

  action shutdownMaterializer = all {
    materializerOpen,
    lastAction' = ShutdownMaterializer,
    owner' = owner,
    materialization' = materialization,
    materializerOpen' = false,
    registrations' = registrations,
    reclaimed' = reclaimed,
  }

  action returnTraversal = all {
    materialization == Registered,
    lastAction' = ReturnTraversal,
    owner' = owner,
    materialization' = if (owner != Open or not(materializerOpen)) Rejected else Finished,
    materializerOpen' = materializerOpen,
    registrations' = registrations,
    reclaimed' = if (owner != Open or not(materializerOpen)) registrations else reclaimed,
  }

  action releaseStage = all {
    materialization == Finished,
    lastAction' = ReleaseStage,
    owner' = owner,
    materialization' = Released,
    materializerOpen' = materializerOpen,
    registrations' = registrations,
    reclaimed' = registrations,
  }

  action idle = all {
    lastAction' = Idle,
    owner' = owner,
    materialization' = materialization,
    materializerOpen' = materializerOpen,
    registrations' = registrations,
    reclaimed' = reclaimed,
  }

  action step = any {
    tryRegister,
    beginStop,
    endStop,
    endSystem,
    shutdownMaterializer,
    returnTraversal,
    releaseStage,
    idle,
  }

  // Negative control for Apalache: the supervisor ends without ending the reference on its cell.
  action bugEndStopKeepsReference = all {
    owner == Stopping,
    registrations == 1,
    lastAction' = EndStop,
    owner' = Stopped,
    materialization' = materialization,
    materializerOpen' = false,
    registrations' = registrations,
    reclaimed' = reclaimed,
  }

  action mutantStep = any { step, bugEndStopKeepsReference }

  val atMostOneRegistration = registrations.in(0.to(1))
  val reclaimedAtMostOnce = reclaimed.in(0.to(registrations))
  val stoppedOwnerKeepsNoReference = (owner == Stopped) implies (registrations == reclaimed)
  val stoppedOwnerClosesMaterializer = (owner == Stopped) implies not(materializerOpen)
  val rejectedTraversalKeepsNoReference = (materialization == Rejected) implies (registrations == reclaimed)
  val releasedStageKeepsNoReference = (materialization == Released) implies (registrations == reclaimed)

  val invariant = all {
    atMostOneRegistration,
    reclaimedAtMostOnce,
    stoppedOwnerKeepsNoReference,
    stoppedOwnerClosesMaterializer,
    rejectedTraversalKeepsNoReference,
    releasedStageKeepsNoReference,
  }

  run registrationWhileStoppingTest =
    init.then(beginStop).then(tryRegister)
      .expect(owner == Stopping and materialization == Registered and registrations == 1 and reclaimed == 0)
      .then(endStop)
      .expect(owner == Stopped and materialization == Registered and not(materializerOpen) and registrations == 1 and reclaimed == 1)

  run stopThenRegisterTest =
    init.then(beginStop).then(endStop).then(tryRegister)
      .expect(owner == Stopped and materialization == Rejected and not(materializerOpen) and registrations == 0 and reclaimed == 0)

  run registrationBeforeStopTest =
    init.then(tryRegister).then(returnTraversal).then(beginStop).then(endStop)
      .expect(materialization == Finished and not(materializerOpen) and registrations == 1 and reclaimed == 1)

  run stopDuringMaterializationTest =
    init.then(tryRegister).then(beginStop).then(endStop).then(returnTraversal)
      .expect(materialization == Rejected and not(materializerOpen) and registrations == 1 and reclaimed == 1)

  run stoppingOwnerRefusesTheIslandTest =
    init.then(tryRegister).then(beginStop).then(returnTraversal)
      .expect(owner == Stopping and materialization == Rejected and registrations == 1 and reclaimed == 1)
      .then(endStop)
      .expect(materialization == Rejected and not(materializerOpen) and registrations == 1 and reclaimed == 1)

  run releaseBeforeStopTest =
    init.then(tryRegister).then(returnTraversal).then(releaseStage).then(beginStop).then(endStop)
      .expect(materialization == Released and not(materializerOpen) and registrations == 1 and reclaimed == 1)

  run systemEndBeforeRegistrationTest =
    init.then(endSystem).then(tryRegister)
      .expect(owner == Stopped and materialization == Rejected and not(materializerOpen) and registrations == 0 and reclaimed == 0)

  run systemEndAfterRegistrationTest =
    init.then(tryRegister).then(returnTraversal).then(endSystem)
      .expect(materialization == Finished and not(materializerOpen) and registrations == 1 and reclaimed == 1)

  run systemEndDuringMaterializationTest =
    init.then(tryRegister).then(endSystem).then(returnTraversal)
      .expect(materialization == Rejected and not(materializerOpen) and registrations == 1 and reclaimed == 1)

  run shutdownDuringMaterializationTest =
    init.then(tryRegister).then(shutdownMaterializer).then(returnTraversal)
      .expect(owner == Open and materialization == Rejected and not(materializerOpen) and registrations == 1 and reclaimed == 1)
}
