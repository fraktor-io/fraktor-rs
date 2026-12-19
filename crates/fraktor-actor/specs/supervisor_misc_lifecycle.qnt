// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface

// Models four supervision lifecycle contracts from Apache Pekko v2.0.0:
// - GAP-SUP-006: Pre-creation check failures for top-level/child actors and
//   routers (`SupervisorSpec.scala:512-546`, `ActorRefProvider.scala:714-762`,
//   `Children.scala:305-327`).
// - GAP-SUP-008: Supervision hierarchy stress transitions with interleaved
//   ping/pong, Resume/Restart/Stop+replacement, and PingOfDeath shutdown
//   (`SupervisorHierarchySpec.scala:210-565,916-942`).
// - GAP-SUP-009: Crashing actor restart and responsiveness on PinnedDispatcher
//   and shared dispatchers (`SupervisorMiscSpec.scala:45-84`,
//   `PinnedDispatcher.scala:43-58`).
// - GAP-SUP-010: Same-name child recreation inside `handleChildTerminated`
//   while parent runs, and `IllegalStateException` + parent termination when
//   parent is stopping (`SupervisorMiscSpec.scala:143-162`,
//   `FaultHandling.scala:322-350`, `ChildrenContainer.scala:105-112`).
module supervisor_misc_lifecycle {
  type CreationScope = TopLevel | Child
  type CreationKind = NormalActor | RouterPool
  type StressDirective = SResume | SRestart | SStop
  type StressPhase = SRunning | SStopped
  type PendingRecovery = NoPending | PendingResume | PendingRestart | PendingStop
  type DispatcherKind = Pinned | Shared
  type ParentPhase = PRunning | PTerminating | PTerminated

  type Mode =
    | Fixed
    | TopLevelLogsConfigInsteadOfInit
    | ChildLeaksReservedName
    | StressProcessesWhileSuspended
    | StressStopsWhileSuspended
    | PinnedDetachesOnRestart
    | HookReusesOldUid
    | HookAllowsCreateWhileTerminating

  type PreCreation = {
    topLevelInitLogs: int,
    topLevelTerminated: int,
    childConfigLogs: int,
    childEscalated: int,
    nameReservedLeaked: bool,
    expectedTopLevelFails: int,
    expectedChildFails: int,
  }

  type Stress = {
    phase: StressPhase,
    childUid: int,
    childInstance: int,
    suspended: bool,
    failed: bool,
    pendingRecovery: PendingRecovery,
    pendingPings: int,
    pendingPingOfDeath: bool,
    processedWhileSuspendedOrFailed: bool,
    stoppedWhileSuspendedOrFailed: bool,
    pongsReceived: int,
    replacements: int,
    stepsTaken: int,
  }

  type Dispatcher = {
    pinnedInstance: int,
    sharedInstance: int,
    pinnedAttached: bool,
    sharedAttached: bool,
    pinnedPostRestarts: int,
    sharedPostRestarts: int,
    pinnedStatusRequests: int,
    sharedStatusRequests: int,
    pinnedStatusOk: int,
    sharedStatusOk: int,
    expectedPinnedRestarts: int,
    expectedSharedRestarts: int,
  }

  type ChildTerm = {
    parentPhase: ParentPhase,
    hasChild: bool,
    childUid: int,
    recreatedCount: int,
    recreatedFreshUid: bool,
    illegalStateLogs: int,
    expectedIllegalStateLogs: int,
    childCreatedWhileTerminating: bool,
  }

  type World = {
    mode: Mode,
    preCreation: PreCreation,
    stress: Stress,
    dispatcher: Dispatcher,
    childTerm: ChildTerm,
  }

  var w: World

  pure def initial(mode: Mode): World = {
    mode: mode,
    preCreation: {
      topLevelInitLogs: 0,
      topLevelTerminated: 0,
      childConfigLogs: 0,
      childEscalated: 0,
      nameReservedLeaked: false,
      expectedTopLevelFails: 0,
      expectedChildFails: 0,
    },
    stress: {
      phase: SRunning,
      childUid: 1,
      childInstance: 1,
      suspended: false,
      failed: false,
      pendingRecovery: NoPending,
      pendingPings: 0,
      pendingPingOfDeath: false,
      processedWhileSuspendedOrFailed: false,
      stoppedWhileSuspendedOrFailed: false,
      pongsReceived: 0,
      replacements: 0,
      stepsTaken: 0,
    },
    dispatcher: {
      pinnedInstance: 1,
      sharedInstance: 1,
      pinnedAttached: true,
      sharedAttached: true,
      pinnedPostRestarts: 0,
      sharedPostRestarts: 0,
      pinnedStatusRequests: 0,
      sharedStatusRequests: 0,
      pinnedStatusOk: 0,
      sharedStatusOk: 0,
      expectedPinnedRestarts: 0,
      expectedSharedRestarts: 0,
    },
    childTerm: {
      parentPhase: PRunning,
      hasChild: true,
      childUid: 1,
      recreatedCount: 0,
      recreatedFreshUid: true,
      illegalStateLogs: 0,
      expectedIllegalStateLogs: 0,
      childCreatedWhileTerminating: false,
    },
  }

  action initWith(mode: Mode): bool = w' = initial(mode)
  action init = initWith(Fixed)

  pure def applyPreCreationFailure(x: World, scope: CreationScope, _kind: CreationKind): World = {
    val pc = x.preCreation
    match scope {
      | TopLevel => {
        val updated = {
          ...pc,
          expectedTopLevelFails: pc.expectedTopLevelFails + 1,
          topLevelTerminated: pc.topLevelTerminated + 1,
        }
        val logged = if (x.mode == TopLevelLogsConfigInsteadOfInit)
          { ...updated, childConfigLogs: updated.childConfigLogs + 1 }
        else
          { ...updated, topLevelInitLogs: updated.topLevelInitLogs + 1 }
        { ...x, preCreation: logged }
      }
      | Child => {
        val updated = {
          ...pc,
          expectedChildFails: pc.expectedChildFails + 1,
          childConfigLogs: pc.childConfigLogs + 1,
          childEscalated: pc.childEscalated + 1,
          nameReservedLeaked: pc.nameReservedLeaked or x.mode == ChildLeaksReservedName,
        }
        { ...x, preCreation: updated }
      }
    }
  }

  pure def applyStressPing(x: World): World = {
    val s = x.stress
    if (s.suspended or s.failed) {
      if (x.mode == StressProcessesWhileSuspended) {
        {
          ...x,
          stress: {
            ...s,
            pongsReceived: s.pongsReceived + 1,
            stepsTaken: s.stepsTaken + 1,
            processedWhileSuspendedOrFailed: true,
          },
        }
      } else {
        {
          ...x,
          stress: {
            ...s,
            pendingPings: if (s.pendingPingOfDeath) s.pendingPings else s.pendingPings + 1,
            stepsTaken: s.stepsTaken + 1,
          },
        }
      }
    } else {
      {
        ...x,
        stress: {
          ...s,
          pongsReceived: s.pongsReceived + 1,
          stepsTaken: s.stepsTaken + 1,
        },
      }
    }
  }

  pure def applyStressFail(x: World, directive: StressDirective): World = {
    val s = x.stress
    val pending = match directive {
      | SResume => PendingResume
      | SRestart => PendingRestart
      | SStop => PendingStop
    }
    {
      ...x,
      stress: {
        ...s,
        suspended: true,
        failed: true,
        pendingRecovery: pending,
        stepsTaken: s.stepsTaken + 1,
      },
    }
  }

  pure def applyStressCompleteRecovery(x: World): World = {
    val s = x.stress
    match s.pendingRecovery {
      | PendingResume => {
        ...x,
        stress: {
          ...s,
          suspended: false,
          failed: false,
          pendingRecovery: NoPending,
          pongsReceived: s.pongsReceived + s.pendingPings,
          pendingPings: 0,
          phase: if (s.pendingPingOfDeath) SStopped else SRunning,
          pendingPingOfDeath: false,
          stepsTaken: s.stepsTaken + 1,
        },
      }
      | PendingRestart => {
        ...x,
        stress: {
          ...s,
          childInstance: s.childInstance + 1,
          suspended: false,
          failed: false,
          pendingRecovery: NoPending,
          pongsReceived: s.pongsReceived + s.pendingPings,
          pendingPings: 0,
          phase: if (s.pendingPingOfDeath) SStopped else SRunning,
          pendingPingOfDeath: false,
          stepsTaken: s.stepsTaken + 1,
        },
      }
      | PendingStop => {
        ...x,
        stress: {
          ...s,
          suspended: false,
          failed: false,
          pendingRecovery: NoPending,
          pendingPings: 0,
          pendingPingOfDeath: false,
          childUid: s.childUid + 1,
          childInstance: s.childInstance + 1,
          replacements: s.replacements + 1,
          stepsTaken: s.stepsTaken + 1,
        },
      }
      | NoPending => x
    }
  }

  pure def applyStressPingOfDeath(x: World): World = {
    val s = x.stress
    if (s.suspended or s.failed) {
      if (x.mode == StressStopsWhileSuspended) {
        {
          ...x,
          stress: {
            ...s,
            phase: SStopped,
            stoppedWhileSuspendedOrFailed: true,
            stepsTaken: s.stepsTaken + 1,
          },
        }
      } else {
        {
          ...x,
          stress: {
            ...s,
            pendingPingOfDeath: true,
            stepsTaken: s.stepsTaken + 1,
          },
        }
      }
    } else {
      {
        ...x,
        stress: {
          ...s,
          phase: SStopped,
          stepsTaken: s.stepsTaken + 1,
        },
      }
    }
  }

  pure def applyKillAndRestart(x: World, kind: DispatcherKind): World = {
    val d = x.dispatcher
    match kind {
      | Pinned => {
        val updated = {
          ...d,
          pinnedInstance: d.pinnedInstance + 1,
          pinnedPostRestarts: d.pinnedPostRestarts + 1,
          expectedPinnedRestarts: d.expectedPinnedRestarts + 1,
          pinnedAttached: d.pinnedAttached and x.mode != PinnedDetachesOnRestart,
        }
        { ...x, dispatcher: updated }
      }
      | Shared => {
        val updated = {
          ...d,
          sharedInstance: d.sharedInstance + 1,
          sharedPostRestarts: d.sharedPostRestarts + 1,
          expectedSharedRestarts: d.expectedSharedRestarts + 1,
        }
        { ...x, dispatcher: updated }
      }
    }
  }

  pure def applyQueryStatus(x: World, kind: DispatcherKind): World = {
    val d = x.dispatcher
    match kind {
      | Pinned => {
        val req = { ...d, pinnedStatusRequests: d.pinnedStatusRequests + 1 }
        val updated = if (d.pinnedAttached) { ...req, pinnedStatusOk: req.pinnedStatusOk + 1 } else req
        { ...x, dispatcher: updated }
      }
      | Shared => {
        val req = { ...d, sharedStatusRequests: d.sharedStatusRequests + 1 }
        val updated = if (d.sharedAttached) { ...req, sharedStatusOk: req.sharedStatusOk + 1 } else req
        { ...x, dispatcher: updated }
      }
    }
  }

  pure def applyRecreateInHook(x: World): World = {
    val c = x.childTerm
    val reuse = x.mode == HookReusesOldUid
    {
      ...x,
      childTerm: {
        ...c,
        hasChild: true,
        childUid: if (reuse) c.childUid else c.childUid + 1,
        recreatedCount: c.recreatedCount + 1,
        recreatedFreshUid: c.recreatedFreshUid and not(reuse),
      },
    }
  }

  pure def applyParentStopHookFailure(x: World): World = {
    val c = x.childTerm
    if (x.mode == HookAllowsCreateWhileTerminating) {
      {
        ...x,
        childTerm: {
          ...c,
          parentPhase: PTerminating,
          hasChild: true,
          expectedIllegalStateLogs: c.expectedIllegalStateLogs + 1,
          childCreatedWhileTerminating: true,
        },
      }
    } else {
      {
        ...x,
        childTerm: {
          ...c,
          parentPhase: PTerminated,
          hasChild: false,
          illegalStateLogs: c.illegalStateLogs + 1,
          expectedIllegalStateLogs: c.expectedIllegalStateLogs + 1,
        },
      }
    }
  }

  action attemptFailingPreCreation(scope: CreationScope, kind: CreationKind): bool = all {
    w.preCreation.expectedTopLevelFails + w.preCreation.expectedChildFails < 2,
    w' = applyPreCreationFailure(w, scope, kind),
  }

  action stressPing: bool = all {
    w.stress.phase == SRunning,
    w.stress.stepsTaken < 13,
    w.stress.pendingPings < 2,
    w' = applyStressPing(w),
  }

  action stressFail(directive: StressDirective): bool = all {
    w.stress.phase == SRunning,
    w.stress.stepsTaken < 13,
    not(w.stress.suspended),
    not(w.stress.failed),
    w.stress.pendingRecovery == NoPending,
    w' = applyStressFail(w, directive),
  }

  action stressCompleteRecovery: bool = all {
    w.stress.phase == SRunning,
    w.stress.pendingRecovery != NoPending,
    w.stress.stepsTaken < 13,
    w' = applyStressCompleteRecovery(w),
  }

  action stressPingOfDeath: bool = all {
    w.stress.phase == SRunning,
    not(w.stress.pendingPingOfDeath),
    w.stress.stepsTaken < 13,
    w' = applyStressPingOfDeath(w),
  }

  action killAndRestartOnDispatcher(kind: DispatcherKind): bool = all {
    w.dispatcher.expectedPinnedRestarts + w.dispatcher.expectedSharedRestarts < 2,
    w' = applyKillAndRestart(w, kind),
  }

  action queryDispatcherStatus(kind: DispatcherKind): bool = all {
    w.dispatcher.pinnedStatusRequests + w.dispatcher.sharedStatusRequests < 2,
    match kind {
      | Pinned => w.dispatcher.pinnedPostRestarts > 0
      | Shared => w.dispatcher.sharedPostRestarts > 0
    },
    w' = applyQueryStatus(w, kind),
  }

  action stopChildAndRecreateInHook: bool = all {
    w.childTerm.parentPhase == PRunning,
    w.childTerm.hasChild,
    w.childTerm.recreatedCount < 2,
    w' = applyRecreateInHook(w),
  }

  action stopParentTriggeringHookFailure: bool = all {
    w.childTerm.parentPhase == PRunning,
    w.childTerm.hasChild,
    w' = applyParentStopHookFailure(w),
  }

  action step = any {
    attemptFailingPreCreation(TopLevel, NormalActor),
    attemptFailingPreCreation(TopLevel, RouterPool),
    attemptFailingPreCreation(Child, NormalActor),
    attemptFailingPreCreation(Child, RouterPool),
    stressPing,
    stressFail(SResume),
    stressFail(SRestart),
    stressFail(SStop),
    stressCompleteRecovery,
    stressPingOfDeath,
    killAndRestartOnDispatcher(Pinned),
    killAndRestartOnDispatcher(Shared),
    queryDispatcherStatus(Pinned),
    queryDispatcherStatus(Shared),
    stopChildAndRecreateInHook,
    stopParentTriggeringHookFailure,
    all {
      w.preCreation.expectedTopLevelFails + w.preCreation.expectedChildFails >= 2,
      w.stress.phase == SStopped or w.stress.stepsTaken >= 13,
      w.dispatcher.expectedPinnedRestarts + w.dispatcher.expectedSharedRestarts >= 2,
      w.dispatcher.pinnedStatusRequests + w.dispatcher.sharedStatusRequests >= 2,
      w.childTerm.parentPhase != PRunning,
      w' = w,
    },
  }

  // Leaf invariants
  val preCreationTopLevelLogsInitAndTerminates =
    w.preCreation.topLevelInitLogs == w.preCreation.expectedTopLevelFails
    and w.preCreation.topLevelTerminated == w.preCreation.expectedTopLevelFails

  val preCreationChildLogsConfigAndEscalates =
    w.preCreation.childConfigLogs == w.preCreation.expectedChildFails
    and w.preCreation.childEscalated == w.preCreation.expectedChildFails
    and not(w.preCreation.nameReservedLeaked)

  val stressNeverProcessesOrStopsWhileSuspended =
    not(w.stress.processedWhileSuspendedOrFailed)
    and not(w.stress.stoppedWhileSuspendedOrFailed)
    and w.stress.childUid == 1 + w.stress.replacements

  val dispatcherRestartsKeepActorResponsive =
    w.dispatcher.pinnedAttached
    and w.dispatcher.sharedAttached
    and w.dispatcher.pinnedPostRestarts == w.dispatcher.expectedPinnedRestarts
    and w.dispatcher.sharedPostRestarts == w.dispatcher.expectedSharedRestarts
    and w.dispatcher.pinnedInstance == 1 + w.dispatcher.expectedPinnedRestarts
    and w.dispatcher.sharedInstance == 1 + w.dispatcher.expectedSharedRestarts
    and w.dispatcher.pinnedStatusOk == w.dispatcher.pinnedStatusRequests
    and w.dispatcher.sharedStatusOk == w.dispatcher.sharedStatusRequests

  val childTerminatedRecreatesFreshInstance =
    w.childTerm.recreatedFreshUid
    and w.childTerm.childUid == 1 + w.childTerm.recreatedCount

  val terminatingParentRejectsHookRecreationAndFinishes =
    not(w.childTerm.childCreatedWhileTerminating)
    and w.childTerm.illegalStateLogs == w.childTerm.expectedIllegalStateLogs
    and (w.childTerm.parentPhase != PTerminated or not(w.childTerm.hasChild))

  val invariant =
    preCreationTopLevelLogsInitAndTerminates
    and preCreationChildLogsConfigAndEscalates
    and stressNeverProcessesOrStopsWhileSuspended
    and dispatcherRestartsKeepActorResponsive
    and childTerminatedRecreatesFreshInstance
    and terminatingParentRejectsHookRecreationAndFinishes

  // Positive witness runs (covering every action in `step`)
  run preCreationTopLevelActorAndRouterTest =
    init
      .then(attemptFailingPreCreation(TopLevel, NormalActor))
      .then(attemptFailingPreCreation(TopLevel, RouterPool))
      .expect(
        invariant
        and w.preCreation.topLevelInitLogs == 2
        and w.preCreation.topLevelTerminated == 2
        and w.preCreation.childConfigLogs == 0
      )

  run preCreationChildActorAndRouterTest =
    init
      .then(attemptFailingPreCreation(Child, NormalActor))
      .then(attemptFailingPreCreation(Child, RouterPool))
      .expect(
        invariant
        and w.preCreation.childConfigLogs == 2
        and w.preCreation.childEscalated == 2
        and not(w.preCreation.nameReservedLeaked)
      )

  run stressHierarchyResumeRestartStopShutdownTest =
    init
      .then(stressPing)
      .then(stressFail(SResume))
      .then(stressPing)
      .expect(
        invariant
        and w.stress.suspended
        and w.stress.pongsReceived == 1
        and w.stress.pendingPings == 1
      )
      .then(stressCompleteRecovery)
      .expect(
        invariant
        and not(w.stress.suspended)
        and w.stress.pongsReceived == 2
        and w.stress.pendingPings == 0
        and w.stress.childInstance == 1
      )
      .then(stressFail(SRestart))
      .then(stressPing)
      .then(stressCompleteRecovery)
      .expect(
        invariant
        and not(w.stress.suspended)
        and w.stress.pongsReceived == 3
        and w.stress.childInstance == 2
      )
      .then(stressFail(SStop))
      .then(stressCompleteRecovery)
      .then(stressFail(SResume))
      .then(stressPingOfDeath)
      .expect(
        invariant
        and w.stress.suspended
        and w.stress.phase == SRunning
        and w.stress.pendingPingOfDeath
      )
      .then(stressPing)
      .expect(
        invariant
        and w.stress.suspended
        and w.stress.phase == SRunning
        and w.stress.pendingPingOfDeath
        and w.stress.pendingPings == 0
      )
      .then(stressCompleteRecovery)
      .expect(
        invariant
        and w.stress.phase == SStopped
        and w.stress.pongsReceived == 3
        and w.stress.replacements == 1
        and w.stress.childUid == 2
        and w.stress.childInstance == 3
      )

  run dispatcherPinnedAndSharedRestartTest =
    init
      .then(killAndRestartOnDispatcher(Pinned))
      .then(killAndRestartOnDispatcher(Shared))
      .then(queryDispatcherStatus(Pinned))
      .then(queryDispatcherStatus(Shared))
      .expect(
        invariant
        and w.dispatcher.pinnedPostRestarts == 1
        and w.dispatcher.sharedPostRestarts == 1
        and w.dispatcher.pinnedStatusOk == 1
        and w.dispatcher.sharedStatusOk == 1
      )

  run childTerminatedRecreateThenParentStopTest =
    init
      .then(stopChildAndRecreateInHook)
      .expect(
        invariant
        and w.childTerm.hasChild
        and w.childTerm.childUid == 2
        and w.childTerm.recreatedCount == 1
      )
      .then(stopParentTriggeringHookFailure)
      .expect(
        invariant
        and w.childTerm.parentPhase == PTerminated
        and not(w.childTerm.hasChild)
        and w.childTerm.illegalStateLogs == 1
      )

  // Negative control runs (breaking each leaf invariant)
  run topLevelLogsConfigInsteadOfInitBreaksInvariantTest =
    initWith(TopLevelLogsConfigInsteadOfInit)
      .then(attemptFailingPreCreation(TopLevel, NormalActor))
      .expect(
        not(preCreationTopLevelLogsInitAndTerminates)
        and not(preCreationChildLogsConfigAndEscalates)
        and not(invariant)
      )

  run childLeaksReservedNameBreaksInvariantTest =
    initWith(ChildLeaksReservedName)
      .then(attemptFailingPreCreation(Child, NormalActor))
      .expect(
        not(preCreationChildLogsConfigAndEscalates)
        and not(invariant)
      )

  run stressProcessesWhileSuspendedBreaksInvariantTest =
    initWith(StressProcessesWhileSuspended)
      .then(stressFail(SRestart))
      .then(stressPing)
      .expect(
        not(stressNeverProcessesOrStopsWhileSuspended)
        and not(invariant)
        and w.stress.processedWhileSuspendedOrFailed
      )

  run stressStopsWhileSuspendedBreaksInvariantTest =
    initWith(StressStopsWhileSuspended)
      .then(stressFail(SResume))
      .then(stressPingOfDeath)
      .expect(
        not(stressNeverProcessesOrStopsWhileSuspended)
        and not(invariant)
        and w.stress.stoppedWhileSuspendedOrFailed
      )

  run pinnedDetachesOnRestartBreaksInvariantTest =
    initWith(PinnedDetachesOnRestart)
      .then(killAndRestartOnDispatcher(Pinned))
      .then(queryDispatcherStatus(Pinned))
      .expect(
        not(dispatcherRestartsKeepActorResponsive)
        and not(invariant)
        and w.dispatcher.pinnedStatusRequests == 1
        and w.dispatcher.pinnedStatusOk == 0
      )

  run hookReusesOldUidBreaksInvariantTest =
    initWith(HookReusesOldUid)
      .then(stopChildAndRecreateInHook)
      .expect(
        not(childTerminatedRecreatesFreshInstance)
        and not(invariant)
      )

  run hookAllowsCreateWhileTerminatingBreaksInvariantTest =
    initWith(HookAllowsCreateWhileTerminating)
      .then(stopParentTriggeringHookFailure)
      .expect(
        not(terminatingParentRejectsHookRecreationAndFinishes)
        and not(invariant)
      )
}
