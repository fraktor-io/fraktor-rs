// SPDX-License-Identifier: Apache-2.0
// spec-kind: impl

// #301 candidate for docs/design/issue-301-post-restart-supervision.md.
// This projection has one parent and one child slot. The two local queues
// separate publication from dispatch. G2 seeds the earlier child wait and
// the retained Suspend/Recreate pair; replay is local to systemInvoke, while
// the parent's decision may run independently. actor_termination.qnt
// covers the actor tree, including how the G2 prefix arises and how Stop
// reaches siblings. This projection additionally checks cause identity in
// Resume. Logs, FSM timers and factory hooks use runtime observations.
module post_restart_supervision {
  type Kind = ReceiveFailure | PostRestart | StartFailure | DeciderPanic
  type Cause = { kind: Kind, serial: int }
  type Reason = NoCause | WithCause(Cause)
  type Failure = { uid: int, cause: Cause }
  type Origin = Supervisor | SelfStop
  type Command = Recreate(Cause) | Terminate(Origin) | Resume(Reason)
  type Choice = Default | CustomRestart | CustomStop | InlinePanic
  type Phase = Ready | WaitingForChild | Replaying | Closed
  type Mode = Fixed | SelfTerminates | StopInterruptsReplay | DropsReplay | IgnoresUid
    | ClearsFatalOnSuccess | OverwritesFatalOnFailure | SkipsFinalHook | PanickingPreRestartSetsFatal
    | ResumesWithPanic | ResumesFatalWithoutRestart | RestartsWithoutCause
    | DropsPostRestartFailure | DuplicatesPostRestartFailure | OmitsResuspend | OmitsRefusedRetry

  type Child = {
    phase: Phase, instance: int, suspend: int, fatal: bool,
    preHooks: List[int], postHooks: List[int], stopHooks: List[int],
    ranUserMessage: bool, lastRestart: Reason, terminated: int, restartRequests: int,
  }
  type Parent = {
    uid: int, decisions: List[Failure], issued: List[Command],
    panicLog: Reason,
  }
  type World = {
    mode: Mode, child: Child, parent: Parent,
    reports: List[Failure], commands: List[Command],
    nextSerial: int, stopDuringReplay: bool, stoppedBy: List[Origin], lostReplay: bool,
    postRestartFailures: int, stoppedInstance: int, expectedRestarts: int,
    expectedReports: int, expectedSuspend: int, restartDecisions: int,
  }
  var w: World

  pure val maxRestarts = 3

  pure def initial(mode: Mode): World = {
    mode: mode,
    child: { phase: Ready, instance: 1, suspend: 0, fatal: false,
      preHooks: [], postHooks: [], stopHooks: [], ranUserMessage: false, lastRestart: NoCause,
      terminated: 0, restartRequests: 0 },
    parent: { uid: 1, decisions: [], issued: [], panicLog: NoCause },
    reports: [], commands: [], nextSerial: 1, stopDuringReplay: false, stoppedBy: [], lostReplay: false,
    postRestartFailures: 0, stoppedInstance: 0, expectedRestarts: 0,
    expectedReports: 0, expectedSuspend: 0, restartDecisions: 0,
  }

  action initWith(mode: Mode): bool = w' = initial(mode)
  action init = initWith(Fixed)

  pure def report(x: World, kind: Kind): World = {
    val failure = { uid: x.parent.uid, cause: { kind: kind, serial: x.nextSerial } }
    { ...x, reports: x.reports.append(failure), nextSerial: x.nextSerial + 1,
      expectedReports: x.expectedReports + 1,
      expectedSuspend: x.expectedSuspend + 1,
      child: { ...x.child, suspend: x.child.suspend + 1 } }
  }

  pure def issue(x: World, message: Command): World =
    { ...x, commands: x.commands.append(message),
      parent: { ...x.parent, issued: x.parent.issued.append(message) } }

  pure def decide(x: World, failure: Failure, choice: Choice): World = {
    if (failure.uid != x.parent.uid and x.mode != IgnoresUid) x
    else {
      val asked = { ...x, parent: { ...x.parent, decisions: x.parent.decisions.append(failure) } }
      if (choice == InlinePanic) {
        // Non-/user inline decider: the panic belongs to the log, while the
        // surviving child's failure supplies the cause of Resume.
        val panicCause = { kind: DeciderPanic, serial: -failure.cause.serial }
        val logged = { ...asked, parent: { ...asked.parent, panicLog: WithCause(panicCause) } }
        if (x.child.instance == 0) logged
        else issue(logged, Resume(WithCause(if (x.mode == ResumesWithPanic) panicCause else failure.cause)))
      } else {
        val restart = choice == CustomRestart or (choice == Default and failure.cause.kind == ReceiveFailure)
        if (not(restart)) issue(asked, Terminate(Supervisor))
        else {
          // Pekko FaultHandling.scala:58-59,674-677 increments the child's
          // history before checking a positive limit without a time window.
          val requests = asked.child.restartRequests + 1
          val allowed = requests <= maxRestarts
          val tracked = { ...asked, restartDecisions: asked.restartDecisions + 1 }
          val counted = if (not(allowed) and x.mode == OmitsRefusedRetry) tracked
            else { ...tracked, child: { ...tracked.child, restartRequests: requests } }
          issue(counted, if (allowed) Recreate(failure.cause) else Terminate(Supervisor))
        }
      }
    }
  }

  pure def restarted(x: World, cause: Cause, ok: bool, prePanics: bool, replay: bool): World = {
    val child = x.child
    val instance = child.instance + 1
    val runPre = child.phase == Ready and not(child.fatal)
    val fatal = child.fatal or (prePanics and runPre and x.mode == PanickingPreRestartSetsFatal)
    val phase = if (ok or not(replay) or x.mode == DropsReplay) Ready else Replaying
    val updated = { ...x, lostReplay: x.lostReplay or (not(ok) and replay and x.mode == DropsReplay),
      postRestartFailures: if (ok) x.postRestartFailures else x.postRestartFailures + 1,
      expectedSuspend: x.expectedSuspend - (if (child.phase == Replaying) 0 else 1),
      child: { ...child, instance: instance, phase: phase,
        suspend: child.suspend - (if (child.phase == Replaying) 0 else 1),
        fatal: if (ok and x.mode == ClearsFatalOnSuccess) false else fatal or not(ok),
        preHooks: if (runPre) child.preHooks.append(child.instance) else child.preHooks,
        postHooks: child.postHooks.append(instance), lastRestart: WithCause(cause) } }
    if (ok) updated
    else {
      val failed = report(updated, PostRestart)
      match x.mode {
        | SelfTerminates => { ...failed, commands: failed.commands.append(Terminate(SelfStop)) }
        | DropsPostRestartFailure => { ...failed, reports: updated.reports }
        | DuplicatesPostRestartFailure => {
          val last = failed.reports[failed.reports.length() - 1]
          { ...failed, reports: failed.reports.append(last) }
        }
        | OmitsResuspend => { ...failed, child: { ...failed.child, suspend: updated.child.suspend } }
        | _ => failed
      }
    }
  }

  action receiveFailure = all {
    w.child.phase == Ready, w.child.instance > 0, w.child.suspend == 0, w.nextSerial <= 4,
    val failed = report(w, ReceiveFailure)
    w' = if (w.mode == OverwritesFatalOnFailure) { ...failed, child: { ...failed.child, fatal: false } } else failed,
  }

  action receiveUserMessage = all {
    w.child.phase == Ready, w.child.instance > 0, w.child.suspend == 0, not(w.child.ranUserMessage),
    w' = { ...w, child: { ...w.child, ranUserMessage: true } },
  }

  action parentHandles(choice: Choice): bool = all {
    w.reports.length() > 0,
    w' = decide({ ...w, reports: w.reports.tail(), expectedReports: w.expectedReports - 1 }, w.reports.head(), choice),
  }

  action runRecreate(ok: bool, prePanics: bool): bool = all {
    w.child.phase == Ready, w.child.instance > 0, w.child.suspend > 0, w.commands.length() > 0,
    match w.commands.head() {
      | Recreate(cause) => w' = restarted(
        { ...w, commands: w.commands.tail(), expectedRestarts: w.expectedRestarts + 1 }, cause, ok, prePanics, false)
      | _ => all { false, w' = w }
    },
  }

  // The first preRestart and its child wait precede this cut. The retained
  // Suspend/Recreate pair answers a different restart from the one failing
  // in finishRecreate. The pair adds and consumes exactly one suspend.
  pure val earlierCause: Cause = { kind: ReceiveFailure, serial: -1 }
  pure val retainedCause: Cause = { kind: ReceiveFailure, serial: 0 }
  action initG2(mode: Mode): bool = {
    val x = initial(mode)
    w' = { ...x, expectedSuspend: 1, child: { ...x.child, phase: WaitingForChild, suspend: 1, preHooks: [1] } }
  }

  action lastChildEndsWithFailedRestart = all {
    w.child.phase == WaitingForChild,
    w' = restarted({ ...w, expectedRestarts: w.expectedRestarts + 1 }, earlierCause, false, false, true),
  }

  action replayKeptRecreate = all {
    w.child.phase == Replaying,
    w' = restarted({ ...w, expectedRestarts: w.expectedRestarts + 1 }, retainedCause, true, false, false),
  }

  action handleTerminate = all {
    w.commands.length() > 0,
    w.child.phase == Ready or (w.child.phase == Replaying and w.mode == StopInterruptsReplay),
    match w.commands.head() {
      | Terminate(origin) => {
        val child = w.child
        val runHook = child.instance > 0 and not(child.fatal and w.mode == SkipsFinalHook)
        w' = { ...w, commands: [], stoppedBy: w.stoppedBy.append(origin),
          stopDuringReplay: w.stopDuringReplay or child.phase == Replaying,
          stoppedInstance: child.instance,
          child: { ...child, phase: Closed, instance: 0, terminated: child.terminated + 1,
            stopHooks: if (runHook) child.stopHooks.append(child.instance) else child.stopHooks } }
      }
      | _ => all { false, w' = w }
    },
  }

  action handleResume = all {
    w.commands.length() > 0, w.child.phase == Ready, w.child.suspend > 0,
    match w.commands.head() {
      | Resume(reason) => {
        val x = { ...w, commands: w.commands.tail() }
        if (x.child.instance == 0)
          w' = { ...x, expectedSuspend: x.expectedSuspend - 1,
            child: { ...x.child, instance: 1, suspend: x.child.suspend - 1 } }
        else match reason {
          | NoCause =>
            if (x.mode == RestartsWithoutCause) w' = restarted(x, earlierCause, true, false, false)
            else w' = { ...x, expectedSuspend: x.expectedSuspend - 1,
              child: { ...x.child, suspend: x.child.suspend - 1 } }
          | WithCause(cause) => {
            val tracked = if (x.child.fatal) { ...x, expectedRestarts: x.expectedRestarts + 1 } else x
            if (tracked.child.fatal and tracked.mode != ResumesFatalWithoutRestart)
              w' = restarted(tracked, cause, true, false, false)
            else w' = { ...tracked, expectedSuspend: tracked.expectedSuspend - 1,
              child: { ...tracked.child, suspend: tracked.child.suspend - 1 } }
          }
        }
      }
      | _ => all { false, w' = w }
    },
  }

  pure def isDeciderPanicReason(r: Reason): bool = match r {
    | WithCause(c) => c.kind == DeciderPanic
    | NoCause => false
  }
  pure def isDeciderPanicResume(cmd: Command): bool = match cmd {
    | Resume(r) => isDeciderPanicReason(r)
    | _ => false
  }
  val onlySupervisorIssuesStop = not(w.commands.indices().exists(i => w.commands[i] == Terminate(SelfStop)))
    and not(w.stoppedBy.indices().exists(i => w.stoppedBy[i] == SelfStop))
  val replayBeforeDelivery = not(w.stopDuringReplay) and not(w.lostReplay)
  val currentUidOnly = w.parent.decisions.indices().forall(i => w.parent.decisions[i].uid == w.parent.uid)
  val fatalMatchesPostRestartFailure = w.child.fatal == (w.postRestartFailures > 0)
  val installedInstanceRunsPostStop = w.stoppedInstance == 0 or w.child.stopHooks == [w.stoppedInstance]
  val resumeNeverCarriesDeciderPanic =
    not(w.parent.issued.indices().exists(i => isDeciderPanicResume(w.parent.issued[i])))
    and not(w.commands.indices().exists(i => isDeciderPanicResume(w.commands[i])))
    and not(isDeciderPanicReason(w.child.lastRestart))
  val restartsMatchContract = w.child.postHooks.length() == w.expectedRestarts
  val reportsAccountedFor = w.reports.length() == w.expectedReports
  val suspendBalanceMatchesContract = w.child.phase == Closed or w.child.suspend == w.expectedSuspend
  val retryHistoryCountsRefusedAttempts = w.child.restartRequests == w.restartDecisions
  val invariant = onlySupervisorIssuesStop and replayBeforeDelivery and currentUidOnly
    and fatalMatchesPostRestartFailure and installedInstanceRunsPostStop
    and resumeNeverCarriesDeciderPanic and restartsMatchContract
    and reportsAccountedFor and suspendBalanceMatchesContract
    and retryHistoryCountsRefusedAttempts
    and w.child.suspend >= 0 and w.child.terminated <= 1

  action chooseDecision = {
    nondet choice = oneOf(Set(Default, CustomRestart, CustomStop, InlinePanic))
    parentHandles(choice)
  }

  action step = any {
    receiveFailure, receiveUserMessage, chooseDecision,
    runRecreate(true, false), runRecreate(false, false), runRecreate(true, true),
    handleResume, handleTerminate, lastChildEndsWithFailedRestart, replayKeptRecreate,
    all { w.child.phase == Closed, w' = w },
  }

  // Seeds the replacement child and an old notice still in transit.
  action initWithOldFailure(mode: Mode): bool = {
    val x = initial(mode)
    w' = { ...x, parent: { ...x.parent, uid: 2 },
      reports: [{ uid: 1, cause: { kind: PostRestart, serial: 1 } }],
      expectedReports: 1 }
  }

  action initWithoutInstance(mode: Mode, commandAlreadySent: bool): bool = {
    val x = initial(mode)
    val cause = { kind: StartFailure, serial: 1 }
    w' = { ...x, expectedSuspend: 1, child: { ...x.child, instance: 0, suspend: 1 },
      reports: if (commandAlreadySent) [] else [{ uid: 1, cause: cause }],
      expectedReports: if (commandAlreadySent) 0 else 1,
      commands: if (commandAlreadySent) [Resume(WithCause(cause))] else [] }
  }

  action followUpWithoutCause = all {
    w.child.phase == Ready, w.child.fatal, w.child.suspend == 1, w.commands == [],
    w' = { ...w, commands: [Resume(NoCause)] },
  }

  val postRestartReported = w.reports.length() == 1
    and w.reports.head().cause.kind == PostRestart and w.reports.head().uid == w.parent.uid
    and w.child.fatal and w.child.suspend == 1
  val reachesThirdInstance = w.child.postHooks == [2, 3] and w.child.preHooks == [1]
  val replayCompleted = reachesThirdInstance and w.child.lastRestart == WithCause(retainedCause)
  val stoppedAfterReplay = replayCompleted and w.child.stopHooks == [3]
    and w.stoppedBy == [Supervisor] and w.child.terminated == 1
  val staleFailureHadNoEffect = w.parent.decisions == [] and w.child.restartRequests == 0
    and w.parent.issued == [] and w.commands == [] and w.reports == []
  val fatalStillSkipsPreRestart = w.child.fatal and w.child.instance == 4
    and w.child.preHooks == [1] and w.child.postHooks == [2, 3, 4]
  val resumedFromChildFailure = w.child.lastRestart == WithCause({ kind: PostRestart, serial: 2 })
  val resumedWithoutRebuilding = w.child.instance == 2 and w.child.suspend == 0 and w.child.postHooks == [2]
  val inlinePanicLogged = w.parent.panicLog == WithCause({ kind: DeciderPanic, serial: -2 })

  action initG2ForSampling = initG2(Fixed)
  action initOldUidForSampling = initWithOldFailure(Fixed)

  run theDefaultParentStopsTheInstalledInstanceTest =
    init.then(receiveFailure).then(parentHandles(Default)).then(runRecreate(false, false))
      .expect(postRestartReported and w.commands == [] and w.child.terminated == 0)
      .then(parentHandles(Default)).then(handleTerminate)
      .expect(invariant and w.parent.decisions.length() == 2 and w.child.restartRequests == 1
        and w.child.stopHooks == [2] and w.stoppedBy == [Supervisor] and w.child.terminated == 1)

  run customRestartUsesTheSameUidAndSkipsTheFailedInstanceHookTest =
    init.then(receiveFailure).then(parentHandles(CustomRestart)).then(runRecreate(false, false))
      .expect(postRestartReported and w.commands == [])
      .then(parentHandles(CustomRestart)).then(runRecreate(true, false)).then(receiveUserMessage)
      .expect(invariant and reachesThirdInstance and w.child.ranUserMessage and w.child.instance == 3
        and w.parent.decisions.length() == 2 and w.child.restartRequests == 2 and w.child.stopHooks == []
        and w.child.terminated == 0 and w.child.fatal)

  run missingSecondFailureNotificationIsDetectedTest =
    initWith(DropsPostRestartFailure).then(receiveFailure).then(parentHandles(Default)).then(runRecreate(false, false))
      .expect(not(postRestartReported) and not(reportsAccountedFor) and not(invariant)
        and w.child.fatal and w.child.suspend == 1 and w.reports == [] and w.child.terminated == 0)

  run duplicateSecondFailureNotificationIsDetectedTest =
    initWith(DuplicatesPostRestartFailure).then(receiveFailure).then(parentHandles(Default)).then(runRecreate(false, false))
      .expect(not(postRestartReported) and not(reportsAccountedFor) and not(invariant)
        and w.reports.length() == 2 and w.reports[0] == w.reports[1])

  run missingResuspendLetsTheFailedInstanceReceiveTest =
    initWith(OmitsResuspend).then(receiveFailure).then(parentHandles(Default)).then(runRecreate(false, false))
      .expect(not(postRestartReported) and not(suspendBalanceMatchesContract) and not(invariant)
        and w.child.fatal and w.child.suspend == 0)
      .then(receiveUserMessage).expect(w.child.ranUserMessage and not(invariant))

  run retryBudgetExhaustionStopsTheCurrentInstanceTest =
    init.then(receiveFailure).then(parentHandles(CustomRestart)).then(runRecreate(false, false))
      .expect(w.child.restartRequests == 1)
      .then(parentHandles(CustomRestart)).then(runRecreate(false, false))
      .expect(w.child.restartRequests == 2)
      .then(parentHandles(CustomRestart)).then(runRecreate(false, false))
      .expect(w.child.restartRequests == 3)
      .then(parentHandles(CustomRestart))
      .expect(w.commands == [Terminate(Supervisor)] and w.child.restartRequests == 4)
      .then(handleTerminate)
      .expect(invariant and w.parent.decisions.length() == 4 and w.child.restartRequests == 4
        and w.stoppedBy == [Supervisor] and w.child.stopHooks == [4] and w.child.terminated == 1)

  run omittingRefusedRetryCountIsDetectedTest =
    initWith(OmitsRefusedRetry).then(receiveFailure).then(parentHandles(CustomRestart)).then(runRecreate(false, false))
      .then(parentHandles(CustomRestart)).then(runRecreate(false, false))
      .then(parentHandles(CustomRestart)).then(runRecreate(false, false))
      .then(parentHandles(CustomRestart))
      .expect(w.commands == [Terminate(Supervisor)] and w.child.restartRequests == 3
        and not(retryHistoryCountsRefusedAttempts) and not(invariant))

  run g2ParentStopArrivesBeforeReplayCompletesTest =
    initG2(Fixed).then(lastChildEndsWithFailedRestart).then(parentHandles(Default))
      .expect(w.child.phase == Replaying and w.commands == [Terminate(Supervisor)] and invariant)
      .then(replayKeptRecreate).then(handleTerminate).expect(stoppedAfterReplay and invariant)

  run g2ParentStopArrivesAfterReplayCompletesTest =
    initG2(Fixed).then(lastChildEndsWithFailedRestart).then(replayKeptRecreate)
      .expect(replayCompleted and w.commands == [] and w.child.terminated == 0)
      .then(parentHandles(Default)).then(handleTerminate).expect(stoppedAfterReplay and invariant)

  run g2SelfTerminateIsDetectedEvenWithTheSameHooksTest =
    initG2(SelfTerminates).then(lastChildEndsWithFailedRestart).then(parentHandles(Default))
      .then(replayKeptRecreate).then(handleTerminate)
      .expect(replayCompleted and w.child.stopHooks == [3] and w.child.terminated == 1
        and w.stoppedBy == [SelfStop] and not(onlySupervisorIssuesStop) and not(invariant))

  run g2StopInterruptingReplayIsDetectedTest =
    initG2(StopInterruptsReplay).then(lastChildEndsWithFailedRestart).then(parentHandles(Default))
      .then(handleTerminate)
      .expect(not(replayBeforeDelivery) and not(invariant) and w.stoppedBy == [Supervisor] and w.child.stopHooks == [2])

  run g2DroppedReplayIsDetectedTest =
    initG2(DropsReplay).then(lastChildEndsWithFailedRestart).then(parentHandles(Default)).then(handleTerminate)
      .expect(not(replayBeforeDelivery) and not(invariant) and w.stoppedBy == [Supervisor] and w.child.stopHooks == [2])

  run staleUidUsesNoDecisionBudgetOrSendTest =
    initWithOldFailure(Fixed).then(parentHandles(CustomRestart)).expect(staleFailureHadNoEffect and invariant)
      .then(receiveFailure).then(parentHandles(CustomRestart))
      .expect(invariant and w.parent.decisions.head().uid == 2 and w.child.restartRequests == 1
        and w.parent.decisions.length() == 1 and w.parent.issued.length() == 1)

  run missingUidCheckConsumesBudgetAndSendsTest =
    initWithOldFailure(IgnoresUid).then(parentHandles(CustomRestart))
      .expect(not(currentUidOnly) and not(invariant) and w.parent.decisions.length() == 1 and w.child.restartRequests == 1
        and w.parent.issued.length() == 1)

  run fatalSurvivesSuccessAndNextReceiveFailureTest =
    init.then(receiveFailure).then(parentHandles(Default)).then(runRecreate(false, false))
      .then(parentHandles(CustomRestart)).then(runRecreate(true, false)).then(receiveUserMessage)
      .then(receiveFailure).then(parentHandles(Default)).then(runRecreate(true, false))
      .expect(invariant and fatalStillSkipsPreRestart)

  run clearingFatalOnSuccessRunsAnExtraPreRestartTest =
    initWith(ClearsFatalOnSuccess).then(receiveFailure).then(parentHandles(Default)).then(runRecreate(false, false))
      .then(parentHandles(CustomRestart)).then(runRecreate(true, false)).then(receiveUserMessage)
      .then(receiveFailure).then(parentHandles(Default)).then(runRecreate(true, false))
      .expect(not(fatalStillSkipsPreRestart) and not(fatalMatchesPostRestartFailure) and not(invariant)
        and w.child.preHooks == [1, 3] and w.child.instance == 4)

  run overwritingFatalOnNextFailureRunsAnExtraPreRestartTest =
    initWith(OverwritesFatalOnFailure).then(receiveFailure).then(parentHandles(Default)).then(runRecreate(false, false))
      .then(parentHandles(CustomRestart)).then(runRecreate(true, false)).then(receiveUserMessage)
      .then(receiveFailure).then(parentHandles(Default)).then(runRecreate(true, false))
      .expect(not(fatalStillSkipsPreRestart) and not(fatalMatchesPostRestartFailure) and not(invariant)
        and w.child.preHooks == [1, 3] and w.child.instance == 4)

  run omittingInstalledPostStopIsDetectedTest =
    initWith(SkipsFinalHook).then(receiveFailure).then(parentHandles(Default)).then(runRecreate(false, false))
      .then(parentHandles(CustomStop)).then(handleTerminate)
      .expect(not(installedInstanceRunsPostStop) and not(invariant)
        and w.child.terminated == 1 and w.stoppedBy == [Supervisor] and w.child.stopHooks == [])

  run preRestartPanicDoesNotSetFatalTest =
    init.then(receiveFailure).then(parentHandles(Default)).then(runRecreate(true, true))
      .expect(invariant and not(w.child.fatal) and w.reports == [] and w.child.postHooks == [2])

  run preRestartPanicSettingFatalIsDetectedTest =
    initWith(PanickingPreRestartSetsFatal).then(receiveFailure).then(parentHandles(Default)).then(runRecreate(true, true))
      .expect(not(fatalMatchesPostRestartFailure) and not(invariant)
        and w.child.fatal and w.reports == [] and w.child.postHooks == [2])

  run inlinePanicResumesFatalChildWithTheChildFailureAsCauseTest =
    init.then(receiveFailure).then(parentHandles(Default)).then(runRecreate(false, false))
      .then(parentHandles(InlinePanic))
      .expect(inlinePanicLogged and w.commands == [Resume(WithCause({ kind: PostRestart, serial: 2 }))])
      .then(handleResume)
      .expect(invariant and resumedFromChildFailure and w.child.instance == 3 and w.child.suspend == 0
        and w.child.preHooks == [1] and w.child.restartRequests == 1)

  run inlinePanicUsingItsLogCauseForResumeIsDetectedTest =
    initWith(ResumesWithPanic).then(receiveFailure).then(parentHandles(Default)).then(runRecreate(false, false))
      .then(parentHandles(InlinePanic)).then(handleResume)
      .expect(inlinePanicLogged and not(resumedFromChildFailure) and not(resumeNeverCarriesDeciderPanic) and not(invariant)
        and w.child.lastRestart == w.parent.panicLog)

  run fatalResumeOnlyRemovingSuspendIsDetectedTest =
    initWith(ResumesFatalWithoutRestart).then(receiveFailure).then(parentHandles(Default)).then(runRecreate(false, false))
      .then(parentHandles(InlinePanic)).then(handleResume)
      .expect(not(resumedFromChildFailure) and not(restartsMatchContract) and not(invariant)
        and resumedWithoutRebuilding and w.child.fatal)

  run causedResumeForANonfatalInstanceOnlyUnsuspendsTest =
    init.then(receiveFailure).then(parentHandles(InlinePanic)).then(handleResume)
      .expect(invariant and not(w.child.fatal) and w.child.instance == 1 and w.child.suspend == 0
        and w.child.preHooks == [] and w.child.postHooks == [] and w.child.lastRestart == NoCause)

  run inlinePanicLeavesAChildWithoutAnInstanceSuspendedTest =
    initWithoutInstance(Fixed, false).then(parentHandles(InlinePanic))
      .expect(invariant and w.child.instance == 0 and w.child.suspend == 1 and w.parent.issued == []
        and w.parent.panicLog == WithCause({ kind: DeciderPanic, serial: -1 }))

  run aDeliveredResumeWithoutAnInstanceStillRetriesCreateTest =
    initWithoutInstance(Fixed, true).then(handleResume)
      .expect(invariant and w.child.instance == 1 and w.child.suspend == 0 and w.child.postHooks == [])

  run aCauselessResumeForAFatalInstanceOnlyUnsuspendsTest =
    init.then(receiveFailure).then(parentHandles(Default)).then(runRecreate(false, false))
      .then(followUpWithoutCause).then(handleResume)
      .expect(invariant and resumedWithoutRebuilding and w.child.fatal)

  run restartingOnACauselessResumeIsDetectedTest =
    initWith(RestartsWithoutCause).then(receiveFailure).then(parentHandles(Default)).then(runRecreate(false, false))
      .then(followUpWithoutCause).then(handleResume)
      .expect(not(resumedWithoutRebuilding) and not(restartsMatchContract) and not(invariant)
        and w.child.instance == 3 and w.child.suspend == 0)
}
