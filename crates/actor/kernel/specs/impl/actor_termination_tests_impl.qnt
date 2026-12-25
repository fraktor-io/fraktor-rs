// SPDX-License-Identifier: Apache-2.0
// spec-kind: impl
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2009-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

// Full 113-run regression and negative-control suite for actor_termination.qnt.
// Split from actor_termination.qnt so Apalache verifies the model without
// compiling and typechecking 113 scenario runs (#1709). The normal `step`
// never takes runChildTermWithRespawn; the named runs and the MBT replay of
// their fixtures cover it (#1733).
module actor_termination_tests {
  import actor_termination_core.* from "./actor_termination_impl"

  action init = {
    nondet afo = Bool.oneOf()
    nondet fnRoot = Bool.oneOf()
    initWithRoot(Fixed, afo, fnRoot)
  }

  action initWith(md: Mode, afo: bool): bool = initWithRoot(md, afo, false)

  // ---- runs: the fixed design, stage 4a ------------------------------------

  // #349: spend the last permission, recover, then request Restart again.
  run guardianRestartBudgetTest =
    initWithRestartBudget(Fixed, false, false, 1).then(spawn("p")).then(sysStep("p", true))
      .then(send("p")).then(receive("p", true, DRestart))
      .expect(w.b.restarts == 0 and act(w, "p").sys == [Recreate])
      .then(sysStep("p", true)).then(send("p")).then(receive("p", true, DRestart))
      .expect(w.b.restarts == 0 and act(w, "p").sys == [Terminate] and invariant)
      .then(sysStep("p", true)).expect(phaseOf("p") == Free and act(w, "p").restarts == 1 and invariant)

  // Spawn the sibling after the first restart: the exhausted all-for-one
  // decision must now mark and stop both children, including the healthy one.
  run parentRestartBudgetTest =
    initWithRestartBudget(Fixed, true, false, 1).then(spawn("p")).then(sysStep("p", true))
      .then(spawn("c1")).then(sysStep("c1", true)).then(send("c1")).then(receive("c1", true, DRestart))
      .then(sysStep("p", true)).expect(w.b.restarts == 0 and act(w, "c1").sys == [Recreate])
      .then(sysStep("c1", true)).then(spawn("c2")).then(sysStep("c2", true))
      .then(send("c1")).then(receive("c1", true, DRestart)).then(sysStep("p", true))
      .expect(w.b.restarts == 0 and act(w, "p").toDie == Set("c1", "c2")
        and act(w, "c1").sys == [Terminate] and act(w, "c2").sys == [Terminate] and invariant)

  // Create comes first on the system queue, so a stop asked for before the
  // actor has started runs preStart, then postStop.
  run aStopBehindTheCreateRunsAfterPreStartTest =
    initWith(Fixed, false).then(spawn("p")).then(stop("p")).then(sysStep("p", true)).then(sysStep("p", true))
      .then(tellRest("p"))
      .expect(phaseOf("p") == Free and act(w, "p").postStops == 1 and w.notices.get({ name: "p", inc: 1 }) == 1 and invariant)

  // T1 to T4: the parent stays open and suspended until its last child's
  // notice, and closes in the run that handles it.
  run aParentClosesInTheRunOfItsLastChildsNoticeTest =
    initWith(Fixed, false).then(spawn("p")).then(sysStep("p", true)).then(spawn("c1")).then(sysStep("c1", true))
      .then(stop("p")).then(sysStep("p", true))
      .expect(act(w, "p").wait == WTermination and isOpen(w, "p") and act(w, "p").suspend == 1 and invariant)
      .then(sysStep("c1", true)).then(tellRest("c1")).then(sysStep("p", true))
      .expect(phaseOf("p") == Free and phaseOf("c1") == Free and act(w, "p").postStops == 1 and invariant)

  // The name stays taken until the parent has handled the child's notice.
  run theNameStaysTakenUntilTheParentLearnsTest =
    initWith(Fixed, false).then(spawn("p")).then(sysStep("p", true)).then(spawn("c1")).then(sysStep("c1", true))
      .then(stop("c1")).then(sysStep("c1", true))
      .expect(phaseOf("c1") == Closed and childrenOf(w, "p").contains("c1") and invariant)
      .then(tellRest("c1")).then(sysStep("p", true)).then(spawn("c1"))
      .expect(act(w, "c1").inc == 2 and phaseOf("c1") == Unborn and invariant)

  // An actor that failed to start and is stopped runs no postStop. The
  // guardian decides at once (Stop).
  run aFailedStartThatIsStoppedRunsNoPostStopTest =
    initWith(Fixed, false).then(spawn("p")).then(runSys("p", false, DRestart, DStop, false))
      .expect(act(w, "p").sys == [Terminate] and phaseOf("p") == StartFailed and invariant)
      .then(sysStep("p", true))
      .expect(phaseOf("p") == Free and act(w, "p").postStops == 0 and invariant)

  // A retried start stops the children of the failed attempt and creates the
  // instance in the run that handles the last one's notice.
  run aRetriedStartStopsTheAttemptsChildrenFirstTest =
    initWith(Fixed, false).then(spawn("p")).then(sysStep("p", true)).then(spawn("c1")).then(spawn("g"))
      .then(sysStep("c1", false)).then(sysStep("g", true)).then(sysStep("g", true))
      .expect(act(w, "g").suspend == 1 and act(w, "p").sys.length() == 1 and invariant)
      .then(sysStep("p", true)).then(sysStep("c1", true))
      .expect(act(w, "c1").wait == WCreation and phaseOf("c1") == StartFailed and act(w, "c1").suspend == 1)
      .then(sysStep("g", true)).then(sysStep("c1", true))
      .expect(phaseOf("c1") == Alive and act(w, "c1").suspend == 0 and phaseOf("g") == Free and invariant)

  // A restart waits for the children its preRestart stopped, and is resumed
  // by finishRecreate.
  run aRestartWaitsForTheChildrenItStoppedTest =
    initWith(Fixed, false).then(spawn("p")).then(sysStep("p", true)).then(spawn("c1")).then(sysStep("c1", true))
      .then(send("p")).then(receive("p", true, DRestart)).then(runSys("p", true, DRestart, DRestart, true))
      .expect(act(w, "p").wait == WRecreation and act(w, "p").suspend == 1 and invariant)
      .then(sysStep("c1", true)).then(sysStep("c1", true)).then(sysStep("p", true))
      .expect(act(w, "p").wait == WNone and act(w, "p").suspend == 0 and phaseOf("c1") == Free and invariant)

  // A parent that watches its child handles the child's notice before the
  // child's Terminated (T4).
  run aWatchingParentLearnsOfItsChildFirstTest =
    initWith(Fixed, false).then(spawn("p")).then(sysStep("p", true)).then(spawn("c1")).then(sysStep("c1", true))
      .then(stop("c1")).then(sysStep("c1", true)).then(tellRest("c1")).then(sysStep("p", true))
      .then(receive("p", false, DRestart))
      .expect(parentLearnsBeforeWatchers and invariant)

  // ---- runs: the fixed design, stage 4b ------------------------------------

  // #251: a start failure whose decider fails is the parent's failure; the
  // parent's restart recreates the child it keeps, and the retried start runs
  // in the child's own run, after the parent's restart has finished (depth 1).
  run anEscalatedStartFailureIsRetriedAfterTheParentRestartTest =
    initWith(Fixed, false).then(spawn("p")).then(sysStep("p", true)).then(spawn("c1")).then(sysStep("c1", false))
      .then(runSys("p", true, DEscalate, DRestart, false))
      .expect(act(w, "p").failed == "c1" and act(w, "p").sys == [Recreate] and act(w, "c1").sys == []
        and act(w, "c1").suspend == 1 and invariant)
      .then(sysStep("p", true))
      .expect(act(w, "p").restarting == 0 and act(w, "p").suspend == 0 and act(w, "c1").sys == [Recreate]
        and recoveryNotNested and invariant)
      .then(sysStep("c1", true))
      .expect(phaseOf("c1") == Alive and act(w, "c1").suspend == 0 and invariant)

  // Stage 4a's two queued retries, the Pekko way: the decision on c1's
  // failed start sends a Recreate; p fails, suspends c1 and is restarted, and
  // its finishRecreate sends c1 another Recreate. The first retry fails again
  // and tells p; the second creates the instance; the decision on the second
  // failure restarts it. Every suspend is answered.
  run twoRecreatesBehindAFailedStartAreBalancedTest =
    initWith(Fixed, false).then(spawn("p")).then(sysStep("p", true)).then(spawn("c1")).then(sysStep("c1", false))
      .then(sysStep("p", true)).then(send("p")).then(receive("p", true, DRestart)).then(sysStep("p", true))
      .expect(act(w, "c1").sys == [Recreate, Suspend, Recreate] and invariant)
      .then(sysStep("c1", false)).then(sysStep("c1", true)).then(sysStep("c1", true))
      .expect(phaseOf("c1") == Alive and act(w, "c1").suspend == 1 and act(w, "p").sys.length() == 1 and invariant)
      .then(sysStep("p", true)).then(sysStep("c1", true))
      .expect(phaseOf("c1") == Alive and act(w, "c1").suspend == 0 and act(w, "c1").restarts == 1 and settled
        and invariant)

  // #254, 1: a Recreate that reaches c1 while it waits for g (its own
  // restart) is kept aside and runs after that restart: c1 restarts twice.
  run aRecreateWhileWaitingForChildrenRunsAfterTheWaitTest =
    initWith(Fixed, true).then(spawn("p")).then(sysStep("p", true)).then(spawn("c1")).then(sysStep("c1", true))
      .then(spawn("c2")).then(sysStep("c2", true)).then(spawn("g")).then(sysStep("g", true))
      .then(send("c1")).then(receive("c1", true, DRestart)).then(sysStep("p", true))
      .then(runSys("c1", true, DRestart, DRestart, true))
      .expect(act(w, "c1").wait == WRecreation and invariant)
      .then(sysStep("c2", true)).then(sysStep("c2", true)).then(send("c2")).then(receive("c2", true, DRestart))
      .then(sysStep("p", true))
      .expect(act(w, "c1").sys == [Suspend, Recreate] and invariant)
      .then(sysStep("c1", true)).then(sysStep("c1", true))
      .expect(act(w, "c1").stash == [Suspend, Recreate] and act(w, "c1").sys == [] and invariant)
      .then(sysStep("g", true)).then(sysStep("g", true)).then(sysStep("c1", true))
      .expect(act(w, "c1").restarts == 1 and act(w, "c1").sys == [Suspend, Recreate] and act(w, "c1").stash == []
        and invariant)
      .then(sysStep("c1", true)).then(sysStep("c1", true))
      .expect(act(w, "c1").restarts == 2 and act(w, "c1").suspend == 0 and recoveryNotNested and invariant)

  // #254, 2: under all-for-one, a sibling that has not handled its Create is
  // suspended and recreated like the others: Create runs preStart, then the
  // restart runs preRestart and postRestart and counts.
  run anAllForOneRestartRestartsASiblingThatHasNotStartedTest =
    initWith(Fixed, true).then(spawn("p")).then(sysStep("p", true)).then(spawn("c1")).then(sysStep("c1", true))
      .then(spawn("c2")).then(send("c1")).then(receive("c1", true, DRestart)).then(sysStep("p", true))
      .expect(act(w, "c2").sys == [Create, Suspend, Recreate] and act(w, "c1").sys == [Recreate] and invariant)
      .then(sysStep("c2", true)).then(sysStep("c2", true)).then(sysStep("c2", true)).then(sysStep("c1", true))
      .expect(act(w, "c2").restarts == 1 and act(w, "c2").suspend == 0 and act(w, "c1").restarts == 1 and settled
        and invariant)

  // A parent whose preRestart keeps its children recreates them once it has
  // restarted (finishRecreate's survivors); its failure suspended them first.
  run aParentsRestartRecreatesTheChildrenItKeepsTest =
    initWith(Fixed, false).then(spawn("p")).then(sysStep("p", true)).then(spawn("c1")).then(sysStep("c1", true))
      .then(send("p")).then(receive("p", true, DRestart))
      .expect(act(w, "c1").sys == [Suspend] and act(w, "p").sys == [Recreate] and invariant)
      .then(sysStep("c1", true)).then(sysStep("p", true)).then(sysStep("c1", true))
      .expect(act(w, "c1").restarts == 1 and act(w, "c1").suspend == 0 and act(w, "p").restarts == 1 and settled
        and invariant)

  // A child's Failed waits while its parent has no instance (StashWhenFailed),
  // and a Failed from an incarnation the parent no longer holds is dropped
  // (handleFailure's uid check).
  run aFailedFromAnOldChildIsDroppedTest =
    initWith(Fixed, false).then(spawn("p")).then(spawn("c1")).then(sysStep("c1", true)).then(send("c1"))
      .then(receive("c1", true, DRestart)).then(sysStep("p", false))
      .expect(phaseOf("p") == StartFailed and act(w, "p").sys.length() == 2 and invariant)
      .then(sysStep("p", true))
      .expect(act(w, "p").stash.length() == 1 and invariant)
      .then(sysStep("p", true)).then(sysStep("c1", true)).then(sysStep("c1", true)).then(tellRest("c1"))
      .then(sysStep("p", true))
      .expect(phaseOf("p") == Alive and act(w, "p").stash == [] and act(w, "p").sys.length() == 1 and invariant)
      .then(spawn("c1")).then(sysStep("p", true))
      .expect(act(w, "c1").sys == [Create] and act(w, "c1").inc == 2 and invariant)

  // Children.makeChild: c2 is created while p's failure waits for the
  // guardian's Recreate, so it gets p's one suspend as a Suspend behind its
  // Create, and p's finishRecreate answers it with the Recreate it sends to
  // every survivor.
  run aChildCreatedUnderASuspendedParentGetsItsSuspendsTest =
    initWith(Fixed, false).then(spawn("p")).then(sysStep("p", true)).then(spawn("c1")).then(sysStep("c1", true))
      .then(send("p")).then(receive("p", true, DRestart)).then(spawn("c2"))
      .expect(act(w, "c2").sys == [Create, Suspend] and act(w, "p").sys == [Recreate] and invariant)
      .then(sysStep("c2", true)).then(sysStep("c2", true)).then(sysStep("c1", true))
      .expect(act(w, "c2").suspend == 1 and invariant)
      .then(sysStep("p", true)).then(sysStep("c1", true)).then(sysStep("c2", true))
      .expect(act(w, "c1").restarts == 1 and act(w, "c2").restarts == 1 and act(w, "c2").suspend == 0 and settled
        and invariant)

  // The same while p waits in its restart for c2 to stop: c1, stopped by
  // preRestart, is created again (as a handleChildTerminated hook would) and
  // is suspended until the Recreate of p's finishRecreate.
  run aChildCreatedWhileTheParentWaitsIsRecreatedSuspendedTest =
    initWith(Fixed, false).then(spawn("p")).then(sysStep("p", true)).then(spawn("c1")).then(sysStep("c1", true))
      .then(spawn("c2")).then(sysStep("c2", true)).then(send("p")).then(receive("p", true, DRestart))
      .then(runSys("p", true, DRestart, DRestart, true)).then(sysStep("c1", true)).then(sysStep("c1", true))
      .then(tellRest("c1")).then(sysStep("p", true)).then(spawn("c1"))
      .expect(act(w, "c1").inc == 2 and act(w, "c1").sys == [Create, Suspend] and act(w, "p").wait == WRecreation
        and invariant)
      .then(sysStep("c1", true)).then(sysStep("c1", true)).then(sysStep("c2", true)).then(sysStep("c2", true))
      .then(tellRest("c2")).then(sysStep("p", true))
      .expect(act(w, "c1").sys == [Recreate] and act(w, "c1").suspend == 1 and invariant)
      .then(sysStep("c1", true))
      .expect(act(w, "c1").restarts == 1 and act(w, "c1").suspend == 0 and act(w, "p").restarts == 1 and settled
        and invariant)

  // Under the /system guardian (ROOT), its decider fails on p's
  // escalation of c1's failure and resumes p; p's faultResume passes the
  // cause on to c1, the perpetrator, which clears c1's failure, and g, which
  // c1's failure suspended, is resumed and receives. (Under the /user
  // guardian the same failing decider stops everything: the #335 runs.)
  run aResumeAnswersThePerpetratorsFailureTest =
    initWith(Fixed, false).then(rootIsAFunctionRef).then(spawn("p")).then(sysStep("p", true)).then(spawn("c1")).then(sysStep("c1", true))
      .then(spawn("g")).then(sysStep("g", true)).then(send("c1")).then(receive("c1", true, DRestart))
      .then(runSys("p", true, DEscalate, DEscalate, false))
      .expect(act(w, "p").failed == "c1" and act(w, "p").sys == [Resume(true)] and invariant)
      .then(sysStep("p", true))
      .expect(act(w, "c1").sys == [Resume(true)] and invariant)
      .then(sysStep("g", true)).then(sysStep("c1", true)).then(sysStep("g", true)).then(send("g"))
      .then(receive("g", false, DRestart))
      .expect(act(w, "c1").failed == "" and act(w, "c1").suspend == 0 and act(w, "g").suspend == 0 and settled
        and invariant)

  // #478: the decider's Resume answers only the child that failed
  // (actor/FaultHandling.scala:373-376, 429-435). c1 and c2 fail in receive,
  // and both Failed wait on p's queue when p runs: p's Failed for c1 waits
  // before c2 is sent to, as in the system, where p's one run decides both.
  // p resumes c1 with the cause, while c2 stays suspended with its own
  // failure until p restarts it.
  run aResumeAnswersOnlyTheFailedChildTest =
    initWith(Fixed, false).then(spawn("p")).then(sysStep("p", true)).then(spawn("c1")).then(sysStep("c1", true))
      .then(spawn("c2")).then(sysStep("c2", true))
      .then(send("c1")).then(receive("c1", true, DRestart))
      .then(send("c2")).then(receive("c2", true, DRestart))
      .then(runSys("p", true, DResume, DRestart, false))
      .expect(act(w, "c1").sys == [Resume(true)] and act(w, "c2").sys == [] and act(w, "c2").suspend == 1
        and act(w, "c2").failed == "c2" and w.b.restarts == RESTARTS and invariant)
      .then(runSys("p", true, DRestart, DRestart, false))
      .expect(act(w, "c2").sys == [Recreate] and invariant)
      .then(sysStep("c1", true)).then(sysStep("c2", true))
      .expect(act(w, "c1").suspend == 0 and act(w, "c1").failed == "" and act(w, "c1").restarts == 0
        and act(w, "c2").suspend == 0 and act(w, "c2").failed == "" and act(w, "c2").restarts == 1
        and settled and settledMeansResumed and invariant)

  // The decider's Resume under all-for-one: Pekko's handleFailure answers it
  // before processFailure (actor/FaultHandling.scala:365-389), so p resumes
  // c1 alone and sends c2 nothing. The replay's strategies are one-for-one,
  // so this run is the model's only.
  run anAllForOneResumeAnswersOnlyTheFailedChildTest =
    initWith(Fixed, true).then(spawn("p")).then(sysStep("p", true)).then(spawn("c1")).then(sysStep("c1", true))
      .then(spawn("c2")).then(sysStep("c2", true))
      .then(send("c1")).then(receive("c1", true, DRestart))
      .then(runSys("p", true, DResume, DRestart, false))
      .expect(act(w, "c1").sys == [Resume(true)] and act(w, "c2").sys == [] and w.b.restarts == RESTARTS
        and invariant)
      .then(sysStep("c1", true))
      .expect(act(w, "c1").suspend == 0 and act(w, "c1").failed == "" and act(w, "c2").suspend == 0
        and settled and settledMeansResumed and invariant)

  // #332: c1 fails in receive and suspends g, and the decider of p, a
  // child of the guardian, fails on c1's own failure under one-for-one. p's
  // failure goes to the guardian (dungeon/FaultHandling.scala:306-314,
  // 226-234), whose Restart restarts p; p's finishRecreate restarts c1,
  // which it keeps, and c1's restarts g (:293-297). Nothing stays suspended.
  run aTopLevelActorTellsTheGuardianWhenItsDeciderFailsTest =
    initWith(Fixed, false).then(spawn("p")).then(sysStep("p", true)).then(spawn("c1"))
      .then(sysStep("c1", true)).then(spawn("g")).then(sysStep("g", true))
      .then(send("c1")).then(receive("c1", true, DRestart)).then(sysStep("g", true))
      .then(runSys("p", true, DEscalate, DRestart, false))
      .expect(act(w, "p").failed == "c1" and act(w, "p").sys == [Recreate] and invariant)
      .then(sysStep("p", true)).then(sysStep("c1", true)).then(sysStep("g", true))
      .expect(act(w, "p").restarts == 1 and act(w, "c1").restarts == 1 and act(w, "g").restarts == 1
        and settled and settledMeansResumed and invariant)

  // The failure leaves c1 suspended. Its kept Failed can be reconsidered
  // when suspension drops, while this default Stop leaves it stashed.
  run aFailedPostRestartLeavesKeptFailedSuspendedUntilParentsStopTest =
    initWith(Fixed, false).then(spawn("p")).then(sysStep("p", true)).then(spawn("c1")).then(sysStep("c1", true))
      .then(spawn("g")).then(send("c1")).then(receive("c1", true, DRestart)).then(sysStep("g", false))
      .then(sysStep("c1", true))
      .expect(act(w, "c1").stash.length() == 1 and invariant)
      .then(sysStep("p", true)).then(sysStep("c1", false))
      .expect(act(w, "c1").fatal and act(w, "c1").wait == WNone and act(w, "c1").suspend == 1
        and act(w, "c1").stash.length() == 1 and act(w, "c1").sys == []
        and act(w, "p").sys == [Failed({ ref: refOf(w, "c1"), kind: PostRestartFailure })] and invariant)
      .then(runSys("p", true, DDefault, DDefault, false)).then(sysStep("c1", true))
      .then(sysStep("g", true)).then(sysStep("g", true)).then(tellRest("g")).then(sysStep("c1", true))
      .then(tellRest("c1")).then(sysStep("p", true))
      .expect(phaseOf("c1") == Free and phaseOf("g") == Free and act(w, "c1").finalStopInstance == 2 and invariant)

  // Reach the G2 wait through real model transitions. c2's all-for-one
  // restart sends Suspend and Recreate while c1 waits for g.
  action reachG2Wait(md: Mode): bool =
    initWith(md, true).then(spawn("p")).then(sysStep("p", true)).then(spawn("c1")).then(sysStep("c1", true))
      .then(spawn("c2")).then(sysStep("c2", true)).then(spawn("g")).then(sysStep("g", true))
      .then(send("c1")).then(receive("c1", true, DRestart)).then(sysStep("p", true))
      .then(runSys("c1", true, DRestart, DRestart, true)).then(sysStep("c2", true)).then(sysStep("c2", true))
      .then(send("c2")).then(receive("c2", true, DRestart)).then(sysStep("p", true))
      .then(sysStep("c1", true)).then(sysStep("c1", true))
      .then(all { act(w, "c1").stash == [Suspend, Recreate], sysStep("g", true) })
      .then(sysStep("g", true)).then(sysStep("c1", false))

  // The new Stop may be published by p during replay. c1 processes it
  // after the protected prefix; its third instance supplies the final hook.
  run g2ParentsStopWaitsForTheSameSystemInvokeReplayTest =
    reachG2Wait(Fixed)
      .expect(act(w, "c1").instance == 2 and act(w, "c1").replay == 2 and invariant)
      .then(runSys("p", true, DDefault, DDefault, false))
      .expect(act(w, "c1").sys == [Suspend, Recreate, SupervisorStop("p")]
        and act(w, "c2").sys == [Recreate, SupervisorStop("p")] and w.g.postRestartDecisions == 1)
      .then(sysStep("c1", true)).then(sysStep("c1", true))
      .expect(act(w, "c1").replay == 0 and act(w, "c1").instance == 3
        and act(w, "c1").preRestarts == 1 and act(w, "c1").restarts == 1 and invariant)
      .then(sysStep("c1", true)).then(sysStep("c2", true)).then(sysStep("c2", true))
      .expect(phaseOf("c1") == Closed and act(w, "c1").finalStopInstance == 3
        and phaseOf("c2") == Closed and act(w, "c2").finalStopInstance > 0 and invariant)
      .then(tellRest("c1")).then(tellRest("c2"))
      .expect(w.notices.get(refOf(w, "c1")) == 1 and w.notices.get(refOf(w, "c2")) == 1 and invariant)

  run g2ParentCanDecideAfterReplayTest =
    reachG2Wait(Fixed).then(sysStep("c1", true)).then(sysStep("c1", true))
      .expect(act(w, "c1").instance == 3 and act(w, "c1").sys == [] and w.g.postRestartDecisions == 0)
      .then(runSys("p", true, DDefault, DDefault, false)).then(sysStep("c1", true))
      .expect(act(w, "c1").finalStopInstance == 3 and w.g.postRestartDecisions == 1 and invariant)

  run g2NewStopInterruptingReplayIsDetectedTest =
    reachG2Wait(InterruptRestartReplay).then(runSys("p", true, DDefault, DDefault, false)).then(sysStep("c1", true))
      .expect(not(postRestartStopFollowsReplay) and act(w, "c1").finalStopInstance == 2)

  run g2AllForOneStopMissingSiblingIsDetectedTest =
    reachG2Wait(PostRestartStopsOnlyFailedChild).then(runSys("p", true, DDefault, DDefault, false))
      .expect(not(postRestartStopReachesSiblings) and act(w, "c2").sys == [Recreate])

  action leafPostRestartFails(md: Mode): bool =
    initWith(md, false).then(spawn("p")).then(sysStep("p", true)).then(spawn("c1")).then(sysStep("c1", true))
      .then(send("c1")).then(receive("c1", true, DRestart)).then(sysStep("p", true)).then(sysStep("c1", false))

  run directPostRestartStopIsDetectedTest =
    leafPostRestartFails(DirectPostRestartStop)
      .expect(not(postRestartStopIsByParent) and phaseOf("c1") == Closed and act(w, "p").sys.length() == 1
        and not(isFailed(act(w, "p").sys.head())))

  run postRestartFailureCanBeRetriedAndFatalSurvivesSuccessTest =
    leafPostRestartFails(Fixed).then(sysStep("p", true)).then(sysStep("c1", true))
      .expect(act(w, "c1").instance == 3 and act(w, "c1").fatal and act(w, "c1").preRestarts == 1)
      .then(send("c1")).then(receive("c1", true, DRestart)).then(sysStep("p", true)).then(sysStep("c1", true))
      .expect(act(w, "c1").instance == 4 and act(w, "c1").fatal and act(w, "c1").preRestarts == 1 and invariant)

  // The old incarnation can have the same name, but its Failed must not
  // call the decider, consume restart permission or send a command.
  action queueOldPostRestartFailure: bool = setWorld(sendSys(w, "p", Failed({
    ref: { name: "c1", inc: 1 }, kind: PostRestartFailure,
  })))

  action replaceChildAndDeliverOldFailure(md: Mode): bool =
    initWith(md, false).then(spawn("p")).then(sysStep("p", true)).then(spawn("c1")).then(sysStep("c1", true))
      .then(stop("c1")).then(sysStep("c1", true)).then(tellRest("c1")).then(sysStep("p", true))
      .then(spawn("c1")).then(sysStep("c1", true)).then(queueOldPostRestartFailure).then(sysStep("p", true))

  run stalePostRestartUidTakesNoDecisionPermissionOrSendTest =
    replaceChildAndDeliverOldFailure(Fixed)
      .expect(act(w, "c1").inc == 2 and act(w, "c1").sys == [] and w.g.postRestartDecisions == 0
        and w.b.restarts == RESTARTS and invariant)

  run stalePostRestartUidWithoutAChildCheckConsumesPermissionTest =
    replaceChildAndDeliverOldFailure(NoChildCheck)
      .expect(act(w, "c1").inc == 2 and act(w, "c1").sys == [Recreate] and w.g.postRestartDecisions == 1
        and w.b.restarts == RESTARTS - 1)

  run topLevelPostRestartFailureUsesTheGuardiansDefaultStopTest =
    initWith(Fixed, false).then(spawn("p")).then(sysStep("p", true))
      .then(send("p")).then(receive("p", true, DDefault)).then(runSys("p", false, DDefault, DDefault, false))
      .expect(act(w, "p").fatal and act(w, "p").sys == [SupervisorStop(ROOT)] and w.g.postRestartDecisions == 1)
      .then(sysStep("p", true))
      .expect(act(w, "p").finalStopInstance == 2 and invariant)

  // ---- runs: the fixed design, #335 (the /user guardian goes down) ----------

  // ActorSystemSpec.scala:331-337: Kill to /user stops the guardian. p stops
  // c1 first and then itself (postStop once each), and no top-level actor
  // starts after.
  run aKilledGuardianStopsEveryActorTest =
    initWith(Fixed, false).then(spawn("p")).then(sysStep("p", true)).then(spawn("c1")).then(sysStep("c1", true))
      .then(killGuardian)
      .expect(w.guardianDown and act(w, "p").sys == [Terminate] and invariant)
      .then(sysStep("p", true))
      .expect(act(w, "p").wait == WTermination and act(w, "c1").sys == [Terminate] and invariant)
      .then(sysStep("c1", true)).then(tellRest("c1")).then(sysStep("p", true)).then(tellRest("p"))
      .expect(phaseOf("p") == Free and phaseOf("c1") == Free and act(w, "p").postStops == 1
        and act(w, "c1").postStops == 1 and settled and invariant)

  // ActorSystemSpec.scala:376-392: the guardian's decider fails on p's own
  // failure (Pekko's Escalate from /user), so the guardian goes down and
  // stops p.
  run aFailingGuardianDeciderStopsTheGuardianTest =
    initWith(Fixed, false).then(spawn("p")).then(sysStep("p", true)).then(send("p")).then(receive("p", true, DEscalate))
      .expect(w.guardianDown and act(w, "p").suspend == 1 and act(w, "p").sys == [Terminate] and invariant)
      .then(sysStep("p", true)).then(tellRest("p"))
      .expect(phaseOf("p") == Free and act(w, "p").postStops == 1 and settled and invariant)

  // The guardian's decider fails on p's failed start: the start is no longer
  // left as it is (stage 4a), the guardian goes down and stops p and the
  // child that p's failure suspended. Nothing is left suspended, so
  // settledMeansResumed holds without leaving anything out.
  run aFailingGuardianDeciderOnAFailedStartStopsItTest =
    initWith(Fixed, false).then(spawn("p")).then(spawn("c1")).then(sysStep("c1", true))
      .then(runSys("p", false, DRestart, DEscalate, false))
      .expect(w.guardianDown and phaseOf("p") == StartFailed and act(w, "p").sys == [Terminate]
        and act(w, "c1").sys == [Suspend] and invariant)
      .then(sysStep("p", true)).then(sysStep("c1", true)).then(sysStep("c1", true)).then(tellRest("c1"))
      .then(sysStep("p", true)).then(tellRest("p"))
      .expect(phaseOf("p") == Free and phaseOf("c1") == Free and act(w, "p").postStops == 0 and settled and invariant)

  // A top-level actor whose Create waits behind the Terminate of the
  // guardian's stop fails its start: the guardian, already down, keeps the
  // failure aside and decides nothing (its decider would fail again), and
  // the Terminate closes the actor. Pekko: ActorCell.scala:501-519.
  run aFailureUnderADownGuardianIsNotDecidedTest =
    initWith(Fixed, false).then(spawn("p")).then(killGuardian)
      .expect(act(w, "p").sys == [Create, Terminate] and invariant)
      .then(runSys("p", false, DRestart, DEscalate, false))
      .expect(phaseOf("p") == StartFailed and act(w, "p").sys == [Terminate] and w.g.guardianDowns == 1 and invariant)
      .then(sysStep("p", true)).then(tellRest("p"))
      .expect(phaseOf("p") == Free and act(w, "p").postStops == 0 and settled and invariant)

  // Once the guardian is down, no top-level actor starts (Children.scala:313-314),
  // not even in the slot of one that has gone.
  run noTopLevelActorStartsUnderADownGuardianTest =
    initWith(Fixed, false).then(spawn("p")).then(sysStep("p", true)).then(killGuardian).then(sysStep("p", true))
      .then(tellRest("p")).expect(phaseOf("p") == Free and invariant).then(spawn("p")).fail()

  // ---- runs: the mistakes, stage 4a ---------------------------------------

  run closeWithChildrenLosesTheChildsNoticeTest =
    initWith(CloseWithChildren, false).then(spawn("p")).then(sysStep("p", true)).then(spawn("c1"))
      .then(sysStep("c1", true)).then(stop("p")).then(sysStep("p", true))
      .expect(not(noCloseBeforeChildren))
      .then(sysStep("c1", true))
      .expect(not(noLostChildTerminated))

  run notifyBeforePostStopTellsTheWatcherTooEarlyTest =
    initWith(NotifyBeforePostStop, false).then(spawn("p")).then(sysStep("p", true)).then(spawn("c1"))
      .then(sysStep("c1", true)).then(stop("p")).then(sysStep("p", true))
      .expect(not(noticesAfterTheEnd))

  run watchersFirstLetsTheParentSeeTerminatedFirstTest =
    initWith(WatchersFirst, false).then(spawn("p")).then(sysStep("p", true)).then(spawn("c1"))
      .then(sysStep("c1", true)).then(stop("c1")).then(sysStep("c1", true)).then(receive("p", false, DRestart))
      .expect(not(parentLearnsBeforeWatchers))

  run earlyNameReleaseFreesTheNameOfALiveActorTest =
    initWith(EarlyNameRelease, false).then(spawn("p")).then(sysStep("p", true)).then(spawn("c1"))
      .then(sysStep("c1", true)).then(spawn("g")).then(sysStep("g", true)).then(stop("c1")).then(sysStep("c1", true))
      .expect(not(namesHeldWhileLive))

  run syncStopClosesBeforeTheCreateTest =
    initWith(SyncStop, false).then(spawn("p")).then(sysStep("p", true)).then(spawn("c1")).then(stop("c1"))
      .expect(not(createBeforeTerminate))

  run keepWatchingSendsTerminatedToAStoppingActorTest =
    initWith(KeepWatching, false).then(spawn("p")).then(sysStep("p", true)).then(spawn("c1"))
      .then(sysStep("c1", true)).then(stop("p")).then(sysStep("p", true)).then(sysStep("c1", true))
      .then(tellRest("c1"))
      .expect(not(noTerminatedToAStoppingWatcher))

  run noCreationWaitKeepsTheAttemptsChildrenTest =
    initWith(NoCreationWait, false).then(spawn("p")).then(sysStep("p", true)).then(spawn("c1")).then(spawn("g"))
      .then(sysStep("c1", false)).then(sysStep("p", true)).then(sysStep("c1", true))
      .expect(not(retryWithoutTheAttemptsChildren))

  run noRecreationWaitRestartsBeforeTheChildrenGoTest =
    initWith(NoRecreationWait, false).then(spawn("p")).then(sysStep("p", true)).then(spawn("c1"))
      .then(sysStep("c1", true)).then(send("p")).then(receive("p", true, DRestart))
      .then(runSys("p", true, DRestart, DRestart, true))
      .expect(not(restartAfterStoppedChildren))

  run noTerminateToChildrenWaitsForeverTest =
    initWith(NoTerminateToChildren, false).then(spawn("p")).then(sysStep("p", true)).then(spawn("c1"))
      .then(sysStep("c1", true)).then(stop("p")).then(sysStep("p", true))
      .expect(not(waitsEnd))

  run notifyTwiceTellsTheWatcherTwiceTest =
    initWith(NotifyTwice, false).then(spawn("p")).then(sysStep("p", true)).then(stop("p")).then(sysStep("p", true))
      .then(tellRest("p"))
      .expect(not(noticesOnce))

  run keepSuspendedLeavesARestartedActorSuspendedTest =
    initWith(KeepSuspended, false).then(spawn("p")).then(sysStep("p", true)).then(send("p"))
      .then(receive("p", true, DRestart)).then(sysStep("p", true))
      .expect(not(settledMeansResumed))

  // ---- runs: the mistakes, stage 4b ---------------------------------------

  // p fails and does not suspend c1, so c1 receives before p's decision.
  run noSuspendChildrenLetsAChildReceiveUnderAFailedParentTest =
    initWith(NoSuspendChildren, false).then(spawn("p")).then(sysStep("p", true)).then(spawn("c1"))
      .then(sysStep("c1", true)).then(send("p")).then(receive("p", true, DRestart)).then(send("c1"))
      .then(receive("c1", false, DRestart))
      .expect(not(noReceiveUnderAFailedParent))

  // p's start failed; c1's Failed is decided at once, without p's instance.
  run noStashWhenFailedDecidesWithoutAnInstanceTest =
    initWith(NoStashWhenFailed, false).then(spawn("p")).then(spawn("c1")).then(sysStep("c1", true)).then(send("c1"))
      .then(receive("c1", true, DRestart)).then(sysStep("p", false)).then(sysStep("p", true))
      .expect(not(decideWithInstance))

  // c1 waits for g in its restart and handles the next Recreate at once: a
  // second restart begins inside the first.
  run noStashWhileWaitingNestsTheRestartTest =
    initWith(NoStashWhileWaiting, true).then(spawn("p")).then(sysStep("p", true)).then(spawn("c1"))
      .then(sysStep("c1", true)).then(spawn("c2")).then(sysStep("c2", true)).then(spawn("g")).then(sysStep("g", true))
      .then(send("c1")).then(receive("c1", true, DRestart)).then(sysStep("p", true))
      .then(runSys("c1", true, DRestart, DRestart, true)).then(sysStep("c2", true)).then(sysStep("c2", true))
      .then(send("c2")).then(receive("c2", true, DRestart)).then(sysStep("p", true))
      .then(sysStep("c1", true)).then(sysStep("c1", true))
      .expect(not(recoveryNotNested))

  // Stage 4a's skip: the Recreate is dropped while c1 waits, the Suspend
  // before it is kept and replayed, and nothing resumes c1.
  run dropRecreateWhileWaitingLeavesTheActorSuspendedTest =
    initWith(DropRecreateWhileWaiting, true).then(spawn("p")).then(sysStep("p", true)).then(spawn("c1"))
      .then(sysStep("c1", true)).then(spawn("c2")).then(sysStep("c2", true)).then(spawn("g")).then(sysStep("g", true))
      .then(send("c1")).then(receive("c1", true, DRestart)).then(sysStep("p", true))
      .then(runSys("c1", true, DRestart, DRestart, true)).then(sysStep("c2", true)).then(sysStep("c2", true))
      .then(send("c2")).then(receive("c2", true, DRestart)).then(sysStep("p", true))
      .then(sysStep("c1", true)).then(sysStep("c1", true)).then(sysStep("g", true)).then(sysStep("g", true))
      .then(tellRest("g")).then(sysStep("c1", true)).then(sysStep("c1", true)).then(sysStep("c2", true))
      .expect(not(settledMeansResumed))

  // Stage 4a's guard: the second Recreate finds the failed start undecided
  // and does nothing, so the Suspend before it is never answered.
  run ignoreUndecidedRecreateLeavesTheChildSuspendedTest =
    initWith(IgnoreUndecidedRecreate, false).then(spawn("p")).then(sysStep("p", true)).then(spawn("c1"))
      .then(sysStep("c1", false)).then(sysStep("p", true)).then(send("p")).then(receive("p", true, DRestart))
      .then(sysStep("p", true)).then(sysStep("c1", false)).then(sysStep("c1", true)).then(sysStep("c1", true))
      .then(sysStep("p", true)).then(sysStep("c1", true))
      .expect(not(settledMeansResumed))

  // Stage 4a's form: p's restart keeps c1 but does not recreate it, so the
  // Suspend of p's failure is never answered.
  run noSurvivorRecreateLeavesTheChildSuspendedTest =
    initWith(NoSurvivorRecreate, false).then(spawn("p")).then(sysStep("p", true)).then(spawn("c1"))
      .then(sysStep("c1", true)).then(send("p")).then(receive("p", true, DRestart)).then(sysStep("c1", true))
      .then(sysStep("p", true))
      .expect(not(settledMeansResumed))

  // The Failed of c1's first incarnation is decided for its second one,
  // which is not suspended.
  run noChildCheckRecreatesAnUnsuspendedChildTest =
    initWith(NoChildCheck, false).then(spawn("p")).then(spawn("c1")).then(sysStep("c1", true)).then(send("c1"))
      .then(receive("c1", true, DRestart)).then(sysStep("p", false)).then(sysStep("p", true))
      .then(sysStep("p", true)).then(sysStep("c1", true)).then(sysStep("c1", true)).then(tellRest("c1"))
      .then(sysStep("p", true)).then(spawn("c1")).then(sysStep("p", true)).then(sysStep("c1", true))
      .then(sysStep("c1", true))
      .expect(not(recreateReachesASuspendedActor))

  // c2 is created under p while p's failure is unanswered and gets no
  // Suspend, so it receives before the guardian's decision on p.
  run noSuspendInheritanceLetsANewChildReceiveUnderAFailedParentTest =
    initWith(NoSuspendInheritance, false).then(spawn("p")).then(sysStep("p", true)).then(spawn("c1"))
      .then(sysStep("c1", true)).then(send("p")).then(receive("p", true, DRestart)).then(spawn("c2"))
      .then(sysStep("c2", true)).then(send("c2")).then(receive("c2", false, DRestart))
      .expect(not(noReceiveUnderAFailedParent))

  // p's faultResume resumes c1 without the cause, so c1 keeps its failure,
  // and g receives under it (ROOT is the /system guardian, as in
  // aResumeAnswersThePerpetratorsFailureTest).
  run resumeWithoutCauseLeavesThePerpetratorFailedTest =
    initWith(ResumeWithoutCause, false).then(rootIsAFunctionRef).then(spawn("p")).then(sysStep("p", true)).then(spawn("c1"))
      .then(sysStep("c1", true)).then(spawn("g")).then(sysStep("g", true)).then(send("c1"))
      .then(receive("c1", true, DRestart)).then(runSys("p", true, DEscalate, DEscalate, false)).then(sysStep("p", true))
      .then(sysStep("g", true)).then(sysStep("c1", true)).then(sysStep("g", true)).then(send("g"))
      .then(receive("g", false, DRestart))
      .expect(not(noReceiveUnderAFailedParent))

  // All-for-one without the Suspend first: c2 runs faultRecreate unsuspended.
  run noSuspendFirstRecreatesAnUnsuspendedSiblingTest =
    initWith(NoSuspendFirst, true).then(spawn("p")).then(sysStep("p", true)).then(spawn("c1")).then(sysStep("c1", true))
      .then(spawn("c2")).then(sysStep("c2", true)).then(send("c1")).then(receive("c1", true, DRestart))
      .then(sysStep("p", true)).then(sysStep("c2", true))
      .expect(not(recreateReachesASuspendedActor))

  // p's decider fails on c1's failed start and p's failure suspends c1 a
  // second time; the one Recreate of p's finishRecreate leaves c1 suspended.
  run suspendThePerpetratorLeavesItSuspendedTest =
    initWith(SuspendThePerpetrator, false).then(spawn("p")).then(sysStep("p", true)).then(spawn("c1"))
      .then(sysStep("c1", false)).then(runSys("p", true, DEscalate, DRestart, false)).then(sysStep("p", true))
      .expect(act(w, "c1").sys == [Suspend, Recreate])
      .then(sysStep("c1", true)).then(sysStep("c1", true))
      .expect(not(settledMeansResumed))

  // Queuing a self-stop is wrong even if replay still finishes in order.
  run postRestartSelfStopAtTheTailIsDetectedTest =
    reachG2Wait(StopAtTheTail)
      .expect(not(postRestartStopIsByParent) and act(w, "c1").sys == [Suspend, Recreate, SelfStopAfterRestart])
      .then(sysStep("c1", true)).then(sysStep("c1", true)).then(sysStep("c1", true))
      .expect(act(w, "c1").finalStopInstance == 3 and w.g.postRestartDecisions == 0 and not(postRestartStopIsByParent))

  // An actor waiting in Creation for the child of its first failed attempt
  // stays in that wait until the child has gone, and then starts again; a
  // Recreate that reaches it inside that wait cannot be made by this model
  // (only a parent outside its steps could send one), so the run pins the
  // wait and its child, and the mistake about it is below.
  run aRecreateWhileWaitingInCreationIsKeptTest =
    initWith(Fixed, false).then(spawn("p")).then(sysStep("p", true)).then(spawn("c1")).then(spawn("g"))
      .then(sysStep("c1", false)).then(sysStep("g", true)).then(sysStep("g", true)).then(sysStep("p", true))
      .then(sysStep("c1", true))
      .expect(act(w, "c1").wait == WCreation and act(w, "c1").phase == StartFailed and act(w, "c1").children == Set("g"))
      .then(sysStep("g", true)).then(sysStep("c1", true))
      .expect(act(w, "c1").phase == Alive and act(w, "c1").children == Set() and act(w, "c1").wait == WNone)

  // The mistake: a Recreate runs inside a wait instead of being kept aside
  // (shouldStash lets it through for this mode, Creation included). The model
  // puts no Recreate in c1's Creation wait, so here the mode behaves as
  // NoStashWhileWaiting; the run pins the wait.
  run handleRecreateUnderCreationRunsInsideTheWaitTest =
    initWith(HandleRecreateUnderCreation, false).then(spawn("p")).then(sysStep("p", true)).then(spawn("c1"))
      .then(spawn("g")).then(sysStep("c1", false)).then(sysStep("g", true)).then(sysStep("g", true))
      .then(sysStep("p", true)).then(sysStep("c1", true))
      .expect(act(w, "c1").wait == WCreation and act(w, "c1").children == Set("g") and act(w, "c1").stash == [])
      .then(sysStep("g", false))
      .expect(act(w, "c1").wait == WCreation and act(w, "c1").phase == StartFailed and act(w, "c1").children == Set("g"))

  // #319, in the shape measured on c6a52e7 (design 11.13.4: the deciding
  // top-level actor, the failing parent and its child all stay suspended).
  // c1 fails in receive and suspends g; p's decision fails on c1's own
  // failure, and p, a child of the guardian, tells nobody. p waits for an
  // answer that never comes, so p, c1 and g stay suspended once nothing is
  // in progress. The fixed design reports p's failure to the guardian, whose
  // decision restarts p (aTopLevelActorTellsTheGuardianWhenItsDeciderFailsTest).
  run untoldEscalationLeavesTheParentSuspendedTest =
    initWith(UntoldEscalation, false).then(spawn("p")).then(sysStep("p", true)).then(spawn("c1"))
      .then(sysStep("c1", true)).then(spawn("g")).then(sysStep("g", true))
      .then(send("c1")).then(receive("c1", true, DRestart)).then(sysStep("g", true))
      .then(runSys("p", true, DEscalate, DRestart, false))
      .expect(act(w, "p").failed == "c1" and act(w, "p").sys == [] and settled)
      .expect(act(w, "p").suspend == 1 and act(w, "c1").suspend == 1 and act(w, "g").suspend == 1)
      .expect(not(settledMeansResumed))

  // The boundary of the mode: an escalated failure is told, as in c6a52e7
  // (the decider that fails on it is not the child's own). g's start fails,
  // c1's decision fails on it, and p's decision fails on c1's escalation:
  // p tells the guardian, whose Restart puts a Recreate on p's queue.
  run untoldEscalationStillTellsAnEscalatedFailureTest =
    initWith(UntoldEscalation, false).then(spawn("p")).then(sysStep("p", true)).then(spawn("c1"))
      .then(sysStep("c1", true)).then(spawn("g")).then(sysStep("g", false))
      .then(runSys("c1", true, DEscalate, DRestart, false))
      .then(runSys("p", true, DEscalate, DRestart, false))
      .expect(act(w, "c1").failed == "g" and act(w, "p").failed == "c1" and act(w, "p").sys == [Recreate] and invariant)

  // ---- runs: the mistakes, #335 ----------------------------------------------

  // main before #335: the guardian's failing decider resumes p, which goes on.
  run guardianIgnoresFailureLeavesTheTopLevelActorTest =
    initWith(GuardianIgnoresFailure, false).then(spawn("p")).then(sysStep("p", true)).then(send("p"))
      .then(receive("p", true, DEscalate)).then(sysStep("p", true))
      .expect(w.guardianDown and phaseOf("p") == Alive and settled and not(aDownGuardianLeavesNoActor))

  // A top-level actor starts after the guardian is down.
  run guardianKeepsSpawningStartsATopLevelActorTest =
    initWith(GuardianKeepsSpawning, false).then(spawn("p")).then(sysStep("p", true)).then(killGuardian)
      .then(sysStep("p", true)).then(tellRest("p")).then(spawn("p")).then(sysStep("p", true))
      .expect(phaseOf("p") == Alive and settled and not(aDownGuardianLeavesNoActor))

  // ---- runs: #336, a preRestart that panics --------------------------------

  // A preRestart that panics (under the catcher) does not end the restart:
  // postRestart runs on a new instance, FailedFatally stays unset, and the
  // actor receives again (SupervisorSpec.scala:421-460).
  run aPanickingPreRestartStillRestartsTest =
    initWith(Fixed, false).then(spawn("p")).then(sysStep("p", true)).then(send("p"))
      .then(receive("p", true, DRestart)).then(runSysWith("p", true, DRestart, DRestart, false, false))
      .expect(phaseOf("p") == Alive and act(w, "p").wait == WNone and act(w, "p").suspend == 0
        and act(w, "p").restarts == 1 and not(act(w, "p").fatal) and invariant)
      .then(send("p")).then(receive("p", false, DRestart))
      .expect(invariant)

  // A preRestart that stopped its children and then panicked waits for them
  // (Recreation), as one that returned does (FaultHandling.scala:114).
  run aPanickingPreRestartWaitsForTheChildrenItStoppedTest =
    initWith(Fixed, false).then(spawn("p")).then(sysStep("p", true)).then(spawn("c1")).then(sysStep("c1", true))
      .then(send("p")).then(receive("p", true, DRestart)).then(runSysWith("p", true, DRestart, DRestart, true, false))
      .expect(act(w, "p").wait == WRecreation and act(w, "p").suspend == 1 and invariant)
      .then(sysStep("c1", true)).then(sysStep("c1", true)).then(sysStep("p", true))
      .expect(act(w, "p").wait == WNone and act(w, "p").suspend == 0 and act(w, "p").restarts == 1 and invariant)

  // The panic of the first restart's preRestart leaves FailedFatally unset,
  // so the next restart runs preRestart again (dungeon/FaultHandling.scala
  // :104 runs it unless the actor failed fatally).
  run aPanickingPreRestartDoesNotSkipTheNextPreRestartTest =
    initWith(Fixed, false).then(spawn("p")).then(sysStep("p", true)).then(send("p"))
      .then(receive("p", true, DRestart)).then(runSysWith("p", true, DRestart, DRestart, false, false))
      .then(send("p")).then(receive("p", true, DRestart)).then(sysStep("p", true))
      .expect(act(w, "p").preRestarts == 2 and act(w, "p").restarts == 2 and not(act(w, "p").fatal) and settled
        and invariant)

  // The restart ends at the panic: p is left suspended with nothing in progress.
  run preRestartPanicAbortsLeavesTheActorSuspendedTest =
    initWith(PreRestartPanicAborts, false).then(spawn("p")).then(sysStep("p", true)).then(send("p"))
      .then(receive("p", true, DRestart)).then(runSysWith("p", true, DRestart, DRestart, false, false))
      .expect(not(settledMeansResumed))

  // The panic sets FailedFatally: p handles the Recreate of its next failure.
  run preRestartPanicFatalRunsALaterRecreateTest =
    initWith(PreRestartPanicFatal, false).then(spawn("p")).then(sysStep("p", true)).then(send("p"))
      .then(receive("p", true, DRestart)).then(runSysWith("p", true, DRestart, DRestart, false, false))
      .then(send("p")).then(receive("p", true, DRestart)).then(sysStep("p", true))
      .expect(not(preRestartPanicIsNotFatal) and act(w, "p").preRestarts == 1)


  // The guardian decides p's failed start while it is down; its failing
  // decider takes it down a second time.
  run decideUnderADownGuardianGoesDownTwiceTest =
    initWith(DecideUnderADownGuardian, false).then(spawn("p")).then(killGuardian)
      .then(runSys("p", false, DRestart, DEscalate, false))
      .expect(w.g.guardianDowns == 2 and not(guardianGoesDownOnce) and not(noDecisionUnderADownGuardian))

  // ---- runs: who marks a child to die (#347) -------------------------------

  // p, c1 and g are up, c1 is stopped from outside and waits for g, and p
  // fails; the guardian restarts p with a preRestart that keeps the children.
  // A child stopped by anyone but its parent is not waited for: p's restart
  // runs postRestart at once (dungeon/FaultHandling.scala:114), and c1, a
  // survivor, gets the Suspend of p's failure and the Recreate of p's restart
  // while it waits for g in Termination. It is only suspended there, so it
  // takes both (#348): faultSuspend, then faultRecreate's faultResume for an
  // actor that is not normal (:115-117), which leaves the suspend of its
  // terminate and passes the Suspend and the Resume on to g.
  run aChildStoppedFromOutsideIsNotWaitedForTest =
    initWith(Fixed, false).then(spawn("p")).then(sysStep("p", true)).then(spawn("c1")).then(sysStep("c1", true))
      .then(spawn("g")).then(sysStep("g", true)).then(stop("c1")).then(sysStep("c1", true))
      .expect(act(w, "c1").wait == WTermination and act(w, "p").toDie == Set() and invariant)
      .then(send("p")).then(receive("p", true, DRestart)).then(runSys("p", true, DRestart, DRestart, false))
      .expect(act(w, "p").wait == WNone and act(w, "p").restarts == 1 and isOpen(w, "c1") and invariant)
      .then(sysStep("c1", true)).then(sysStep("c1", true))
      .expect(act(w, "c1").stash == [] and act(w, "c1").suspend == 1 and act(w, "c1").restarts == 0
        and act(w, "g").sys == [Terminate, Suspend, Resume(false)] and invariant)
      .then(sysStep("g", true)).then(tellRest("g")).then(sysStep("c1", true)).then(tellRest("c1"))
      .then(sysStep("p", true))
      .expect(phaseOf("c1") == Free and phaseOf("g") == Free and act(w, "p").restarts == 1 and settled and invariant)

  // c1 fails and p decides Stop; then p fails and is restarted with a
  // preRestart that keeps the children. A child the parent's decision
  // stopped is waited for: the Stop marks it
  // (actor/FaultHandling.scala:677 through dungeon/Children.scala:132-145),
  // and p's restart that keeps its children runs postRestart only once c1
  // has gone.
  run aChildStoppedByADecisionIsWaitedForTest =
    initWith(Fixed, false).then(spawn("p")).then(sysStep("p", true)).then(spawn("c1")).then(sysStep("c1", true))
      .then(spawn("g")).then(sysStep("g", true)).then(send("c1")).then(receive("c1", true, DRestart))
      .then(runSys("p", true, DStop, DRestart, false)).then(send("p")).then(receive("p", true, DRestart))
      .then(runSys("p", true, DRestart, DRestart, false))
      .expect(act(w, "p").wait == WRecreation and act(w, "p").toDie == Set("c1") and act(w, "p").restarts == 0
        and invariant)
      .then(sysStep("c1", true)).then(sysStep("c1", true)).then(sysStep("g", true)).then(sysStep("g", true))
      .then(tellRest("g")).then(sysStep("c1", true)).then(tellRest("c1"))
      .expect(act(w, "p").wait == WRecreation and phaseOf("c1") == Closed and act(w, "p").restarts == 0 and invariant)
      .then(sysStep("p", true))
      .expect(act(w, "p").wait == WNone and act(w, "p").restarts == 1 and settled and invariant)

  // c1 fails and p decides Stop; then p fails and is restarted with a
  // preRestart that keeps the children, and waits in Recreation for c1. Only
  // now is c2 stopped from outside. p goes on waiting for c1 alone: the stop
  // leaves p's toDie as it is (dungeon/Children.scala:133), and p's
  // postRestart runs once c1 has gone, with c2 still on its way down.
  run aChildStoppedFromOutsideDuringTheRestartWaitIsNotWaitedForTest =
    initWith(Fixed, false).then(spawn("p")).then(sysStep("p", true)).then(spawn("c1")).then(sysStep("c1", true))
      .then(spawn("c2")).then(sysStep("c2", true)).then(send("c1")).then(receive("c1", true, DRestart))
      .then(runSys("p", true, DStop, DRestart, false)).then(send("p")).then(receive("p", true, DRestart))
      .then(runSys("p", true, DRestart, DRestart, false))
      .expect(act(w, "p").wait == WRecreation and act(w, "p").toDie == Set("c1") and invariant)
      .then(stop("c2"))
      .expect(act(w, "p").wait == WRecreation and act(w, "p").toDie == Set("c1") and invariant)
      .then(sysStep("c1", true)).then(tellRest("c1")).then(sysStep("p", true))
      .expect(act(w, "p").wait == WNone and act(w, "p").restarts == 1 and isOpen(w, "c2") and invariant)
      .then(sysStep("c2", true)).then(sysStep("c2", true)).then(tellRest("c2")).then(sysStep("p", true))
      .expect(phaseOf("c1") == Free and phaseOf("c2") == Free and act(w, "p").restarts == 1 and settled and invariant)

  run markAnyStopWaitsForAChildStoppedFromOutsideTest =
    initWith(MarkAnyStop, false).then(spawn("p")).then(sysStep("p", true)).then(spawn("c1")).then(sysStep("c1", true))
      .then(spawn("g")).then(sysStep("g", true)).then(stop("c1")).then(sysStep("c1", true))
      .then(send("p")).then(receive("p", true, DRestart)).then(runSys("p", true, DRestart, DRestart, false))
      .expect(act(w, "p").wait == WRecreation and act(w, "p").restarts == 0
        and not(restartWaitsForWhatTheParentStopped))

  run markAnyStopWaitsForAChildStoppedDuringTheRestartWaitTest =
    initWith(MarkAnyStop, false).then(spawn("p")).then(sysStep("p", true)).then(spawn("c1")).then(sysStep("c1", true))
      .then(spawn("c2")).then(sysStep("c2", true)).then(send("c1")).then(receive("c1", true, DRestart))
      .then(runSys("p", true, DStop, DRestart, false)).then(send("p")).then(receive("p", true, DRestart))
      .then(runSys("p", true, DRestart, DRestart, false))
      .expect(act(w, "p").wait == WRecreation and act(w, "p").toDie == Set("c1") and invariant)
      .then(stop("c2"))
      .expect(act(w, "p").toDie == Set("c1", "c2") and not(restartWaitsForWhatTheParentStopped))

  run unmarkedStopDecisionRestartsBeforeTheStoppedChildHasGoneTest =
    initWith(UnmarkedStopDecision, false).then(spawn("p")).then(sysStep("p", true)).then(spawn("c1")).then(sysStep("c1", true))
      .then(spawn("g")).then(sysStep("g", true)).then(send("c1")).then(receive("c1", true, DRestart))
      .then(runSys("p", true, DStop, DRestart, false)).then(send("p")).then(receive("p", true, DRestart))
      .then(runSys("p", true, DRestart, DRestart, false))
      .expect(act(w, "p").wait == WNone and act(w, "p").restarts == 1 and isOpen(w, "c1")
        and not(restartWaitsForWhatTheParentStopped))

  // ---- runs: a Recreate to an actor that stops (#348) ---------------------

  // c1's start fails while it holds g, and c1 is stopped from outside, so it
  // waits for g in Termination with two suspends (the failure's and the
  // terminate's, dungeon/FaultHandling.scala:203). p decides c1's failed
  // start Restart. c1 is only suspended (state 1), so the Recreate reaches
  // faultRecreate, whose first branch (:93-96) is faultCreate for an actor
  // without an instance: it asks g to stop again and puts Creation in place of
  // the Termination (dungeon/Children.scala:181-187). Once g has gone,
  // finishCreate undoes one suspend (:172) and creates c1 again: it stays
  // open and suspended, and does not stop.
  run aFailedStartStoppedFromOutsideIsCreatedAgainTest =
    initWith(Fixed, false).then(spawn("p")).then(sysStep("p", true)).then(spawn("c1")).then(spawn("g"))
      .then(runSys("c1", false, DRestart, DRestart, false)).then(stop("c1")).then(sysStep("c1", true))
      .expect(act(w, "c1").wait == WTermination and phaseOf("c1") == StartFailed and act(w, "c1").suspend == 2
        and invariant)
      .then(runSys("p", true, DRestart, DRestart, false)).then(sysStep("c1", true))
      .expect(act(w, "c1").wait == WCreation and act(w, "c1").undone == 1 and act(w, "c1").stash == [] and invariant)
      .then(sysStep("g", true)).then(sysStep("g", true)).then(sysStep("g", true)).then(tellRest("g"))
      .then(sysStep("c1", true))
      .expect(phaseOf("c1") == Alive and act(w, "c1").wait == WNone and act(w, "c1").suspend == 1
        and act(w, "c1").postStops == 0 and settled and invariant)

  // The same order under StashWhileTerminating (main before #348): c1 keeps
  // the Recreate aside in Termination and drops it as it closes.
  run stashWhileTerminatingDropsTheRecreateTest =
    initWith(StashWhileTerminating, false).then(spawn("p")).then(sysStep("p", true)).then(spawn("c1")).then(spawn("g"))
      .then(runSys("c1", false, DRestart, DRestart, false)).then(stop("c1")).then(sysStep("c1", true))
      .then(runSys("p", true, DRestart, DRestart, false)).then(sysStep("c1", true))
      .expect(act(w, "c1").wait == WTermination and act(w, "c1").stash == [Recreate]
        and not(terminationKeepsOnlyFailed))

  // #347 and #348 together (the condition (2) of design 11.13.24): p fails
  // and is restarted with a preRestart that keeps the children, while c1,
  // whose start failed, waits for g in Termination after a stop from outside,
  // and p has not decided c1's failure yet. p's restart sends c1 the Recreate
  // of a survivor (dungeon/FaultHandling.scala:293-297), which undoes c1's
  // stop, and then decides c1's Failed. A Stop (the default decider) puts a
  // Terminate behind that Recreate, which puts Termination back in place of
  // the Creation before g has gone (:200-205), so c1 stops as it would have:
  // once g has gone, c1 closes without a second start (G1 of design 11.13.24).
  run aSurvivorThatFailedToStartIsStoppedByTheDecisionTest =
    initWith(Fixed, false).then(spawn("p")).then(sysStep("p", true)).then(spawn("c1")).then(spawn("g"))
      .then(send("p")).then(receive("p", true, DRestart))
      .then(runSys("c1", false, DRestart, DRestart, false)).then(stop("c1"))
      .then(sysStep("c1", true)).then(sysStep("c1", true))
      .expect(act(w, "c1").wait == WTermination and act(w, "c1").suspend == 3 and act(w, "p").toDie == Set()
        and invariant)
      .then(runSys("p", true, DRestart, DRestart, false)).then(runSys("p", true, DStop, DRestart, false))
      .expect(act(w, "p").restarts == 1 and act(w, "c1").sys == [Recreate, Terminate] and invariant)
      .then(sysStep("c1", true))
      .expect(act(w, "c1").wait == WCreation and act(w, "c1").undone == 1 and invariant)
      .then(sysStep("c1", true))
      .expect(act(w, "c1").wait == WTermination and act(w, "c1").suspend == 4 and invariant)
      .then(sysStep("g", true)).then(sysStep("g", true)).then(sysStep("g", true)).then(sysStep("g", true))
      .then(tellRest("g")).then(sysStep("c1", true))
      .expect(phaseOf("c1") == Closed and act(w, "c1").postStops == 0 and phaseOf("g") == Free and invariant)

  // The same order with a Restart: the decision's Recreate waits in c1's
  // Creation (state 2), c1 is created again once g has gone, and the kept
  // Recreate then restarts it. c1 stays open and suspended.
  run aSurvivorThatFailedToStartIsCreatedAgainAndRestartedTest =
    initWith(Fixed, false).then(spawn("p")).then(sysStep("p", true)).then(spawn("c1")).then(spawn("g"))
      .then(send("p")).then(receive("p", true, DRestart))
      .then(runSys("c1", false, DRestart, DRestart, false)).then(stop("c1"))
      .then(sysStep("c1", true)).then(sysStep("c1", true))
      .then(runSys("p", true, DRestart, DRestart, false)).then(runSys("p", true, DRestart, DRestart, false))
      .expect(act(w, "c1").sys == [Recreate, Recreate] and invariant)
      .then(sysStep("c1", true)).then(sysStep("c1", true))
      .expect(act(w, "c1").wait == WCreation and act(w, "c1").stash == [Recreate] and invariant)
      .expect(act(w, "g").sys == [Create, Suspend, Suspend, Terminate, Terminate])
      .then(sysStep("g", true)).then(sysStep("g", true)).then(sysStep("g", true)).then(sysStep("g", true))
      .then(tellRest("g")).then(sysStep("c1", true))
      .expect(phaseOf("c1") == Alive and act(w, "c1").sys == [Recreate] and act(w, "c1").stash == [] and invariant)
      .then(sysStep("c1", true))
      .expect(phaseOf("c1") == Alive and act(w, "c1").restarts == 1 and act(w, "c1").suspend == 1
        and act(w, "c1").undone == 1 and act(w, "c1").wait == WNone and invariant)

  // RestartWhileTerminating: c1 has an instance and waits for g in
  // Termination; the Recreate of p's restart restarts it.
  run restartWhileTerminatingRestartsAStoppingChildTest =
    initWith(RestartWhileTerminating, false).then(spawn("p")).then(sysStep("p", true)).then(spawn("c1"))
      .then(sysStep("c1", true)).then(spawn("g")).then(sysStep("g", true)).then(stop("c1")).then(sysStep("c1", true))
      .then(send("p")).then(receive("p", true, DRestart)).then(runSys("p", true, DRestart, DRestart, false))
      .then(sysStep("c1", true)).then(sysStep("c1", true))
      .expect(not(noRestartWhileTerminating))

  // The condition (3) of design 11.13.24: a parent that stops resumes its
  // children. c1's start fails while it holds g, and p is asked to stop with
  // c1's Failed still before the Terminate on p's queue. p's decider fails on
  // that Failed (escalation; in Rust, a receive that stops its own actor and
  // then panics puts the Terminate before the Recreate the same way), and the
  // guardian restarts p. p stops first (Termination, which asks c1 to stop),
  // then takes the Recreate in state 1: faultRecreate's faultResume
  // (dungeon/FaultHandling.scala:115-117) resumes c1 without the cause
  // (dungeon/Children.scala:216-222), and c1, which has no instance, turns the
  // Resume into faultCreate (:137-140). c1 is created again and never ends
  // while nobody stops it again, so p's stop does not finish (measured in
  // Pekko v2.0.0; the next run stops p again).
  run aStoppingParentsResumeCreatesAFailedStartAgainTest =
    initWith(Fixed, false).then(spawn("p")).then(sysStep("p", true)).then(spawn("c1")).then(spawn("g"))
      .then(runSys("c1", false, DRestart, DRestart, false)).then(stop("p"))
      .then(runSys("p", true, DEscalate, DRestart, false))
      .expect(act(w, "p").sys == [Terminate, Recreate] and invariant)
      .then(sysStep("p", true)).then(sysStep("p", true))
      .expect(act(w, "p").wait == WTermination and act(w, "p").toDie == Set("c1")
        and act(w, "c1").sys == [Terminate, Resume(false)] and invariant)
      .then(sysStep("c1", true)).then(sysStep("c1", true))
      .expect(act(w, "c1").wait == WCreation and act(w, "c1").undone == 1 and invariant)
      .then(sysStep("g", true)).then(sysStep("g", true)).then(sysStep("g", true)).then(tellRest("g"))
      .then(sysStep("c1", true))
      .expect(phaseOf("c1") == Alive and act(w, "c1").suspend == 1 and act(w, "p").wait == WTermination
        and isOpen(w, "p") and settled and invariant)

  // After the run above, p is stopped again. p already stops, and its
  // terminate asks every child to stop again (dungeon/FaultHandling.scala
  // :188) without adding a suspend (:198-205), so c1, created again and
  // without a child, finishes at once (:200-210), and p finishes on c1's
  // notice. Measured in Pekko v2.0.0 (design 11.13.24, R4): c1:post_stop,
  // then p:post_stop.
  run aStuckParentStoppedAgainEndsTest =
    initWith(Fixed, false).then(spawn("p")).then(sysStep("p", true)).then(spawn("c1")).then(spawn("g"))
      .then(runSys("c1", false, DRestart, DRestart, false)).then(stop("p"))
      .then(runSys("p", true, DEscalate, DRestart, false))
      .then(sysStep("p", true)).then(sysStep("p", true))
      .then(sysStep("c1", true)).then(sysStep("c1", true))
      .then(sysStep("g", true)).then(sysStep("g", true)).then(sysStep("g", true)).then(tellRest("g"))
      .then(sysStep("c1", true))
      .expect(phaseOf("c1") == Alive and act(w, "p").wait == WTermination and settled and invariant)
      .then(stop("p")).then(sysStep("p", true))
      .expect(act(w, "c1").sys == [Terminate] and act(w, "p").suspend == 1
        and act(w, "c1").stoppedSinceUndo and invariant)
      .then(sysStep("c1", true)).then(tellRest("c1")).then(sysStep("p", true)).then(tellRest("p"))
      .expect(phaseOf("c1") == Free and phaseOf("p") == Free and act(w, "c1").postStops == 1
        and act(w, "p").postStops == 1 and settled and invariant)

  // NoRestopWhileTerminating (main before #348): the second Terminate does
  // nothing, so p and c1 stay open after the stop.
  run noRestopWhileTerminatingLeavesTheStuckParentTest =
    initWith(NoRestopWhileTerminating, false).then(spawn("p")).then(sysStep("p", true)).then(spawn("c1")).then(spawn("g"))
      .then(runSys("c1", false, DRestart, DRestart, false)).then(stop("p"))
      .then(runSys("p", true, DEscalate, DRestart, false))
      .then(sysStep("p", true)).then(sysStep("p", true))
      .then(sysStep("c1", true)).then(sysStep("c1", true))
      .then(sysStep("g", true)).then(sysStep("g", true)).then(sysStep("g", true)).then(tellRest("g"))
      .then(sysStep("c1", true))
      .then(stop("p")).then(sysStep("p", true))
      .expect(act(w, "c1").sys == [] and isOpen(w, "c1") and isOpen(w, "p") and settled
        and not(aStopAfterAnUndoEnds))

  // ---- runs: stale Failed envelope & setFailed on terminate (#490) ---------

  // Pekko FaultHandling.scala:306, 220-225, 334-340: handleFailure leaves
  // Envelope(Failed, c1) in p.currentMessage; when c2 later terminates and
  // p's handleChildTerminated hook fails, handleInvokeFailure skips Suspend
  // for c1 (setting failed = c1). c1 can still receive while p is failed, and
  // p's restart sends Recreate to an unsuspended c1. c1's faultRecreate runs
  // preRestart and clearActorFields, and its assert (FH113) fails: the
  // AssertionError is c1's own failure (ActorCell.scala:542-543), so c1
  // suspends itself, keeps its instance (clearActorFields leaves `actor`
  // set, ActorCell.scala:737-740) and tells p. p's Restart then reaches a
  // suspended c1, which runs preRestart again and restarts (#1150).
  run aStaleFailedEnvelopeSkipsSuspendAndRecreatesUnsuspendedTest =
    initWith(Fixed, false).then(spawn("p")).then(sysStep("p", true)).then(spawn("c1")).then(sysStep("c1", true))
      .then(spawn("c2")).then(sysStep("c2", true))
      .then(send("c1")).then(receive("c1", true, DRestart))
      .then(sysStep("p", true)).then(sysStep("c1", true))
      .expect(act(w, "p").staleFailed == "c1" and act(w, "c1").suspend == 0 and invariant)
      .then(stop("c2")).then(sysStep("c2", true)).then(tellRest("c2"))
      .then(runSysWith("p", true, DRestart, DRestart, false, false))
      .expect(act(w, "p").failed == "c1" and act(w, "c1").sys == [] and act(w, "c1").suspend == 0
        and w.g.staleFailedSkipped == Set(refOf(w, "c1")) and act(w, "p").sys == [Recreate] and invariant)
      .then(send("c1")).then(receive("c1", false, DRestart))
      .expect(hasFlag(w, F_RECEIVED_UNDER_A_FAILED_PARENT) and invariant)
      .then(sysStep("p", true))
      .expect(act(w, "c1").sys == [Recreate] and act(w, "c1").suspend == 0 and act(w, "p").staleFailed == ""
        and invariant)
      .then(sysStep("c1", true))
      .expect(w.unwinding == "c1" and act(w, "c1").preRestarts == 2 and act(w, "c1").suspend == 0
        and act(w, "p").sys == [] and invariant)
      .then(unwind("c1", DRestart))
      .expect(hasFlag(w, F_RECREATE_REACHED_UNSUSPENDED) and not(hasFlag(w, F_RECREATED_UNSUSPENDED)) and act(w, "c1").inst
        and act(w, "c1").preRestarts == 2 and act(w, "c1").restarts == 1 and act(w, "c1").suspend == 1
        and act(w, "c1").failed == "c1"
        and act(w, "p").sys == [Failed({ ref: refOf(w, "c1"), kind: NonExceptionFailure })] and invariant)
      .then(sysStep("p", true))
      .expect(act(w, "c1").sys == [Recreate] and invariant)
      .then(sysStep("c1", true))
      .expect(act(w, "c1").preRestarts == 3 and act(w, "c1").restarts == 2 and act(w, "c1").suspend == 0
        and act(w, "c1").failed == "" and settled and invariant)

  // The run above up to c1's failure, decided by the default deciders: the
  // AssertionError is not an Exception, so p's defaultDecider escalates it
  // (actor/FaultHandling.scala:218-223, :308, :371), p's failure keeps the
  // cause (dungeon/FaultHandling.scala:313-314, 226-234), and the /user
  // guardian escalates it too and goes down.
  run aNonExceptionFailureEscalatesByDefaultTest =
    initWith(Fixed, false).then(spawn("p")).then(sysStep("p", true)).then(spawn("c1")).then(sysStep("c1", true))
      .then(spawn("c2")).then(sysStep("c2", true))
      .then(send("c1")).then(receive("c1", true, DRestart))
      .then(sysStep("p", true)).then(sysStep("c1", true))
      .then(stop("c2")).then(sysStep("c2", true)).then(tellRest("c2"))
      .then(runSysWith("p", true, DRestart, DRestart, false, false))
      .then(send("c1")).then(receive("c1", false, DRestart))
      .then(sysStep("p", true)).then(sysStep("c1", true)).then(unwind("c1", DRestart))
      .then(runSys("p", true, DDefault, DDefault, false))
      .expect(w.guardianDown and act(w, "p").failed == "c1" and act(w, "c1").restarts == 1 and invariant)

  // The run above up to c1's throw, in fraktor's release build before #1150
  // (assertBugGoesOnRestarting): the restart that reaches the unsuspended c1
  // goes on to finishRecreate, so c1 restarts once with no failure told to
  // p, and the resume of finishRecreate answers no suspend.
  run assertBugGoesOnRestartingTest =
    initWith(Fixed, false).then(spawn("p")).then(sysStep("p", true)).then(spawn("c1")).then(sysStep("c1", true))
      .then(spawn("c2")).then(sysStep("c2", true))
      .then(send("c1")).then(receive("c1", true, DRestart))
      .then(sysStep("p", true)).then(sysStep("c1", true))
      .then(stop("c2")).then(sysStep("c2", true)).then(tellRest("c2"))
      .then(runSysWith("p", true, DRestart, DRestart, false, false))
      .then(send("c1")).then(receive("c1", false, DRestart))
      .then(sysStep("p", true)).then(sysStep("c1", true)).then(assertBugGoesOnRestarting("c1"))
      .expect(act(w, "c1").preRestarts == 2 and act(w, "c1").restarts == 2 and act(w, "p").sys == []
        and not(recreateWhileSuspended) and not(sysFailureReachesTheSupervisor) and not(invariant))

  // The same run in fraktor's debug build before #1150
  // (unwindBugEndsTheProcess): the debug_assert! panic ends the process, so
  // c1 is left unsuspended and p never learns of its failure.
  run unwindBugEndsTheProcessTest =
    initWith(Fixed, false).then(spawn("p")).then(sysStep("p", true)).then(spawn("c1")).then(sysStep("c1", true))
      .then(spawn("c2")).then(sysStep("c2", true))
      .then(send("c1")).then(receive("c1", true, DRestart))
      .then(sysStep("p", true)).then(sysStep("c1", true))
      .then(stop("c2")).then(sysStep("c2", true)).then(tellRest("c2"))
      .then(runSysWith("p", true, DRestart, DRestart, false, false))
      .then(send("c1")).then(receive("c1", false, DRestart))
      .then(sysStep("p", true)).then(sysStep("c1", true)).then(unwindBugEndsTheProcess("c1"))
      .expect(act(w, "c1").suspend == 0 and act(w, "c1").failed == "" and act(w, "p").sys == []
        and not(sysFailureReachesTheSupervisor) and not(invariant))

  // aNonExceptionFailureEscalatesByDefaultTest below /system (fnRoot), whose
  // default decider escalates the AssertionError as well: /system goes down
  // (ActorRefProvider.scala:539, :525-529) and every actor below it ends. A
  // decider that fails does not do that
  // (aTopLevelActorTellsTheGuardianWhenItsDeciderFailsTest). c1 receives
  // nothing between p's failure and its restart: fraktor's /system decides
  // inside p's run, which goes on to the Recreate.
  run aNonExceptionFailureTakesTheSystemGuardianDownTest =
    initWith(Fixed, false).then(rootIsAFunctionRef).then(spawn("p")).then(sysStep("p", true)).then(spawn("c1")).then(sysStep("c1", true))
      .then(spawn("c2")).then(sysStep("c2", true))
      .then(send("c1")).then(receive("c1", true, DRestart))
      .then(sysStep("p", true)).then(sysStep("c1", true))
      .then(stop("c2")).then(sysStep("c2", true)).then(tellRest("c2"))
      .then(runSysWith("p", true, DRestart, DRestart, false, false))
      .then(sysStep("p", true)).then(sysStep("c1", true)).then(unwind("c1", DRestart))
      .then(runSys("p", true, DDefault, DDefault, false))
      .expect(w.fnRoot and w.guardianDown and w.g.guardianDowns == 1 and act(w, "p").failed == "c1"
        and act(w, "p").sys == [Terminate] and act(w, "p").suspend == 1 and invariant)
      .then(sysStep("p", true)).then(sysStep("c1", true)).then(tellRest("c1")).then(sysStep("p", true)).then(tellRest("p"))
      .expect(not(isOpen(w, "p")) and not(isOpen(w, "c1")) and act(w, "c1").restarts == 1 and invariant)

  // ResumeSiblings: aResumeAnswersOnlyTheFailedChildTest, where p's Resume
  // for c1 also wakes c2, whose own failure still waits for p. The Recreate
  // that answers c2's failure then reaches an unsuspended c2, whose
  // faultRecreate fails on the assert (dungeon/FaultHandling.scala:113) and
  // tells p instead of restarting.
  run resumeSiblingsWakesASiblingThatWaitsForItsDecisionTest =
    initWith(ResumeSiblings, false).then(spawn("p")).then(sysStep("p", true)).then(spawn("c1")).then(sysStep("c1", true))
      .then(spawn("c2")).then(sysStep("c2", true))
      .then(send("c1")).then(receive("c1", true, DRestart))
      .then(send("c2")).then(receive("c2", true, DRestart))
      .then(runSys("p", true, DResume, DRestart, false))
      .expect(act(w, "c2").sys == [Resume(true)])
      .then(runSys("p", true, DRestart, DRestart, false)).then(sysStep("c1", true)).then(sysStep("c2", true))
      .expect(act(w, "c2").suspend == 0 and act(w, "c2").failed == "")
      .then(sysStep("c2", true)).then(unwind("c2", DRestart))
      .expect(act(w, "c2").restarts == 0 and act(w, "c2").failed == "c2"
        and act(w, "p").sys.select(isFailed).length() == 1 and not(recreateReachesASuspendedActor))

  // aStaleFailedEnvelopeSkipsSuspendAndRecreatesUnsuspendedTest up to p's
  // failure, where the guardian stops p instead of restarting it, so no
  // Recreate reaches the unsuspended c1. p's failure names c1, which the
  // stale Failed envelope leaves unsuspended, and c1 can still be sent to.
  run aStaleFailedEnvelopeSkipsTheOldChildsSuspendTest =
    initWith(Fixed, false).then(spawn("p")).then(sysStep("p", true)).then(spawn("c1")).then(sysStep("c1", true))
      .then(spawn("c2")).then(sysStep("c2", true))
      .then(send("c1")).then(receive("c1", true, DRestart))
      .then(sysStep("p", true)).then(sysStep("c1", true))
      .then(stop("c2")).then(sysStep("c2", true)).then(tellRest("c2"))
      .then(runSysWith("p", true, DRestart, DStop, false, false))
      .expect(act(w, "p").failed == "c1" and act(w, "c1").sys == [] and act(w, "c1").suspend == 0
        and w.g.staleFailedSkipped == Set(refOf(w, "c1")) and invariant)
      .then(send("c1"))

  // Contrast with IgnoreStaleFailedEnvelope (fraktor before #482): p ignores
  // the stale Failed envelope, sets failed = p, suspends c1, and c1 is
  // suspended when Recreate arrives (fails under Fixed in controls).
  run ignoreStaleFailedEnvelopeSuspendsTheOldChildTest =
    initWith(IgnoreStaleFailedEnvelope, false).then(spawn("p")).then(sysStep("p", true)).then(spawn("c1")).then(sysStep("c1", true))
      .then(spawn("c2")).then(sysStep("c2", true))
      .then(send("c1")).then(receive("c1", true, DRestart))
      .then(sysStep("p", true)).then(sysStep("c1", true))
      .then(stop("c2")).then(sysStep("c2", true)).then(tellRest("c2"))
      .then(runSysWith("p", true, DRestart, DRestart, false, false))
      .expect(act(w, "p").failed == "p" and act(w, "c1").sys == [Suspend])
      .then(sysStep("p", true)).then(sysStep("c1", true)).then(sysStep("c1", true))
      .expect(not(hasFlag(w, F_RECREATE_REACHED_UNSUSPENDED)) and act(w, "c1").restarts == 2 and settled and invariant)

  // Pekko FaultHandling.scala:79-82, 198-205: entering WTermination sets
  // failed = self and overwrites a prior FailedRef(c1), so a subsequent
  // handleChildTerminated hook failure sees isFailed == true and does not
  // skip Suspend for c1 via the stale Failed envelope.
  run enteringTerminationSetsFailedSelfAndOverwritesPriorFailedRefTest =
    initWith(Fixed, false).then(spawn("p")).then(sysStep("p", true)).then(spawn("c1")).then(sysStep("c1", true))
      .then(spawn("c2")).then(sysStep("c2", true))
      .then(send("c1")).then(receive("c1", true, DRestart))
      .then(runSys("p", true, DEscalate, DStop, false))
      .expect(act(w, "p").failed == "c1" and act(w, "p").staleFailed == "c1" and act(w, "p").sys == [Terminate]
        and invariant)
      .then(sysStep("p", true))
      .expect(act(w, "p").wait == WTermination and act(w, "p").failed == "p" and invariant)
      .then(sysStep("c2", true)).then(sysStep("c2", true)).then(tellRest("c2"))
      .then(runSysWith("p", true, DRestart, DStop, false, false))
      .expect(act(w, "p").failed == "p" and w.g.staleFailedSkipped == Set() and invariant)

  // Pekko FaultHandling.scala:79-82, 205: entering WTermination preserves
  // FailedFatally (never sets FailedRef(self) alongside fatal).
  run enteringTerminationPreservesFailedFatallyTest =
    initWith(Fixed, false).then(spawn("p")).then(sysStep("p", true)).then(spawn("c1")).then(sysStep("c1", true))
      .then(send("p")).then(receive("p", true, DDefault))
      .then(runSys("p", false, DDefault, DDefault, false))
      .expect(act(w, "p").fatal and act(w, "p").failed == "" and act(w, "p").sys == [SupervisorStop(ROOT)]
        and invariant)
      .then(sysStep("p", true))
      .expect(act(w, "p").wait == WTermination and act(w, "p").fatal and act(w, "p").failed == ""
        and fatalExcludesFailed and terminatingMarksSelfFailed and invariant)

  // Contrast with NoSetFailedOnTerminate (fraktor before #486): entering
  // WTermination leaves failed == "" and violates terminatingMarksSelfFailed.
  run noSetFailedOnTerminateLeavesFailedUnsetTest =
    initWith(NoSetFailedOnTerminate, false).then(spawn("p")).then(sysStep("p", true)).then(spawn("c1")).then(sysStep("c1", true))
      .then(stop("p")).then(sysStep("p", true))
      .expect(act(w, "p").wait == WTermination and act(w, "p").failed == "" and not(terminatingMarksSelfFailed))

  // Pekko FaultHandling.scala:220-226, Children.scala:209-214: suspendChildren
  // compares ActorRef (name + uid), so a stale Failed envelope from an older
  // incarnation of c1 does not skip Suspend for a newer incarnation of c1.
  run staleFailedEnvelopeDoesNotSkipNewIncarnationTest =
    initWith(Fixed, false).then(spawn("p")).then(sysStep("p", true)).then(spawn("c1")).then(sysStep("c1", true))
      .then(spawn("c2")).then(sysStep("c2", true))
      .then(send("c1")).then(receive("c1", true, DRestart))
      .then(runSys("p", true, DStop, DRestart, false))
      .then(sysStep("c1", true)).then(tellRest("c1"))
      .then(sysStep("p", true))
      .then(spawn("c1")).then(sysStep("c1", true))
      .expect(act(w, "p").staleFailed == "c1" and act(w, "p").staleFailedInc == 1 and act(w, "c1").inc == 2 and invariant)
      .then(stop("c2")).then(sysStep("c2", true)).then(tellRest("c2"))
      .then(runSysWith("p", true, DRestart, DRestart, false, false))
      .expect(act(w, "p").failed == "p" and act(w, "c1").sys == [Suspend]
        and w.g.staleFailedSkipped == Set() and invariant)
      .then(sysStep("p", true)).then(sysStep("c1", true)).then(sysStep("c1", true))
      .expect(not(hasFlag(w, F_RECREATE_REACHED_UNSUSPENDED)) and act(w, "c1").restarts == 1 and act(w, "c1").suspend == 0 and invariant)

  // #1222: p's children are spawned c2 first, then c1. p's failure suspends
  // them (handleInvokeFailure's suspendChildren, dungeon/Children.scala:
  // 209-214, FaultHandling.scala:225) and p's restart recreates the ones it
  // keeps (finishRecreate's survivors, dungeon/FaultHandling.scala:279-293),
  // both by name, as Pekko's TreeMap of the children walks them. The run
  // ends with each Recreate pending, so the replay steps the actors and sees
  // the order in which the sends reserve the children's mailboxes.
  run childSuspendAndRecreateGoByNameTest =
    initWith(Fixed, false).then(spawn("p")).then(sysStep("p", true)).then(spawn("c2")).then(sysStep("c2", true))
      .then(spawn("c1")).then(sysStep("c1", true)).then(send("p")).then(receive("p", true, DRestart))
      .expect(w.g.childSends == [["c1", "c2"]] and act(w, "c1").sys == [Suspend] and act(w, "c2").sys == [Suspend]
        and act(w, "p").sys == [Recreate] and invariant)
      .then(sysStep("c1", true)).then(sysStep("c2", true)).then(sysStep("p", true))
      .expect(w.g.childSends == [["c1", "c2"], ["c1", "c2"]] and act(w, "c1").sys == [Recreate]
        and act(w, "c2").sys == [Recreate] and act(w, "p").restarts == 1 and invariant)

  // #1222: as above, under the /system guardian whose failing decider
  // resumes p; p's faultResume resumes its children by name
  // (resumeChildren, dungeon/Children.scala:216-222, FaultHandling.scala:151).
  // The replay leaves this run out: the system takes the guardian's
  // decision inside p's failing run, so p's Resume reaches the
  // children while the runs their Suspend reserved still wait, and the order
  // of the second send does not show.
  run childResumeGoesByNameTest =
    initWith(Fixed, false).then(rootIsAFunctionRef).then(spawn("p")).then(sysStep("p", true)).then(spawn("c2"))
      .then(sysStep("c2", true)).then(spawn("c1")).then(sysStep("c1", true)).then(send("p"))
      .then(receive("p", true, DEscalate))
      .expect(w.g.childSends == [["c1", "c2"]] and act(w, "p").sys == [Resume(true)] and invariant)
      .then(sysStep("c1", true)).then(sysStep("c2", true)).then(sysStep("p", true))
      .expect(w.g.childSends == [["c1", "c2"], ["c1", "c2"]] and act(w, "c1").sys == [Resume(false)]
        and act(w, "c2").sys == [Resume(false)] and invariant)

  // CreationOrderChildren: childSuspendAndRecreateGoByNameTest, where p's
  // failure suspends c2 before c1.
  run creationOrderChildrenSuspendsTheOlderChildFirstTest =
    initWith(CreationOrderChildren, false).then(spawn("p")).then(sysStep("p", true)).then(spawn("c2"))
      .then(sysStep("c2", true)).then(spawn("c1")).then(sysStep("c1", true)).then(send("p"))
      .then(receive("p", true, DRestart))
      .expect(w.g.childSends == [["c2", "c1"]] and not(childSendsGoByName))

  // #1230: p's children are spawned c2 first, then c1. p's stop asks them to
  // stop by name (terminate's children.foreach(stop), dungeon/
  // FaultHandling.scala:188), as Pekko's TreeMap of the children walks them.
  // The run ends with each Terminate pending, so the replay steps the actors
  // and sees the order in which the sends reserve the children's mailboxes.
  run childTerminateGoesByNameTest =
    initWith(Fixed, false).then(spawn("p")).then(sysStep("p", true)).then(spawn("c2")).then(sysStep("c2", true))
      .then(spawn("c1")).then(sysStep("c1", true)).then(stop("p")).then(sysStep("p", true))
      .expect(w.g.childSends == [["c1", "c2"]] and act(w, "c1").sys == [Terminate] and act(w, "c2").sys == [Terminate]
        and act(w, "p").wait == WTermination and invariant)

  // #1230: as above, for the retried start of p, whose failed attempt
  // spawned c2 and then c1. faultCreate asks them to stop by name
  // (dungeon/FaultHandling.scala:166).
  run childTerminateOfARetriedStartGoesByNameTest =
    initWith(Fixed, false).then(spawn("p")).then(spawn("c2")).then(spawn("c1"))
      .then(runSys("p", false, DRestart, DRestart, false))
      .expect(phaseOf("p") == StartFailed and act(w, "p").sys == [Recreate] and act(w, "c1").sys == [Create, Suspend]
        and act(w, "c2").sys == [Create, Suspend] and invariant)
      .then(sysStep("c2", true)).then(sysStep("c2", true)).then(sysStep("c1", true)).then(sysStep("c1", true))
      .then(sysStep("p", true))
      .expect(w.g.childSends == [["c1", "c2"]] and act(w, "c1").sys == [Terminate]
        and act(w, "c2").sys == [Terminate] and act(w, "p").wait == WCreation and invariant)

  // CreationOrderTerminate: childTerminateGoesByNameTest, where p's stop
  // asks c2 to stop before c1.
  run creationOrderTerminateStopsTheOlderChildFirstTest =
    initWith(CreationOrderTerminate, false).then(spawn("p")).then(sysStep("p", true)).then(spawn("c2"))
      .then(sysStep("c2", true)).then(spawn("c1")).then(sysStep("c1", true)).then(stop("p")).then(sysStep("p", true))
      .expect(w.g.childSends == [["c2", "c1"]] and not(childSendsGoByName))

  // ---- runs: #1542 supervision gaps (SupervisorTreeSpec, SupervisorMiscSpec L143, ActorLifeCycleSpec L132) ----

  // #1542 (SupervisorTreeSpec.scala:17-50): 3-level tree p -> c1 -> g.
  // Killing middle actor c1 suspends c1 and g; p decides Restart; c1 restarts
  // (keeping g) and finishRecreate sends Recreate to g; g restarts and both
  // settle unsuspended.
  run threeLevelMiddleKillRestartsChildChainTest =
    initWith(Fixed, false).then(spawn("p")).then(sysStep("p", true))
      .then(spawn("c1")).then(sysStep("c1", true))
      .then(spawn("g")).then(sysStep("g", true))
      .then(send("c1")).then(receive("c1", true, DRestart))
      .expect(act(w, "c1").suspend == 1 and act(w, "g").sys == [Suspend] and invariant)
      .then(sysStep("g", true))
      .expect(act(w, "g").suspend == 1 and invariant)
      .then(sysStep("p", true))
      .expect(act(w, "c1").sys == [Recreate] and invariant)
      .then(sysStep("c1", true))
      .expect(act(w, "c1").restarts == 1 and act(w, "c1").suspend == 0 and act(w, "g").sys == [Recreate] and invariant)
      .then(sysStep("g", true))
      .expect(and {
        invariant,
        settled,
        phaseOf("p") == Alive,
        phaseOf("c1") == Alive,
        phaseOf("g") == Alive,
        act(w, "p").restarts == 0,
        act(w, "c1").restarts == 1,
        act(w, "g").restarts == 1,
        act(w, "c1").suspend == 0,
        act(w, "g").suspend == 0,
      })

  // #1542 negative control for SupervisorTreeSpec: NoSurvivorRecreate omits
  // restarting surviving child g when middle c1 restarts, leaving g suspended.
  run threeLevelMiddleKillNoSurvivorRecreateTest =
    initWith(NoSurvivorRecreate, false).then(spawn("p")).then(sysStep("p", true))
      .then(spawn("c1")).then(sysStep("c1", true))
      .then(spawn("g")).then(sysStep("g", true))
      .then(send("c1")).then(receive("c1", true, DRestart))
      .then(sysStep("g", true))
      .then(sysStep("p", true))
      .then(sysStep("c1", true))
      .expect(settled and act(w, "c1").restarts == 1 and act(w, "g").restarts == 0
        and act(w, "g").suspend == 1 and not(settledMeansResumed) and not(invariant))

  // Reuse the name from outside after the termination hook has returned.
  run recreateSameNameChildInHandleChildTerminatedTest =
    initWith(Fixed, false).then(spawn("p")).then(sysStep("p", true))
      .then(spawn("c1")).then(sysStep("c1", true))
      .then(stop("c1")).then(sysStep("c1", true)).then(tellRest("c1"))
      .then(sysStep("p", true))
      .expect(phaseOf("c1") == Free and not(act(w, "p").children.contains("c1")) and invariant)
      .then(spawn("c1")).then(sysStep("c1", true))
      .expect(and {
        invariant,
        settled,
        phaseOf("c1") == Alive,
        act(w, "c1").inc == 2,
        act(w, "p").children.contains("c1"),
      })

  // SupervisorMiscSpec.scala:143-158 creates a fresh child at the old path
  // before the strategy returns.
  run respawnSameNameDuringChildTerminatedTest =
    initWith(Fixed, false).then(spawn("p")).then(sysStep("p", true))
      .then(spawn("c1")).then(sysStep("c1", true))
      .then(stop("c1")).then(sysStep("c1", true)).then(tellRest("c1"))
      .expect(phaseOf("c1") == Closed and act(w, "p").children.contains("c1"))
      .then(runChildTermWithRespawn("p", "c1"))
      .expect(invariant and phaseOf("c1") == Unborn and act(w, "c1").inc == 2
        and act(w, "p").children.contains("c1") and act(w, "c1").sys == [Create])

  // Negative control for respawnSameNameDuringChildTerminatedTest: releasing the
  // name only after the hook leaves it taken, so the hook's actorOf is refused
  // and the parent ends without the child.
  run releasingTheNameAfterTheHookLosesTheChildTest =
    initWith(ReleaseNameAfterChildTermHook, false).then(spawn("p")).then(sysStep("p", true))
      .then(spawn("c1")).then(sysStep("c1", true))
      .then(stop("c1")).then(sysStep("c1", true)).then(tellRest("c1"))
      .then(runChildTermWithRespawn("p", "c1"))
      .expect(phaseOf("c1") == Free and act(w, "c1").inc == 1 and not(act(w, "p").children.contains("c1")))

  // A child whose watchers are still owed its notices keeps its name in the
  // model, so the hook step waits for tellRest instead of consuming the notice.
  run respawnWaitsForTheWatchersNoticesTest =
    initWith(Fixed, false).then(spawn("p")).then(sysStep("p", true))
      .then(spawn("c1")).then(sysStep("c1", true))
      .then(stop("c1")).then(sysStep("c1", true))
      .expect(act(w, "c1").pending != NNone and act(w, "p").sys == [ChildTerm(refOf(w, "c1"))])
      .then(runChildTermWithRespawn("p", "c1"))
      .fail()

  // ChildrenContainer.scala:205-206 refuses a name while the parent terminates,
  // so the actorOf in the hook throws and the hook fails (FaultHandling.scala:335-338).
  run respawnRefusedWhileTheParentTerminatesTest =
    initWith(Fixed, false).then(spawn("p")).then(sysStep("p", true))
      .then(spawn("c1")).then(sysStep("c1", true))
      .then(spawn("c2")).then(sysStep("c2", true))
      .then(stop("p")).then(sysStep("p", true))
      .expect(act(w, "p").wait == WTermination and act(w, "p").suspend == 1)
      .then(sysStep("c1", true)).then(tellRest("c1"))
      .expect(phaseOf("c1") == Closed and act(w, "p").sys == [ChildTerm(refOf(w, "c1"))])
      .then(runChildTermWithRespawn("p", "c1"))
      .expect(and {
        invariant,
        phaseOf("c1") == Free,
        act(w, "c1").inc == 1,
        act(w, "p").children == Set("c2"),
        act(w, "p").suspend == 2,
        act(w, "p").sys == [Recreate],
        act(w, "c2").sys == [Terminate, Suspend],
      })

  // #1542 negative control for SupervisorMiscSpec L143: spawning a child while
  // the parent is terminating (WTermination) violates noSpawnWhileTerminating.
  run spawnWhileTerminatingViolatesInvariantTest =
    initWith(SpawnWhileTerminating, false).then(spawn("p")).then(sysStep("p", true))
      .then(spawn("c1")).then(sysStep("c1", true))
      .then(stop("p")).then(sysStep("p", true))
      .expect(act(w, "p").wait == WTermination and invariant)
      .then(spawn("c2"))
      .expect(not(noSpawnWhileTerminating) and not(invariant))

  // #1542 (ActorLifeCycleSpec.scala:132-140, dungeon/FaultHandling.scala:254-257):
  // when postStop throws, Pekko catches it, logs an Error event, and still
  // completes finishTerminate (closes mailbox, notifies parent and watchers).
  run postStopFailureLogsErrorAndCompletesTerminateTest =
    initWith(Fixed, false).then(spawn("p")).then(sysStep("p", true))
      .then(stop("p")).then(runSysPostStopFail("p")).then(tellRest("p"))
      .expect(and {
        invariant,
        settled,
        phaseOf("p") == Free,
        act(w, "p").postStops == 1,
        w.g.postStopFailures == 1,
        w.g.postStopErrorsLogged == 1,
        not(hasFlag(w, F_POST_STOP_FAILURE_LEFT_OPEN)),
      })

  // #1542 negative control for ActorLifeCycleSpec L132: swallowing postStop
  // exceptions without logging violates postStopFailuresAreLogged.
  run postStopFailureUnloggedViolatesInvariantTest =
    initWith(PostStopFailureUnlogged, false).then(spawn("p")).then(sysStep("p", true))
      .then(stop("p")).then(runSysPostStopFail("p"))
      .expect(w.g.postStopFailures == 1 and w.g.postStopErrorsLogged == 0
        and not(postStopFailuresAreLogged) and not(invariant))

  // #1542 negative control for ActorLifeCycleSpec L132: letting postStop
  // failure abort finishTerminate leaves the actor open and violates
  // postStopFailureStillTerminates.
  run postStopFailureAbortsTerminateViolatesInvariantTest =
    initWith(PostStopFailureAbortsTerminate, false).then(spawn("p")).then(sysStep("p", true))
      .then(stop("p")).then(runSysPostStopFail("p"))
      .expect(phaseOf("p") == Alive and hasFlag(w, F_POST_STOP_FAILURE_LEFT_OPEN)
        and not(postStopFailureStillTerminates) and not(invariant))

  // #28 (SupervisorSpec.scala:462-506): when a parent's decider throws while
  // processing a child's Failed system message, the parent restarts, its
  // preRestart stops the child without unwatching, the child's queued message
  // goes to dead letters, and neither ChildTerm nor Terminated is lost.
  run noSystemMessageLostOnDeciderFailureTest =
    initWith(Fixed, false).then(spawn("p")).then(sysStep("p", true))
      .then(spawn("c1")).then(sysStep("c1", true))
      .then(send("c1")).then(send("c1"))
      .then(receive("c1", true, DRestart))
      .then(runSys("p", true, DEscalate, DRestart, false))
      .then(runSys("p", true, DRestart, DRestart, true))
      .expect(act(w, "p").wait == WRecreation and act(w, "c1").sys == [Terminate] and invariant)
      .then(sysStep("c1", true)).then(tellRest("c1"))
      .then(sysStep("p", true))
      .expect(and {
        w.g.deadLettered == 1,
        act(w, "p").restarts == 1,
        act(w, "p").wait == WNone,
        act(w, "p").suspend == 0,
        phaseOf("c1") == Free,
        act(w, "p").queue == [TermOf({ name: "c1", inc: 1 })],
        noSystemMessageLostOnDeciderFailure,
        invariant,
      })
      .then(spawn("c1")).then(sysStep("c1", true))
      .then(receive("p", false, DRestart))
      .expect(and {
        settled,
        act(w, "c1").inc == 2,
        phaseOf("c1") == Alive,
        act(w, "p").queue == [],
        noSystemMessageLostOnDeciderFailure,
        invariant,
      })
}

module actor_termination_tests_check {
  import actor_termination_leaf.* from "./actor_termination_impl"
  action init = fixed
  action unloggedInit = unlogged
  action abortedInit = aborted
  action step = finish(false)
  val invariant = closedOnce(false)
}
