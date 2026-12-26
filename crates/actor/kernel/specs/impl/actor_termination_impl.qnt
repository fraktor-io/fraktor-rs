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

// The start, the stop and the supervision of actors in a tree, once all of
// them are system messages (stages 4a and 4b of #234:
// docs/design/issue-234-multithread-executor.md, sections 11.12 and 11.13).
// It mirrors Pekko's ActorCell: `actorOf` reserves the child's name in the
// parent and puts Create on the child's own system queue
// (dungeon/Children.makeChild, dungeon/Dispatch.init); Create builds the
// instance and runs preStart (ActorCell.create); Terminate stops the children
// and waits for them (ActorCell.terminate); the last child's notice lets the
// parent go on with what it waited for (FaultHandling.handleChildTerminated:
// finishCreate, finishRecreate, finishTerminate); finishTerminate runs
// postStop, closes the mailbox, tells the parent and then the watchers.
//
// Supervision (stage 4b) is Pekko's dungeon/FaultHandling: an actor that
// fails suspends itself and its children and puts Failed on its parent's
// system queue (handleInvokeFailure); the parent decides in its own run
// (handleFailure, OneForOneStrategy / AllForOneStrategy.processFailure):
// Recreate for a restart, Terminate for a stop, or its own failure when the
// decider fails (escalation). Suspend and Resume carry the recursive suspend
// (faultSuspend, faultResume); Recreate runs the restart (faultRecreate,
// finishRecreate, which recreates the children it keeps) or, without an
// instance, the retried start (faultCreate). A run keeps a system message
// aside while the actor is suspended (Failed) or waits for children in
// Creation or Recreation (Recreate, Suspend, Resume, Failed; an actor that
// waits in Termination is only suspended, #348), and takes them up again, before the
// rest of its queue, once the actor leaves that state (ActorCell.systemInvoke,
// shouldStash, StashWhenFailed, StashWhenWaitingForChildren).
//
// One step of an actor's run handles one system message (runSys) or one
// normal message (receive). Steps of different actors interleave freely, as
// threads of a pool would. How one mailbox is scheduled, and that a run
// handles every waiting system message before the next normal message, is
// mailbox_scheduling.qnt; here a normal message is taken only while the
// system queue is empty and the mailbox is not suspended, which is what the
// mailbox gives.
//
// The tree has fixed slots: the guardian (ROOT, no mailbox: the executor
// handles its children's notices and failures at once) holds p; p holds c1
// and c2; c1 holds g. ROOT is the /user guardian (#335): a failure of its
// own (its decider fails, or /user is sent Kill or PoisonPill) stops it, so
// every actor below stops and no top-level actor starts any more; the
// system ends once they have gone (LocalActorRefProvider's
// rootGuardianStrategy, ActorRefProvider.scala:525-529, and the chain of
// init, :620-627). ROOT may instead stand for the /system guardian (fnRoot:
// init chooses it, and a run takes rootIsAFunctionRef; both names come from
// the time before #2508, when ROOT was a function reference), whose failing
// decider resumes a child with an instance and leaves a child whose start
// failed as it is (stage 4a's rule, which #335 changed for /user only; Pekko
// gives /system the default strategy, whose decider does not fail,
// ActorRefProvider.scala:539). What that default decider escalates, a cause
// that is not an Exception, stops /system as it stops /user (:525-529).
// A slot is one name, and a later incarnation reuses it
// once the name is free again. p watches c1, and an outside watcher watches
// every actor. p's strategy is one-for-one or all-for-one (`afo`, chosen at
// the start); the others are one-for-one.
//
// The modes other than Fixed are the mistakes the design avoids. Stage 4a:
//   CloseWithChildren      : Terminate closes the mailbox without waiting for
//                            the children (T1).
//   NotifyBeforePostStop   : the watchers learn of the stop when Terminate
//                            arrives, before postStop and the close (T2, T3).
//   WatchersFirst          : finishTerminate tells the watchers before the
//                            parent (T4: a parent that also watches must
//                            handle the child's end before its Terminated).
//   EarlyNameRelease       : the name is freed when Terminate arrives, while
//                            the actor still waits for its own children.
//   SyncStop               : the executor stops an actor outside its run, as
//                            stage 3 did, before its Create has been handled.
//   KeepWatching           : a terminating actor keeps watching (T1's unwatch
//                            is missing), so a Terminated reaches an actor
//                            that is stopping.
//   NoCreationWait         : a retried start creates the instance while the
//                            children of the failed attempt are still there.
//   NoRecreationWait       : postRestart runs before the children that
//                            preRestart stopped have gone.
//   NoTerminateToChildren  : Terminate waits for children it never asked to
//                            stop.
//   NotifyTwice            : finishTerminate tells the parent and the watchers
//                            at once and then the watchers again.
//   KeepSuspended          : finishRecreate does not undo the suspend of the
//                            failure, so a restarted actor stays suspended.
// Stage 4b:
//   NoSuspendChildren      : a failure suspends only the actor that failed
//                            (stages 3 and 4a), so its children go on
//                            receiving before the decision.
//   NoStashWhenFailed      : a suspended parent decides a child's Failed at
//                            once, even without an instance.
//   NoStashWhileWaiting    : an actor that waits for children handles
//                            Recreate and the rest at once, so a second
//                            restart begins inside the one under way.
//   DropRecreateWhileWaiting: a Recreate that reaches an actor waiting for
//                            children is dropped (stage 4a skips that
//                            restart), while the Suspend before it is kept.
//   IgnoreUndecidedRecreate: a Recreate that reaches an actor whose failed
//                            start has not been decided yet does nothing
//                            (stage 4a's guard on the second Create).
//   NoSurvivorRecreate     : finishRecreate restarts none of the children it
//                            keeps (stage 4a does so only after a Kill), so a
//                            child whose start failed stays without an
//                            instance after its parent's restart (#69 before
//                            #84).
//   NoChildCheck           : a parent decides a Failed without checking that
//                            the child is the incarnation it holds.
//   NoSuspendInheritance   : a child created under a suspended parent does
//                            not get the parent's suspend count as Suspends
//                            (Pekko's Children.makeChild does).
//   ResumeWithoutCause     : faultResume resumes every child without the
//                            cause, the perpetrator too, so the perpetrator
//                            keeps its failure (resumeChildren passes it on).
//   NoSuspendFirst         : all-for-one sends Recreate to the siblings that
//                            did not fail without a Suspend before it.
//   SuspendThePerpetrator  : handleInvokeFailure suspends every child, the
//                            one whose failure it escalates too (exceptFor).
//   StopAtTheTail          : a failed postRestart queues its own Terminate;
//                            even correct replay cannot authorize that Stop.
//   DirectPostRestartStop  : a failed postRestart handles its own Terminate.
//   InterruptRestartReplay : a new supervisor Stop overtakes the current
//                            systemInvoke's detached prefix.
//   PostRestartStopsOnlyFailedChild : a postRestart Stop misses the siblings
//                            covered by the all-for-one strategy.
//   HandleRecreateUnderCreation : a Recreate that reaches an actor waiting for
//                            children runs at once instead of being kept aside
//                            (an actor waiting in Creation included), so the
//                            retried start begins inside the one under way.
//   MarkAnyStop            : every stop marks the stopped actor in its
//                            parent's toDie, whoever asks for it
//                            (Executor::stop before #347: system.stop, an
//                            actor that stops itself, a stop by another
//                            actor), so a restart that keeps its children
//                            waits for a child its parent never stopped.
//   UnmarkedStopDecision   : the Stop of a decision sends Terminate but leaves
//                            the parent's toDie as it is (this model before
//                            #347, and a stop that reads the parent from the
//                            running frame, which the run of a Failed is not
//                            inside), so a restart that keeps its children
//                            runs postRestart before the child its parent
//                            stopped has gone.
//   StashWhileTerminating  : an actor that waits for its children in
//                            Termination counts as waiting for children
//                            (state 2), so it keeps Recreate, Suspend and
//                            Resume aside and drops them as it closes (main
//                            before #348). Pekko's WaitingForChildren is
//                            Creation and Recreation only
//                            (dungeon/ChildrenContainer.scala:55-60), so an
//                            actor in Termination is only suspended (state 1)
//                            and a Recreate reaches faultRecreate.
//   RestartWhileTerminating: faultRecreate has no branch for an actor that is
//                            not normal, so a Recreate that reaches an actor
//                            with an instance while it stops restarts it
//                            (#348 without the faultResume of
//                            dungeon/FaultHandling.scala:115-117).
//   NoRestopWhileTerminating: an actor that already stops does nothing on
//                            a second Terminate (main before #348), so an
//                            actor whose stop a retried start undid stays
//                            open after its parent is stopped again. Pekko's
//                            terminate asks every child to stop each time
//                            (dungeon/FaultHandling.scala:188).
//   GuardianIgnoresFailure : the guardian's own failure changes nothing
//                            (main before #335): a failing decider resumes
//                            the child or leaves its failed start, and Kill
//                            or PoisonPill to /user is only unhandled.
//   GuardianKeepsSpawning  : a top-level actor still starts after the
//                            guardian has gone down.
//   DecideUnderADownGuardian: the guardian decides a top-level actor's
//                            failure while it is down (Pekko's /user is
//                            suspended and keeps the Failed aside,
//                            ActorCell.scala:501-519), so a failing decider
//                            takes the guardian down a second time.
//   UntoldEscalation       : the `tell_parent = false` of c6a52e7 (#319).
//                            p, a top-level actor (a cell without a parent
//                            cell), decides a child's own failure under
//                            one-for-one; the decider that fails is the one
//                            the child applies to its own children, and p
//                            tells nobody, so it waits for an answer that
//                            never comes. Pekko decides with the parent's
//                            strategy only and tells the parent of every
//                            failure (dungeon/FaultHandling.scala:313-314,
//                            226-234). See handleFailed for what the model
//                            reads as that decider.
//   PreRestartPanicAborts  : a preRestart that panics (under the catcher) ends
//                            the restart: neither the wait for the children
//                            nor finishRecreate follows, so the actor stays
//                            suspended (#336; Pekko publishes
//                            PreRestartException and goes on,
//                            dungeon/FaultHandling.scala:104-114).
//   PreRestartPanicFatal   : a preRestart that panics sets FailedFatally,
//                            which Pekko sets only when finishRecreate fails
//                            (dungeon/FaultHandling.scala:299).
//   IgnoreStaleFailedEnvelope : handleChildTerminated hook failure ignores the
//                            stale Failed envelope left in currentMessage and
//                            records self as perpetrator while suspending all
//                            children (fraktor before #482).
//   NoSetFailedOnTerminate : entering WTermination does not call setFailed(self)
//                            (fraktor before #486; Pekko FaultHandling.scala:205).
//   ResumeSiblings         : the decider's Resume resumes, with the cause,
//                            every child of the deciding actor, not only the
//                            one that failed. Pekko's handleFailure answers
//                            Resume with resumeChild on the failed child alone,
//                            under all-for-one too, and warns never to resume
//                            another child: suspend and resume go in pairs
//                            (actor/FaultHandling.scala:365-389, 429-435).
//                            A sibling whose own failure waits for the
//                            decision is woken before it.
//   CreationOrderChildren  : handleInvokeFailure's and faultSuspend's
//                            Suspend, faultResume's Resume and
//                            finishRecreate's Recreate go to the children in
//                            the order they were created (fraktor before
//                            #1222). Pekko walks the children in a TreeMap
//                            keyed by name (dungeon/ChildrenContainer.scala:
//                            120-138; dungeon/Children.scala:209-222;
//                            dungeon/FaultHandling.scala:279-293).
//   CreationOrderTerminate : terminate's and faultCreate's Terminate go to
//                            the children in the order they were created
//                            (fraktor before #1230). Pekko's
//                            children.foreach(stop) walks them by name
//                            (dungeon/FaultHandling.scala:166, 188).
//
// A run of a system message that throws (#1278, the design of #1265:
// docs/design/issue-1265-qnt-lock-reentry-panic.md) is split at the throw.
// faultRecreate's assert (dungeon/FaultHandling.scala:113) fails after
// preRestart and clearActorFields: runSysWith leaves the actor's run
// unwinding (`w.unwinding`), and `unwind` is systemInvoke's catch
// (ActorCell.scala:542-543), which runs handleInvokeFailure, so the parent
// learns of the actor's own failure. fraktor before #1150 is two bug actions
// that `step` does not take: assertBugGoesOnRestarting (the release build,
// without the check, goes on to finishRecreate) and unwindBugEndsTheProcess
// (the debug build's debug_assert! panic reached FatalOnUnwind, which ended
// the process, so no parent learnt of the failure).
//
// CI runs 20 steps (scripts/quint-check-specs.sh), which do not reach every
// deep state (a Recreate kept aside while an actor waits for its restart's
// children, a child created under a parent that waits); the runs in
// actor_termination_tests.qnt pin those states and the mistakes about them on
// every check. That module imports this one, so `quint` looks up here the names
// of the runs it does not declare, as it does the model of every run. For
// deeper runs:
//   quint run --invariant=invariant --max-steps=40 --max-samples=50000 \
//     crates/actor/bundle/specs/actor_termination.qnt
module actor_termination_core {
  pure val ROOT = "root"
  pure val ACTORS = Set("p", "c1", "c2", "g")
  pure val PARENT_OF = Map("p" -> ROOT, "c1" -> "p", "c2" -> "p", "g" -> "c1")
  // p watches c1.
  pure val WATCHER = "p"
  pure val WATCHED = "c1"
  // The actors above each actor, the guardian left out.
  pure val ANCESTORS = Map("p" -> Set(), "c1" -> Set("p"), "c2" -> Set("p"), "g" -> Set("c1", "p"))
  // The actor whose strategy may be all-for-one.
  pure val AFO_PARENT = "p"
  pure val SPAWNS = 6
  pure val STOPS = 2
  pure val FAILS = 3
  pure val MESSAGES = 2
  pure val RESTARTS = 3

  type Mode = int
  pure val Fixed = 0
  pure val CloseWithChildren = 1
  pure val NotifyBeforePostStop = 2
  pure val WatchersFirst = 3
  pure val EarlyNameRelease = 4
  pure val SyncStop = 5
  pure val KeepWatching = 6
  pure val NoCreationWait = 7
  pure val NoRecreationWait = 8
  pure val NoTerminateToChildren = 9
  pure val NotifyTwice = 10
  pure val KeepSuspended = 11
  pure val NoSuspendChildren = 12
  pure val NoStashWhenFailed = 13
  pure val NoStashWhileWaiting = 14
  pure val DropRecreateWhileWaiting = 15
  pure val IgnoreUndecidedRecreate = 16
  pure val NoSurvivorRecreate = 17
  pure val NoChildCheck = 18
  pure val NoSuspendInheritance = 19
  pure val ResumeWithoutCause = 20
  pure val NoSuspendFirst = 21
  pure val SuspendThePerpetrator = 22
  pure val StopAtTheTail = 23
  pure val DirectPostRestartStop = 24
  pure val InterruptRestartReplay = 25
  pure val PostRestartStopsOnlyFailedChild = 26
  pure val HandleRecreateUnderCreation = 27
  pure val UntoldEscalation = 28
  pure val PreRestartPanicAborts = 29
  pure val PreRestartPanicFatal = 30
  pure val GuardianIgnoresFailure = 31
  pure val GuardianKeepsSpawning = 32
  pure val DecideUnderADownGuardian = 33
  pure val MarkAnyStop = 34
  pure val UnmarkedStopDecision = 35
  pure val StashWhileTerminating = 36
  pure val RestartWhileTerminating = 37
  pure val NoRestopWhileTerminating = 38
  pure val IgnoreStaleFailedEnvelope = 39
  pure val NoSetFailedOnTerminate = 40
  pure val ResumeSiblings = 41
  pure val CreationOrderChildren = 42
  pure val CreationOrderTerminate = 43
  pure val SpawnWhileTerminating = 44
  pure val PostStopFailureUnlogged = 45
  pure val PostStopFailureAbortsTerminate = 46
  pure val ReleaseNameAfterChildTermHook = 47

  // Free: no incarnation holds the name. Unborn: Create waits. StartFailed:
  // Create failed and the actor has no instance. Closed: finishTerminate ran;
  // the name stays taken until the parent has handled the child's notice.
  import supervision_types.* from "../interface/guardian_strategy_contract"

  type Phase = Free | Unborn | Alive | StartFailed | Closed
  // What the actor waits for its children for (Pekko's SuspendReason).
  type Wait = WNone | WCreation | WRecreation | WTermination
  type Ref = { name: str, inc: int }
  // Pekko's Failed(child, cause, uid); each restart keeps the same uid.
  // NonExceptionFailure is a cause that is not an Exception (the
  // AssertionError of faultRecreate, dungeon/FaultHandling.scala:113), which
  // defaultDecider does not match (actor/FaultHandling.scala:218-223).
  type FailureKind = StartFailure | ReceiveFailure | PostRestartFailure | NonExceptionFailure
  type Fail = { ref: Ref, kind: FailureKind }
  // Resume(true) is Pekko's Resume(causedByFailure) with a cause.
  type Sys = Create | Terminate | SelfStopAfterRestart | SupervisorStop(str)
    | Resume(bool) | Suspend | Recreate | Failed(Fail) | ChildTerm(Ref)
  type Msg = Plain | TermOf(Ref)
  // What a decider answers. It has no directive for a cause that it does not match, and
  // effectiveDirective finds one.
  // DResume is the decider's Resume: handleFailure resumes the failed child
  // with the cause (resumeChild, actor/FaultHandling.scala:373-376, 434-435),
  // before processFailure, so it takes no restart permission and is the same
  // under one-for-one and all-for-one.
  type Answer = ByDefault | Decides(Directive)
  // The notice finishTerminate has still to send, after the first one.
  type Notice = NNone | NWatchers | NParent

  type Actor = {
    phase: Phase,
    inc: int,
    // An instance of the behaviour exists (Pekko's `actor != null`).
    inst: bool,
    instance: int,
    finalStopInstance: int,
    preRestarts: int,
    handledCreate: bool,
    // The names this actor holds for its children (Pekko's ChildrenContainer).
    children: Set[str],
    toDie: Set[str],
    wait: Wait,
    sys: List[Sys],
    // The system messages a run kept aside (Pekko's sysMsgStash).
    stash: List[Sys],
    // Prefix detached by the current systemInvoke. Other actors may send
    // messages, but new arrivals stay behind this prefix.
    replay: int,
    queue: List[Msg],
    suspend: int,
    // Pekko's _failed: "" when the actor has no failure its parent has not
    // answered yet; else the perpetrator (itself, or the child whose failure
    // it escalated).
    failed: str,
    // Pekko's currentMessage when it still holds Envelope(Failed(_, _, _), child, system)
    // after handleFailure (ActorCell.scala:450, FaultHandling.scala:306); "" otherwise.
    staleFailed: str,
    staleFailedInc: int,
    // True when faultResume(byFailure = true) cleared _failed while waiting in WTermination.
    resumedWhileTerminating: bool,
    // Stage 4a's mark that the parent decided a failed start; only
    // IgnoreUndecidedRecreate reads it.
    startDecided: bool,
    // How many times postStop ran for this incarnation.
    postStops: int,
    // How many restarts of this incarnation finished (postRestart ran).
    restarts: int,
    pending: Notice,
    // Restarts of this actor under way: from preRestart until postRestart
    // (the frame of the old behaviour lives that long).
    restarting: int,
    // FailedFatally survives a successful retry. It suppresses preRestart,
    // leaving final postStop and the parent's choice independent.
    fatal: bool,
    // How many stops of this incarnation a retried start undid: faultCreate
    // ran while the actor waited in Termination and put Creation in its place
    // (dungeon/Children.scala:181-187 overwrites the reason). Each leaves the
    // suspend of its terminate (dungeon/FaultHandling.scala:203), which
    // finishCreate's one resume (:172) does not undo (#348).
    undone: int,
    // Ghost: this actor or one above it handled a Terminate after the last
    // stop of this actor that a retried start undid (#348). Pekko's terminate
    // asks every child to stop each time (dungeon/FaultHandling.scala:188),
    // so such a stop reaches the actor created again and it ends.
    stoppedSinceUndo: bool,
    // When this incarnation was spawned: the spawns made before it.
    created: int,
  }

  pure val F_RECEIVED_WITHOUT_INSTANCE = 0
  pure val F_RECEIVED_WHILE_WAITING = 1
  pure val F_TERM_BEFORE_CHILD_TERM = 2
  pure val F_TERMINATED_TO_A_STOPPING_WATCHER = 3
  pure val F_CREATED_WITH_STALE_CHILDREN = 4
  pure val F_RESTARTED_WHILE_DYING = 5
  pure val F_RECEIVED_UNDER_A_FAILED_PARENT = 6
  pure val F_RECEIVED_UNDER_A_FAILED_PARENT_UNEXPECTED = 7
  pure val F_DECIDED_WITHOUT_INSTANCE = 8
  pure val F_RECREATE_REACHED_UNSUSPENDED = 9
  pure val F_RECREATE_REACHED_UNSUSPENDED_UNEXPECTED = 10
  pure val F_RECREATED_UNSUSPENDED = 11
  pure val F_INVALID_POST_RESTART_STOP = 12
  pure val F_INTERRUPTED_REPLAY = 13
  pure val F_INCOMPLETE_POST_RESTART_STOP = 14
  pure val F_PRE_RESTART_PANIC_SET_FATAL = 15
  pure val F_RESTART_WAITED_FOR_AN_UNASKED_CHILD = 16
  pure val F_RESTARTED_BEFORE_AN_ASKED_CHILD_ENDED = 17
  pure val F_RESTARTED_WHILE_TERMINATING = 18
  pure val F_DECIDED_UNDER_A_DOWN_GUARDIAN = 19
  pure val F_SPAWNED_WHILE_TERMINATING = 20
  pure val F_POST_STOP_FAILURE_LEFT_OPEN = 21

  pure def flagIf(s: Set[int], cond: bool, f: int): Set[int] = if (cond) s.union(Set(f)) else s
  pure def hasFlag(x: World, f: int): bool = x.g.flags.contains(f)

  type Ghost = {
    // Packed boolean ghost flags (F_* constants above) to keep Ghost compact for Apalache.
    flags: Set[int],
    // The incarnations whose run of a system message threw (#1278), until
    // the parent's answer (a Recreate, a Resume with the cause, a Terminate
    // or the stop of a decision) reaches them.
    thrown: Set[Ref],
    // Child incarnations skipped from Suspend in handleChildTerminated because
    // a stale Failed envelope was still in the parent's currentMessage (#490).
    staleFailedSkipped: Set[Ref],
    postRestartDecisions: int,
    // The deepest restart seen: 1 plus the restarts of the same actor that
    // were under way when it began.
    deepestRestart: int,
    // The incarnations a parent asked to stop itself (Pekko's Children.stop,
    // which puts the child in the parent's toDie: Terminate, faultCreate, a
    // preRestart that stops the children, the Stop of a decision).
    asked: Set[Ref],
    lostChildTerm: int,
    // How many times the /user guardian went down (#335).
    guardianDowns: int,
    sysDead: int,
    deadLettered: int,
    // The idle children each send that reaches two or more idle children of
    // one parent goes to (a Suspend, a Resume, a Recreate or a Terminate),
    // in the order it sends to them.
    childSends: List[List[str]],
    // #1542: ActorLifeCycleSpec L132 (postStop failure Error log & completion).
    postStopFailures: int,
    postStopErrorsLogged: int,
  }

  type Budget = { spawns: int, stops: int, fails: int, messages: int, restarts: int }

  // notices: the Terminated each incarnation's watchers were sent; parentNotices:
  // the ChildTerminated its parent was sent (or, under the guardian, the
  // release of its name). Both count, so a notice sent twice shows.
  // fnRoot: ROOT is the /system guardian instead of the /user
  // guardian. guardianDown: that guardian failed or was stopped (in Pekko
  // it is terminating; the executor's mark that it stops).
  type World = {
    actors: str -> Actor, rootChildren: Set[str], notices: Ref -> int, parentNotices: Ref -> int, afo: bool,
    fnRoot: bool, guardianDown: bool,
    // The actor whose run of a system message threw and unwinds, or "" (#1278).
    unwinding: str,
    g: Ghost, b: Budget,
  }

  var mode: Mode
  var w: World

  // ---- helpers -----------------------------------------------------------

  pure def fresh(inc: int): Actor = {
    phase: Free, inc: inc, inst: false, instance: 0, finalStopInstance: 0, preRestarts: 0, handledCreate: false, children: Set(), toDie: Set(), wait: WNone,
    sys: [], stash: [], replay: 0, queue: [], suspend: 0, failed: "", staleFailed: "", staleFailedInc: 0, resumedWhileTerminating: false,
    startDecided: false, postStops: 0, restarts: 0,
    pending: NNone, restarting: 0, fatal: false, undone: 0, stoppedSinceUndo: false, created: 0,
  }

  pure def act(x: World, n: str): Actor = x.actors.get(n)
  pure def updA(x: World, n: str, f: (Actor) => Actor): World = { ...x, actors: x.actors.set(n, f(x.actors.get(n))) }
  pure def isOpen(x: World, n: str): bool = Set(Unborn, Alive, StartFailed).contains(act(x, n).phase)
  pure def refOf(x: World, n: str): Ref = { name: n, inc: act(x, n).inc }
  pure def childrenOf(x: World, q: str): Set[str] = if (q == ROOT) x.rootChildren else act(x, q).children
  pure def setChildren(x: World, q: str, cs: Set[str]): World =
    if (q == ROOT) { ...x, rootChildren: cs } else updA(x, q, a => { ...a, children: cs })
  pure def less(n: int): int = if (n > 0) n - 1 else 0
  pure def max(a: int, b: int): int = if (a > b) a else b
  pure def bump(m: Ref -> int, r: Ref): Ref -> int = m.put(r, if (m.keys().contains(r)) m.get(r) + 1 else 1)
  pure def isAllForOne(x: World, n: str): bool = n == AFO_PARENT and x.afo
  pure def skippedByStaleFailed(x: World, n: str): bool =
    x.g.staleFailedSkipped.contains(refOf(x, n))
      or ANCESTORS.get(n).exists(anc => x.g.staleFailedSkipped.contains(refOf(x, anc)))

  // Pekko's systemInvoke states: 0 DefaultState, 1 SuspendedState,
  // 2 SuspendedWaitForChildrenState (ActorCell.scala:501-504). Only Creation
  // and Recreation are WaitingForChildren (dungeon/ChildrenContainer.scala:58-59,
  // dungeon/Children.scala:203-206), so an actor that waits in Termination is
  // in state 1 (#348); StashWhileTerminating puts it in state 2.
  pure def stateOf(md: Mode, a: Actor): int =
    if (a.wait == WCreation or a.wait == WRecreation or (md == StashWhileTerminating and a.wait == WTermination)) 2
    else if (a.suspend > 0) 1
    else 0

  pure def isFailed(m: Sys): bool = match m {
    | Failed(_) => true
    | _ => false
  }

  // StashWhenWaitingForChildren: Recreate, Suspend, Resume and Failed.
  pure def waitsForChildren(m: Sys): bool = match m {
    | Recreate => true
    | Suspend => true
    | Resume(_) => true
    | Failed(_) => true
    | _ => false
  }

  pure def shouldStash(md: Mode, m: Sys, state: int): bool =
    if (state == 1) md != NoStashWhenFailed and isFailed(m)
    else if (state == 2)
      md != NoStashWhileWaiting and waitsForChildren(m)
        and not(md == HandleRecreateUnderCreation and m == Recreate)
    else false

  // systemEnqueue: a closed mailbox hands the message to dead letters.
  pure def sendSys(x: World, n: str, m: Sys): World =
    if (isOpen(x, n)) updA(x, n, a => { ...a, sys: a.sys.append(m) })
    else { ...x, g: { ...x.g, sysDead: x.g.sysDead + 1 } }

  pure def sendTo(x: World, targets: Set[str], m: Sys): World = targets.fold(x, (acc, c) => sendSys(acc, c, m))
  pure def sendTerminateTo(x: World, targets: Set[str]): World = sendTo(x, targets, Terminate)

  // The children of one parent ordered as Pekko's TreeMap walks them, by
  // name, or by their spawn when `byCreation` holds.
  pure val NAME_RANK = Map("c1" -> 0, "c2" -> 1, "g" -> 2, "p" -> 3)
  // Sends `m(c)` to each of `targets` in the order of the children, and
  // records the order of the idle ones when there are more than one. CreationOrderChildren
  // orders the Suspend, Resume and Recreate by the spawn.
  pure def sendToChildren(md: Mode, x: World, targets: Set[str], m: (str) => Sys): World =
    sendInChildOrder(md == CreationOrderChildren, x, targets, m)
  // The Terminate of terminate and faultCreate (children.foreach(stop));
  // CreationOrderTerminate orders it by the spawn.
  pure def terminateChildren(md: Mode, x: World, targets: Set[str]): World =
    sendInChildOrder(md == CreationOrderTerminate, x, targets, _ => Terminate)
  pure def sendInChildOrder(byCreation: bool, x: World, targets: Set[str], m: (str) => Sys): World =
    if (targets.size() == 0) x
    else if (targets.contains("c1") and targets.contains("c2")) {
      val order =
        if (byCreation)
          if (act(x, "c2").created < act(x, "c1").created) ["c2", "c1"] else ["c1", "c2"]
        else ["c1", "c2"]
      val bothIdle = isOpen(x, "c1") and act(x, "c1").sys == [] and act(x, "c1").queue == []
        and isOpen(x, "c2") and act(x, "c2").sys == [] and act(x, "c2").queue == []
      val x1 = order.foldl(x, (acc, c) => sendSys(acc, c, m(c)))
      if (bothIdle) { ...x1, g: { ...x1.g, childSends: x1.g.childSends.append(order) } } else x1
    } else
      targets.fold(x, (acc, c) => sendSys(acc, c, m(c)))
  // The ghost's record that a parent stopped `targets` itself.
  pure def recordAsked(x: World, targets: Set[str]): World =
    { ...x, g: { ...x.g, asked: x.g.asked.union(targets.map(c => refOf(x, c))) } }

  // The parent forgets the child (removeChildAndGetStateChange): the name is free.
  pure def releaseName(x: World, c: str): World = {
    val q = PARENT_OF.get(c)
    val x1 = setChildren(x, q, childrenOf(x, q).exclude(Set(c)))
    if (act(x1, c).phase == Closed) updA(x1, c, a => { ...a, phase: Free }) else x1
  }

  pure def tellParent(x: World, n: str): World = {
    val q = PARENT_OF.get(n)
    val x0 = { ...x, parentNotices: bump(x.parentNotices, refOf(x, n)) }
    if (q == ROOT) releaseName(x0, n)
    else if (isOpen(x0, q)) updA(x0, q, a => { ...a, sys: a.sys.append(ChildTerm(refOf(x0, n))) })
    else { ...x0, g: { ...x0.g, lostChildTerm: x0.g.lostChildTerm + 1 } }
  }

  pure def tellWatchers(md: Mode, x: World, n: str): World = {
    val x1 = { ...x, notices: bump(x.notices, refOf(x, n)) }
    val p = act(x1, WATCHER)
    if (n == WATCHED and isOpen(x1, WATCHER) and (p.wait != WTermination or md == KeepWatching))
      updA({ ...x1, g: { ...x1.g, flags: flagIf(x1.g.flags, p.wait == WTermination, F_TERMINATED_TO_A_STOPPING_WATCHER) } },
        WATCHER, a => { ...a, queue: a.queue.append(TermOf(refOf(x1, n))) })
    else x1
  }

  // finishTerminate: postStop (when there is an instance), close (what the
  // mailbox held, and what the run kept aside, goes to dead letters), then
  // the parent and the watchers. The second notice is a step of its own
  // (tellRest), so another thread may run the parent in between.
  // #1542 (ActorLifeCycleSpec.scala:132, dungeon/FaultHandling.scala:254-257):
  // when aroundPostStop throws (postStopOk == false), Pekko catches it, logs
  // an Error event, and still completes finishTerminate.
  pure def finishTerminateWith(md: Mode, x: World, n: str, postStopOk: bool): World = {
    val a = act(x, n)
    val postStopThrew = a.inst and not(postStopOk)
    val failInc = if (postStopThrew) 1 else 0
    val logInc = if (postStopThrew and md != PostStopFailureUnlogged) 1 else 0
    if (postStopThrew and md == PostStopFailureAbortsTerminate) {
      val aborted = { ...a, postStops: a.postStops + 1 }
      {
        ...updA(x, n, _ => aborted),
        g: {
          ...x.g,
          postStopFailures: x.g.postStopFailures + failInc,
          postStopErrorsLogged: x.g.postStopErrorsLogged + logInc,
          flags: x.g.flags.union(Set(F_POST_STOP_FAILURE_LEFT_OPEN)),
        },
      }
    } else {
      val closed = {
        ...a, phase: Closed, inst: false, postStops: a.postStops + (if (a.inst) 1 else 0), finalStopInstance: if (a.inst) a.instance else 0, queue: [],
        sys: [], stash: [], replay: 0,
        toDie: Set(), wait: WNone, failed: "", staleFailed: "", staleFailedInc: 0, resumedWhileTerminating: false,
        pending: if (md == WatchersFirst) NParent else NWatchers,
      }
      val x1 = {
        ...updA(x, n, _ => closed),
        g: {
          ...x.g,
          deadLettered: x.g.deadLettered + a.queue.length(),
          sysDead: x.g.sysDead + a.sys.length() + a.stash.length(),
          postStopFailures: x.g.postStopFailures + failInc,
          postStopErrorsLogged: x.g.postStopErrorsLogged + logInc,
        },
      }
      if (md == WatchersFirst) tellWatchers(md, x1, n)
      else if (md == NotifyTwice) tellWatchers(md, tellParent(x1, n), n)
      else tellParent(x1, n)
    }
  }

  pure def finishTerminate(md: Mode, x: World, n: str): World =
    finishTerminateWith(md, x, n, true)

  // The /user guardian goes down (Pekko: the root guardian's Stop of /user,
  // or a stop of /user): every top-level actor is told to stop, and from now
  // on none starts. The system ends once they have gone, which the model
  // leaves out (it ends with every actor closed).
  pure def stopGuardian(md: Mode, x: World): World = {
    val x1 = { ...x, guardianDown: true, g: { ...x.g, guardianDowns: x.g.guardianDowns + 1 } }
    if (md == GuardianIgnoresFailure) x1 else sendTerminateTo(x1, x1.rootChildren)
  }

  // The executor decides at once for a child of the guardian, which has no
  // mailbox: Restart (while the budget lasts) or Stop, by the guardian's
  // strategy. A failing decider is the guardian's own failure (Pekko's
  // Escalate from /user, ActorSystemSpec.scala:376-392), and the guardian
  // goes down. Under the /system guardian (fnRoot), the failing decider
  // resumes a child that has an instance and leaves a child whose start
  // failed as it is (stage 4a's rule), as GuardianIgnoresFailure does for
  // the guardian. Only a decider that fails does so (`rd` is Decides(DEscalate)). The
  // default decider does not fail: it escalates a cause that is not an
  // Exception, and /system then goes down as /user does.
  //
  // Once the guardian is down, it decides nothing more: Pekko's /user is
  // suspended (its own failure and its terminate, dungeon/FaultHandling.scala
  // :203, :218), keeps the Failed aside (ActorCell.scala:501-519,
  // SystemMessage.scala:274-277) and drops it when it closes. The failed
  // top-level actor stays suspended until its Terminate closes it.
  // defaultDecider (actor/FaultHandling.scala:218-223) and escalateDefault
  // (:308, :371) for a cause it does not match.
  pure def effectiveDirective(kind: FailureKind, answer: Answer): Directive =
    match answer {
      | Decides(directive) => directive
      | ByDefault =>
        if (kind == ReceiveFailure) DRestart
        else if (kind == NonExceptionFailure) DEscalate
        else DStop
    }

  pure def supervisionStop(md: Mode, x: World, n: str, parent: str, kind: FailureKind): World =
    if (kind != PostRestartFailure) sendSys(x, n, Terminate)
    else if (md == InterruptRestartReplay and act(x, n).replay > 0)
      updA(x, n, a => { ...a, sys: [SupervisorStop(parent)].concat(a.sys) })
    else sendSys(x, n, SupervisorStop(parent))

  pure def rootDecide(md: Mode, x: World, n: str, kind: FailureKind, rd: Answer): World =
    if (x.guardianDown and md != GuardianIgnoresFailure and md != DecideUnderADownGuardian) x
    else rootDecideNow(md, if (x.guardianDown) { ...x, g: { ...x.g, flags: x.g.flags.union(Set(F_DECIDED_UNDER_A_DOWN_GUARDIAN)) } } else x,
      n, kind, rd)

  pure def rootDecideNow(md: Mode, x0: World, n: str, kind: FailureKind, rd: Answer): World = {
    val x = if (kind == PostRestartFailure) { ...x0, g: { ...x0.g, postRestartDecisions: x0.g.postRestartDecisions + 1 } } else x0
    match effectiveDirective(kind, rd) {
    | DRestart =>
      if (x.b.restarts > 0) sendSys({ ...x, b: { ...x.b, restarts: x.b.restarts - 1 } }, n, Recreate)
      else supervisionStop(md, x, n, ROOT, kind)
    | DStop => supervisionStop(md, x, n, ROOT, kind)
    | DResume => sendSys(x, n, Resume(true))
    | DEscalate => {
      val systemGoesOn = x.fnRoot and rd == Decides(DEscalate)
      if (systemGoesOn or md == GuardianIgnoresFailure) {
        val x1 = if (systemGoesOn) x else { ...x, guardianDown: true, g: { ...x.g, guardianDowns: x.g.guardianDowns + 1 } }
        if (not(act(x1, n).inst)) x1 else sendSys(x1, n, Resume(true))
      } else stopGuardian(md, x)
    }
    }
  }

  // handleInvokeFailure (Pekko dungeon/FaultHandling.scala:215-245): suspend
  // the actor and its children (all but the child named by currentMessage when
  // it holds a Failed envelope and !isFailed), remember the perpetrator unless
  // a failure is already outstanding, and tell the parent. `told` is false only
  // for UntoldEscalation's mistake, and only an actor without a parent cell
  // (a child of the guardian) leaves its failure untold.
  pure def failActor(md: Mode, x: World, n: str, start: bool, rd: Answer, told: bool, fromHandleFailure: bool): World =
    failActorWith(md, x, n, if (start) StartFailure else ReceiveFailure, rd, told, fromHandleFailure)

  pure def failActorWith(md: Mode, x: World, n: str, kind: FailureKind, rd: Answer, told: bool,
      fromHandleFailure: bool): World = {
    val a = act(x, n)
    val isFailedNow = a.failed != ""
    val staleMatches = if (a.children.contains(a.staleFailed)) act(x, a.staleFailed).inc == a.staleFailedInc else false
    val useStale = not(isFailedNow) and staleMatches and (fromHandleFailure or md != IgnoreStaleFailedEnvelope)
    val perp = if (useStale) a.staleFailed else n
    val skip = if (useStale and md != SuspendThePerpetrator) Set(a.staleFailed) else Set()
    val skippedByStale = not(fromHandleFailure) and useStale and md != SuspendThePerpetrator
    val x0 = if (skippedByStale)
      { ...x, g: { ...x.g, staleFailedSkipped: x.g.staleFailedSkipped.union(Set(refOf(x, a.staleFailed))) } }
      else x
    val x1 = updA(x0, n, y => { ...y, suspend: y.suspend + 1, failed: if (not(isFailedNow) and not(a.fatal)) perp else y.failed })
    val x2 = if (md == NoSuspendChildren) x1 else sendToChildren(md, x1, a.children.exclude(skip), _ => Suspend)
    tellFailure(md, x2, n, kind, rd, told)
  }

  pure def tellFailure(md: Mode, x: World, n: str, kind: FailureKind, rd: Answer, told: bool): World = {
    val q = PARENT_OF.get(n)
    if (q == ROOT) (if (told) rootDecide(md, x, n, kind, rd) else x)
    else sendSys(x, q, Failed({ ref: refOf(x, n), kind: kind }))
  }

  // ActorCell.create: build the instance and run preStart; a failure is
  // handleInvokeFailure on the actor itself.
  pure def create(md: Mode, x: World, n: str, ok: bool, rd: Answer): World =
    if (not(ok) and x.b.fails > 0)
      failActor(md, updA({ ...x, b: { ...x.b, fails: x.b.fails - 1 } }, n, y => {
        ...y, phase: StartFailed, inst: false, handledCreate: true,
      }), n, true, rd, true, false)
    else updA(x, n, y => { ...y, phase: Alive, inst: true, instance: y.instance + 1, handledCreate: true })

  // finishCreate: undo the suspend of the failed start, clear the failure,
  // and create again.
  pure def finishCreate(md: Mode, x: World, n: str, ok: bool, rd: Answer): World = {
    val a = act(x, n)
    val x1 = { ...x, g: { ...x.g, flags: flagIf(x.g.flags, a.children.size() > 0, F_CREATED_WITH_STALE_CHILDREN) } }
    create(md, updA(x1, n, y => { ...y, suspend: less(y.suspend), failed: "", wait: WNone, startDecided: false }), n, ok, rd)
  }

  // faultCreate: stop the children of the failed attempt and wait for them
  // (Creation), or create again at once.
  pure def faultCreate(md: Mode, x: World, n: str, ok: bool, rd: Answer): World = {
    val a = act(x, n)
    val x1 = updA({ ...x, g: { ...x.g, flags: flagIf(x.g.flags, a.suspend == 0, F_RECREATED_UNSUSPENDED) } },
      n, y => { ...y, resumedWhileTerminating: false })
    // An actor that waits in Termination always holds a child (it closes once
    // the last has gone), so the Creation takes the place of the Termination.
    val undo = if (a.wait == WTermination) 1 else 0
    // A new undo leaves this actor and the ones above it waiting on, until
    // a stop comes after it (the ghost stoppedSinceUndo starts again).
    val x2 = if (undo == 1) ACTORS.filter(c => c == n or ANCESTORS.get(n).contains(c)).fold(x1, (acc, c) =>
      updA(acc, c, y => { ...y, stoppedSinceUndo: false })) else x1
    if (a.children.size() > 0 and md != NoCreationWait)
      updA(recordAsked(terminateChildren(md, x2, a.children), a.children), n, y => {
        ...y, toDie: y.children, wait: WCreation, undone: y.undone + undo,
      })
    else finishCreate(md, x1, n, ok, rd)
  }

  // finishRecreate consumes one suspend and installs the new instance.
  // A failed postRestart resuspends the cell, leaves its already suspended
  // survivors alone and tells the parent (Pekko dungeon/FaultHandling.scala:278–314).
  pure def finishRecreate(md: Mode, x: World, n: str, ok: bool, rd: Answer): World = {
    val a = act(x, n)
    val early = a.children.exists(c => x.g.asked.contains(refOf(x, c)))
    val x1 = {
      ...x,
      g: {
        ...x.g,
        flags: flagIf(flagIf(x.g.flags, a.toDie.size() > 0, F_RESTARTED_WHILE_DYING), early, F_RESTARTED_BEFORE_AN_ASKED_CHILD_ENDED),
      },
    }
    val keep = md == KeepSuspended
    val x2 = updA(x1, n, y => {
      ...y, inst: true, instance: y.instance + 1, wait: WNone, toDie: Set(), suspend: if (keep) y.suspend else less(y.suspend), failed: "",
      restarting: less(y.restarting),
    })
    if (not(ok) and x2.b.fails > 0) {
      val x3 = updA({ ...x2, b: { ...x2.b, fails: x2.b.fails - 1 } }, n,
        y => { ...y, fatal: true, suspend: y.suspend + 1, staleFailed: "", staleFailedInc: 0 })
      if (md == DirectPostRestartStop) {
        val wrong = { ...x3, g: { ...x3.g, flags: x3.g.flags.union(Set(F_INVALID_POST_RESTART_STOP)) } }
        handleTerminate(md, wrong, n)
      } else if (md == StopAtTheTail) sendSys(x3, n, SelfStopAfterRestart)
      else tellFailure(md, x3, n, PostRestartFailure, rd, true)
    } else {
      val x3 = updA(x2, n, y => { ...y, restarts: y.restarts + 1 })
      if (md == NoSurvivorRecreate) x3 else sendToChildren(md, x3, a.children, _ => Recreate)
    }
  }

  // The first half of faultRecreate: preRestart stops all or none of the
  // children; postRestart waits for the dying ones (Recreation). `preOk` is
  // false for a preRestart that panics under the catcher (#336). Pekko logs
  // the panic as PreRestartException and goes on as after a preRestart that
  // returned (dungeon/FaultHandling.scala:104-114): the children it stopped
  // before the panic are waited for, and FailedFatally stays unset (only
  // :299 sets it). The log line is not state, so in Fixed a panicking
  // preRestart leaves the same world as one that returned.
  pure def restartActor(md: Mode, x: World, n: str, stopKids: bool, ok: bool, rd: Answer, preOk: bool): World = {
    val a = act(x, n)
    val stopping = if (stopKids and not(a.fatal)) a.children else Set()
    val x0 = {
      ...x,
      g: {
        ...x.g,
        deepestRestart: max(x.g.deepestRestart, a.restarting + 1),
        flags: flagIf(x.g.flags, a.wait == WTermination, F_RESTARTED_WHILE_TERMINATING),
      },
    }
    val fatal = not(a.fatal) and not(preOk) and md == PreRestartPanicFatal
    val checked = { ...x0, g: { ...x0.g, flags: flagIf(x0.g.flags, fatal, F_PRE_RESTART_PANIC_SET_FATAL) } }
    val x1 = updA(checked, n, y => { ...y, toDie: y.toDie.union(stopping), restarting: y.restarting + 1,
      fatal: y.fatal or fatal, preRestarts: y.preRestarts + (if (a.fatal) 0 else 1), staleFailed: "", staleFailedInc: 0 })
    val x2 = recordAsked(sendTerminateTo(x1, stopping), stopping)
    val dying = act(x2, n).toDie
    val unsuspended = a.suspend == 0
    if (not(a.fatal) and not(preOk) and md == PreRestartPanicAborts) x2
    // Pekko's assert after preRestart and clearActorFields
    // (dungeon/FaultHandling.scala:113) throws, and the run unwinds (see
    // unwind). The instance stays (clearActorFields leaves `actor` set,
    // ActorCell.scala:737-740), so the next Recreate runs preRestart again.
    else if (unsuspended)
      updA({ ...x2, unwinding: n, g: { ...x2.g, thrown: x2.g.thrown.union(Set(refOf(x2, n))) } }, n,
        y => { ...y, restarting: less(y.restarting) })
    else if (dying.size() > 0 and md != NoRecreationWait) {
      val unasked = dying.exists(c => not(x2.g.asked.contains(refOf(x2, c))))
      val x3 = { ...x2, g: { ...x2.g, flags: flagIf(x2.g.flags, unasked, F_RESTART_WAITED_FOR_AN_UNASKED_CHILD) } }
      updA(x3, n, y => { ...y, wait: WRecreation })
    }
    else finishRecreate(md, x2, n, ok, rd)
  }

  // faultResume: without an instance, the retried start (Pekko turns the
  // Resume into a Create); else undo one suspend, clear the failure when the
  // Resume answers it, and resume the children, the perpetrator with the
  // cause (resumeChildren).
  pure def faultResume(md: Mode, x: World, n: str, byFailure: bool, ok: bool, rd: Answer): World = {
    val a = act(x, n)
    if (not(a.inst)) faultCreate(md, x, n, ok, rd)
    else if (a.fatal and byFailure and a.wait == WNone) restartActor(md, x, n, false, ok, rd, true)
    else {
      val x1 = updA(x, n, y => {
        ...y,
        suspend: less(y.suspend),
        failed: if (byFailure) "" else y.failed,
        resumedWhileTerminating: y.resumedWhileTerminating or (byFailure and y.wait == WTermination),
      })
      if (md == NoSuspendChildren) x1
      else sendToChildren(md, x1, a.children, c => Resume(byFailure and c == a.failed and md != ResumeWithoutCause))
    }
  }

  // faultSuspend: suspend the actor and its children.
  pure def faultSuspend(md: Mode, x: World, n: str): World = {
    val a = act(x, n)
    val x1 = updA(x, n, y => { ...y, suspend: y.suspend + 1 })
    if (md == NoSuspendChildren) x1 else sendToChildren(md, x1, a.children, _ => Suspend)
  }

  // faultRecreate (dungeon/FaultHandling.scala:92-118): the retried start when
  // there is no instance (:93-96, before the check of isNormal, so an actor
  // whose start failed and that waits in Termination is created again; #348),
  // the faultResume that keeps the suspend count balanced for an actor that
  // waits in Termination (:115-117), or a restart. An actor that waits in
  // Creation or Recreation keeps the Recreate aside (state 2) and only gets
  // here under NoStashWhileWaiting or HandleRecreateUnderCreation, whose
  // nested restart this model keeps to show; Pekko's isNormal is false there
  // too, but no Recreate reaches it.
  pure def faultRecreate(md: Mode, x: World, n: str, stopKids: bool, ok: bool, rd: Answer, preOk: bool): World = {
    val a = act(x, n)
    val unsuspended = a.suspend == 0
    val x1 = {
      ...x,
      g: {
        ...x.g,
        flags: flagIf(
          flagIf(x.g.flags, unsuspended, F_RECREATE_REACHED_UNSUSPENDED),
          unsuspended and not(skippedByStaleFailed(x, n)),
          F_RECREATE_REACHED_UNSUSPENDED_UNEXPECTED),
      },
    }
    if (md == IgnoreUndecidedRecreate and a.phase == StartFailed and not(a.startDecided)) x
    else if (not(a.inst)) faultCreate(md, x, n, ok, rd)
    else if (a.wait == WTermination and md != RestartWhileTerminating) faultResume(md, x, n, false, ok, rd)
    else restartActor(md, x1, n, stopKids, ok, rd, preOk)
  }

  // handleFailure in the parent's run: only a child the parent holds, by the
  // incarnation the Failed names, is decided for. Restart (while the budget
  // lasts) sends Recreate, to every child under all-for-one with a Suspend
  // first for those that did not fail; Stop sends Terminate; a failing
  // decider fails the parent (escalation), with the child as perpetrator.
  //
  // UntoldEscalation: c6a52e7's choose_decision ran the decider of the
  // strategy the failed child applies to its own children when no
  // all-for-one strategy decided, the deciding actor's strategy had no
  // decider of its own and the child's failure was not an escalation (the
  // child's perpetrator is the child itself; 890918a, executor_value.rs
  // 3655-3699); a panic of that decider in an actor without a parent was
  // left untold (:3558-3560). The model has no deciders, so the mode reads
  // p's strategy as one without a decider of its own and the child's as one
  // with a decider: a failing decision of p under one-for-one on a failure
  // that is not an escalation is the child's decider. An escalated failure
  // and all-for-one are told, as in c6a52e7. Left out: a decider of p's own
  // that fails in the same place, which c6a52e7 tells.
  pure def handleFailed(md: Mode, x: World, n: str, f: Fail, d: Answer, rd: Answer): World = {
    val a = act(x, n)
    val c = f.ref.name
    val escalated = act(x, c).failed != "" and act(x, c).failed != c
    val untold = md == UntoldEscalation and not(isAllForOne(x, n)) and not(escalated)
    val known = a.children.contains(c) and (md == NoChildCheck or act(x, c).inc == f.ref.inc)
    val postRestart = f.kind == PostRestartFailure
    // Pekko FaultHandling.scala:306 sets currentMessage = Envelope(f, f.child, system)
    // on entry and does not clear it when handleFailure returns.
    val x0 = updA({ ...x, g: { ...x.g, flags: flagIf(x.g.flags, known and not(a.inst), F_DECIDED_WITHOUT_INSTANCE),
      postRestartDecisions: x.g.postRestartDecisions + (if (known and postRestart) 1 else 0) } },
      n, y => { ...y, staleFailed: c, staleFailedInc: f.ref.inc })
    // Pekko's Stop is context.stop on each child it stops (actor/FaultHandling.scala:565
    // and :677), which marks the child in the parent's toDie (dungeon/Children.scala:132-145).
    val allSiblings = isAllForOne(x0, n)
    val missesSibling = allSiblings and postRestart and md == PostRestartStopsOnlyFailedChild
    val stopped = if (allSiblings and not(missesSibling)) a.children else Set(c)
    val stopAll = {
      val checked = { ...x0, g: { ...x0.g, flags: flagIf(x0.g.flags, missesSibling and a.children.size() > 1, F_INCOMPLETE_POST_RESTART_STOP) } }
      val sent = stopped.fold(checked, (acc, child) => supervisionStop(md, acc, child, n, f.kind))
      val x1 = recordAsked(sent, stopped)
      if (md == UnmarkedStopDecision) x1 else updA(x1, n, y => { ...y, toDie: y.toDie.union(stopped) })
    }
    if (not(known)) x0
    else match effectiveDirective(f.kind, d) {
      | DRestart =>
        if (x0.b.restarts > 0) {
          val x1 = updA({ ...x0, b: { ...x0.b, restarts: x0.b.restarts - 1 } }, c, y => { ...y, startDecided: f.kind == StartFailure })
          if (isAllForOne(x1, n))
            a.children.fold(x1, (acc, s) =>
              sendSys(if (s == c or md == NoSuspendFirst) acc else sendSys(acc, s, Suspend), s, Recreate))
          else sendSys(x1, c, Recreate)
        } else stopAll
      | DStop => stopAll
      | DResume => sendTo(x0, if (md == ResumeSiblings) a.children else Set(c), Resume(true))
      | DEscalate =>
        failActorWith(md, { ...x0, b: { ...x0.b, fails: less(x0.b.fails) } }, n, f.kind, rd, not(untold), true)
    }
  }

  // The first Create (the only one in stage 4b: a retried start is a
  // Recreate). An actor that already stops does nothing.
  pure def handleCreate(md: Mode, x: World, n: str, ok: bool, rd: Answer): World = {
    val a = act(x, n)
    if (a.wait == WTermination or a.handledCreate) x else create(md, x, n, ok, rd)
  }

  // Terminate: unwatch, stop every child, and wait for them (suspended), or
  // finish at once when there is none. An actor that already stops asks
  // every child to stop again and adds no suspend (Pekko's terminate runs
  // children.foreach(stop) each time, dungeon/FaultHandling.scala:188, and
  // skips the suspend for an actor that was terminating, :198-205; #348).
  // NoRestopWhileTerminating is the fraktor main before #348: a second
  // Terminate does nothing.
  pure def handleTerminate(md: Mode, xin: World, n: str): World = {
    val a = act(xin, n)
    // The ghost: every actor whose stop a retried start undid, at or below
    // n, is reached by this stop.
    val x = ACTORS.filter(c => isOpen(xin, c) and act(xin, c).undone > 0 and (c == n or ANCESTORS.get(c).contains(n)))
      .fold(xin, (acc, c) => updA(acc, c, y => { ...y, stoppedSinceUndo: true }))
    if (a.wait == WTermination)
      if (md == NoRestopWhileTerminating) x
      else {
        val x2 = if (md == NoTerminateToChildren) x else terminateChildren(md, x, a.children)
        updA(recordAsked(x2, a.children), n, y => { ...y, toDie: y.children })
      }
    else {
      val x0 = if (md == NotifyBeforePostStop) { ...x, notices: bump(x.notices, refOf(x, n)) } else x
      val x1 = if (md == EarlyNameRelease) releaseName(x0, n) else x0
      val x2 = if (md == NoTerminateToChildren) x1 else terminateChildren(md, x1, a.children)
      if (a.children.size() > 0 and md != CloseWithChildren)
        updA(recordAsked(x2, a.children), n, y => {
          ...y,
          toDie: y.children,
          wait: WTermination,
          suspend: y.suspend + 1,
          failed: if (md == NoSetFailedOnTerminate or y.fatal) y.failed else n,
          resumedWhileTerminating: false,
        })
      else finishTerminate(md, x2, n)
    }
  }

  // FaultHandling.scala:327-349 removes the child, calls the strategy,
  // then continues any lifecycle transition waiting for the child.
  pure def handleChildTerm(md: Mode, x: World, n: str, r: Ref, ok: bool, rd: Answer, childTermOk: bool, respawn: bool): World = {
    val current = act(x, r.name).inc == r.inc
    val late = md == ReleaseNameAfterChildTermHook
    val x1 = if (current and not(late)) releaseName(x, r.name) else x
    val a = act(x1, n)
    val toDie = a.toDie.exclude(Set(r.name))
    val x2 = updA(x1, n, y => { ...y, toDie: toDie })
    val respawning = respawn and current and a.inst
    val hooked =
      if (respawning and canSpawn(md, x2, r.name)) spawnChild(md, x2, r.name)
      // A terminating parent refuses the name, so actorOf throws in the hook
      // (ChildrenContainer.scala:205-206) and the hook fails (FaultHandling.scala:335-338).
      else if (respawning and a.wait == WTermination) failActor(md, x2, n, false, rd, true, false)
      else if (not(childTermOk) and x2.b.fails > 0 and a.inst)
        failActor(md, { ...x2, b: { ...x2.b, fails: x2.b.fails - 1 } }, n, false, rd, true, false)
      else x2
    val x3 = if (current and late) releaseName(hooked, r.name) else hooked
    if (a.wait != WNone and toDie.size() == 0)
      match a.wait {
        | WTermination => finishTerminate(md, x3, n)
        | WCreation => finishCreate(md, x3, n, ok, rd)
        | WRecreation => finishRecreate(md, x3, n, ok, rd)
        | WNone => x3
      }
    else x3
  }

  pure def answersAFailure(m: Sys): bool = match m {
    | Recreate => true
    | Resume(byFailure) => byFailure
    | Terminate => true
    | SupervisorStop(_) => true
    | _ => false
  }

  pure def handleSys(md: Mode, xin: World, n: str, m: Sys, ok: bool, d: Answer, rd: Answer, stopKids: bool, preOk: bool, respawn: bool): World = {
    val x = if (answersAFailure(m)) { ...xin, g: { ...xin.g, thrown: xin.g.thrown.exclude(Set(refOf(xin, n))) } } else xin
    match m {
      | Create => handleCreate(md, x, n, ok, rd)
      | Terminate => handleTerminate(md, x, n)
      | SelfStopAfterRestart => handleTerminate(md, { ...x, g: { ...x.g, flags: x.g.flags.union(Set(F_INVALID_POST_RESTART_STOP)) } }, n)
      | SupervisorStop(parent) => handleTerminate(md, { ...x, g: { ...x.g,
          flags: flagIf(flagIf(x.g.flags, act(x, n).replay > 0, F_INTERRUPTED_REPLAY), parent != PARENT_OF.get(n), F_INVALID_POST_RESTART_STOP) } }, n)
      | Resume(byFailure) => faultResume(md, x, n, byFailure, ok, rd)
      | Suspend => faultSuspend(md, x, n)
      | Recreate => faultRecreate(md, x, n, stopKids, ok, rd, preOk)
      | Failed(f) => handleFailed(md, x, n, f, d, rd)
      | ChildTerm(r) => handleChildTerm(md, x, n, r, ok, rd, preOk, respawn)
    }
  }

  // Once the actor's state goes down (Pekko: newState < currentState), what
  // the run kept aside comes back before the rest of the queue.
  pure def unstashIfDown(md: Mode, x: World, n: str, before: int): World = {
    val a = act(x, n)
    if (isOpen(x, n) and stateOf(md, a) < before and a.stash.length() > 0)
      updA(x, n, y => { ...y, sys: y.stash.concat(y.sys), replay: y.replay + y.stash.length(), stash: [] })
    else x
  }

  // ---- actions -----------------------------------------------------------

  action setWorld(x: World): bool = all { w' = x, mode' = mode }

  // actorOf: refused when the name is taken or the parent is stopping. The
  // child gets Create and then one Suspend for each suspend of its parent's
  // mailbox (Pekko's Children.makeChild), so a child created under a
  // suspended parent (from a hook such as handleChildTerminated or
  // preRestart, or from outside) is suspended like the children the
  // parent's failure or Suspend reached. The model leaves out a spawn while
  // the parent waits in Creation (it has no instance, so only an outside
  // spawn could), and reuses a slot only once the run of its old incarnation
  // has sent both notices (a real name gets a new cell, so nothing of the old
  // one is lost).
  pure def canSpawn(md: Mode, x: World, n: str): bool = {
    val q = PARENT_OF.get(n)
    and {
      x.b.spawns > 0,
      not(childrenOf(x, q).contains(n)),
      act(x, n).pending == NNone,
      if (q == ROOT) not(x.guardianDown) or md == GuardianKeepsSpawning
      else isOpen(x, q) and (
        Set(WNone, WRecreation).contains(act(x, q).wait)
          or (md == SpawnWhileTerminating and act(x, q).wait == WTermination)
      ),
    }
  }

  pure def spawnChild(md: Mode, x: World, n: str): World = {
    val q = PARENT_OF.get(n)
    val carried = if (q == ROOT or md == NoSuspendInheritance) 0 else act(x, q).suspend
    val born = {
      ...fresh(act(x, n).inc + 1), phase: Unborn,
      sys: [0, 1, 2, 3, 4, 5, 6, 7, 8, 9].foldl([Create], (acc, i) => if (i < carried) acc.append(Suspend) else acc),
      created: SPAWNS - x.b.spawns,
    }
    val spawnedWhileTerm = q != ROOT and act(x, q).wait == WTermination
    setChildren({
      ...updA(x, n, _ => born),
      g: { ...x.g, flags: flagIf(x.g.flags, spawnedWhileTerm, F_SPAWNED_WHILE_TERMINATING) },
      b: { ...x.b, spawns: x.b.spawns - 1 },
    }, q, childrenOf(x, q).union(Set(n)))
  }

  action spawnMode(md: Mode, n: str): bool = all {
    canSpawn(md, w, n),
    setWorld(spawnChild(md, w, n)),
  }

  action spawn(n: str): bool = spawnMode(mode, n)

  action send(n: str): bool = all {
    w.b.messages > 0,
    act(w, n).phase != Free,
    val spent = { ...w, b: { ...w.b, messages: w.b.messages - 1 } }
    setWorld(
      if (isOpen(w, n)) updA(spent, n, a => { ...a, queue: a.queue.append(Plain) })
      else { ...spent, g: { ...spent.g, deadLettered: spent.g.deadLettered + 1 } }
    ),
  }

  // A stop by anyone but the parent: system.stop of an actor below the top
  // level (ActorSystem.scala:977), an actor that stops itself, a stop by
  // another actor, PoisonPill. Terminate on the target's system queue, and
  // the parent's toDie is left as it is (Children.stop marks only a child the
  // caller holds, dungeon/Children.scala:133; #347). Under SyncStop the
  // executor stops an actor without children at once, outside its run. The
  // parent's own stops are in the parent's steps: Terminate, faultCreate, a
  // preRestart that stops the children, and the Stop of a decision. A parent
  // that stops its own child in receive is not an action of its own: it
  // leaves the same state as the Stop of a decision (the child in toDie while
  // the parent waits for nothing).
  action stopMode(md: Mode, n: str): bool = all {
    w.b.stops > 0,
    act(w, n).phase != Free,
    val spent = { ...w, b: { ...w.b, stops: w.b.stops - 1 } }
    val q = PARENT_OF.get(n)
    // A parent already waiting in Recreation also waits for this child, so
    // the mark is the one restartActor sets for a child it never asked to
    // stop.
    val marked =
      if (md == MarkAnyStop and q != ROOT and act(spent, q).children.contains(n)) {
        val unasked = act(spent, q).wait == WRecreation and not(spent.g.asked.contains(refOf(spent, n)))
        val x1 = { ...spent, g: { ...spent.g, flags: flagIf(spent.g.flags, unasked, F_RESTART_WAITED_FOR_AN_UNASKED_CHILD) } }
        updA(x1, q, y => { ...y, toDie: y.toDie.union(Set(n)) })
      }
      else spent
    setWorld(
      if (md == SyncStop and isOpen(w, n) and act(w, n).children.size() == 0) finishTerminate(md, spent, n)
      else sendSys(marked, n, Terminate)
    ),
  }

  action stop(n: str): bool = stopMode(mode, n)

  // One system message of the actor's run, kept aside when the actor's state
  // says so. `ok` is the outcome of a creation this step runs, `d` the
  // decision on a Failed, `rd` the guardian's decision on a failure this step
  // reports to it, `stopKids` what a preRestart this step runs does, and
  // `preOk` whether that preRestart returns (false: it panics, #336).
  action runSysWithHook(md: Mode, n: str, ok: bool, d: Answer, rd: Answer, stopKids: bool, preOk: bool, respawn: bool): bool = {
    val a = act(w, n)
    all {
      isOpen(w, n),
      a.sys.length() > 0,
      w.unwinding == "",
      d != Decides(DEscalate) or w.b.fails > 0,
      val m = a.sys.head()
      val st = stateOf(md, a)
      val x = updA(w, n, y => { ...y, sys: y.sys.tail() })
      val handled =
        if (md == DropRecreateWhileWaiting and st == 2 and m == Recreate) x
        else if (shouldStash(md, m, st)) updA(x, n, y => { ...y, stash: y.stash.append(m) })
        else handleSys(md, x, n, m, ok, d, rd, stopKids, preOk, respawn)
      val consumed = updA(handled, n, y => { ...y, replay: if (a.replay > 0) less(y.replay) else y.replay })
      setWorld(unstashIfDown(md, consumed, n, st)),
    }
  }

  action runSysMode(md: Mode, n: str, ok: bool, d: Answer, rd: Answer, stopKids: bool, preOk: bool): bool =
    runSysWithHook(md, n, ok, d, rd, stopKids, preOk, false)

  // SupervisorMiscSpec.scala:143-158 scripts this strategy for a stopped
  // child. Consume its notice and attempt actorOf in the same system step.
  action runChildTermWithRespawn(n: str, c: str): bool = all {
    PARENT_OF.get(c) == n,
    act(w, c).phase == Closed,
    act(w, n).inst,
    act(w, n).sys == [ChildTerm(refOf(w, c))],
    // The model's own limits on a spawn (notices still owed to watchers, the
    // spawn budget) are not a refusal by the parent, so they disable the step.
    act(w, c).pending == NNone,
    w.b.spawns > 0,
    runSysWithHook(mode, n, true, Decides(DRestart), Decides(DRestart), false, true, true),
  }

  // The deciders of the step answer with these directives.
  action runSysWith(n: str, ok: bool, d: Directive, rd: Directive, stopKids: bool, preOk: bool): bool =
    runSysMode(mode, n, ok, Decides(d), Decides(rd), stopKids, preOk)

  // A run step whose preRestart returns.
  action runSys(n: str, ok: bool, d: Directive, rd: Directive, stopKids: bool): bool =
    runSysWith(n, ok, d, rd, stopKids, true)

  // The same, but no decider of the step matches the cause.
  action runSysByDefault(n: str, ok: bool, stopKids: bool): bool =
    runSysMode(mode, n, ok, ByDefault, ByDefault, stopKids, true)

  // A run step with the defaults: a creation succeeds or fails by `ok`, a
  // Failed is decided Restart, and preRestart keeps the children and returns.
  action sysStep(n: str, ok: bool): bool = runSys(n, ok, DRestart, DRestart, false)

  // #1542 (ActorLifeCycleSpec.scala:132, dungeon/FaultHandling.scala:254-257):
  // Terminate arrives at an actor with an instance and no remaining children,
  // and aroundPostStop() throws an exception.
  action runSysPostStopFailMode(md: Mode, n: str): bool = {
    val a = act(w, n)
    all {
      isOpen(w, n),
      a.sys.length() > 0,
      a.sys.head() == Terminate,
      a.inst,
      a.children.size() == 0,
      w.unwinding == "",
      val st = stateOf(md, a)
      val x = updA(w, n, y => { ...y, sys: y.sys.tail() })
      val handled = finishTerminateWith(md, x, n, false)
      val consumed = updA(handled, n, y => { ...y, replay: if (a.replay > 0) less(y.replay) else y.replay })
      setWorld(unstashIfDown(md, consumed, n, st)),
    }
  }

  action runSysPostStopFail(n: str): bool = runSysPostStopFailMode(mode, n)

  // One normal message, which the mailbox hands over only when no system
  // message waits and the mailbox is not suspended. It may fail (under the
  // catcher): handleInvokeFailure.
  action receiveMode(md: Mode, n: str, fails: bool, rd: Answer): bool = {
    val a = act(w, n)
    val q = PARENT_OF.get(n)
    all {
      isOpen(w, n),
      a.suspend == 0,
      a.sys.length() == 0,
      a.queue.length() > 0,
      w.unwinding == "",
      val early = match a.queue.head() {
        | TermOf(r) => a.children.contains(r.name) and act(w, r.name).inc == r.inc
        | Plain => false
      }
      val failNow = fails and w.b.fails > 0 and a.inst
      val underFailedParent = q != ROOT and act(w, q).failed != ""
      val g1 = {
        ...w.g,
        flags: flagIf(
          flagIf(
            flagIf(
              flagIf(
                flagIf(w.g.flags, not(a.inst), F_RECEIVED_WITHOUT_INSTANCE),
                a.wait != WNone, F_RECEIVED_WHILE_WAITING),
              early, F_TERM_BEFORE_CHILD_TERM),
            underFailedParent, F_RECEIVED_UNDER_A_FAILED_PARENT),
          underFailedParent and not(skippedByStaleFailed(w, n)), F_RECEIVED_UNDER_A_FAILED_PARENT_UNEXPECTED),
      }
      // Pekko ActorCell.scala:572 overwrites currentMessage on invoke entry
      // before user receive runs, so a receive failure never sees a stale Failed envelope.
      val x = updA({ ...w, g: g1, b: if (failNow) { ...w.b, fails: w.b.fails - 1 } else w.b }, n, y => {
        ...y, queue: y.queue.tail(), staleFailed: "", staleFailedInc: 0,
      })
      setWorld(if (failNow) failActor(md, x, n, false, rd, true, false) else x),
    }
  }

  action receive(n: str, fails: bool, rd: Directive): bool = receiveMode(mode, n, fails, Decides(rd))

  action receiveByDefault(n: str, fails: bool): bool = receiveMode(mode, n, fails, ByDefault)

  // systemInvoke's catch of the failure that a run of a system message threw
  // (ActorCell.scala:542-543): handleInvokeFailure (dungeon/FaultHandling.scala
  // :215-234) suspends the actor and its children and tells the parent of the
  // actor's own failure. The AssertionError of faultRecreate is NonFatal and
  // not an Exception (actor/FaultHandling.scala:218-223). `rd` is the
  // guardian's decision for a top-level actor.
  action unwindMode(md: Mode, n: str, rd: Answer): bool = all {
    w.unwinding == n,
    setWorld(failActorWith(md, { ...w, unwinding: "" }, n, NonExceptionFailure, rd, true, false)),
  }

  action unwind(n: str, rd: Directive): bool = unwindMode(mode, n, Decides(rd))

  // fraktor's release build before #1150: no check, so the restart goes on
  // past the assert to the second half (the wait for the dying children, or
  // finishRecreate), whose resume answers no suspend. Not in `step`.
  action assertBugGoesOnRestarting(n: str): bool = all {
    w.unwinding == n,
    val x = updA({ ...w, unwinding: "", g: { ...w.g, flags: w.g.flags.union(Set(F_RECREATED_UNSUSPENDED)) } }, n,
      y => { ...y, restarting: y.restarting + 1 })
    setWorld(if (act(x, n).toDie.size() > 0) updA(x, n, y => { ...y, wait: WRecreation })
      else finishRecreate(mode, x, n, true, Decides(DRestart))),
  }

  // fraktor's debug build before #1150: the debug_assert! panicked, the
  // panic reached FatalOnUnwind and the process ended. Nothing caught the
  // failure, so the actor is not suspended and no parent learns of it. Not
  // in `step`.
  action unwindBugEndsTheProcess(n: str): bool = all {
    w.unwinding == n,
    setWorld({ ...w, unwinding: "" }),
  }

  // The second notice of finishTerminate.
  action tellRestMode(md: Mode, n: str): bool = {
    val a = act(w, n)
    all {
      a.pending != NNone,
      val x = updA(w, n, y => { ...y, pending: NNone })
      setWorld(if (a.pending == NWatchers) tellWatchers(md, x, n) else tellParent(x, n)),
    }
  }

  action tellRest(n: str): bool = tellRestMode(mode, n)

  // Kill or PoisonPill sent to /user from outside (ActorSystemSpec.scala:331-337:
  // `system.actorSelection("/user") ! Kill`). Kill fails /user, and the root
  // guardian's strategy stops it (ActorRefProvider.scala:525-529); PoisonPill
  // stops it. Both end in stopGuardian. Kill and PoisonPill to the root or the
  // system guardian end the system the same way, and the model does not tell
  // them apart. With no top-level actor the system just ends, which the model
  // leaves out.
  action killGuardianMode(md: Mode): bool = all {
    not(w.fnRoot),
    not(w.guardianDown),
    w.rootChildren.size() > 0,
    setWorld(stopGuardian(md, w)),
  }

  action killGuardian: bool = killGuardianMode(mode)

  // Before the first spawn: ROOT stands for the /system guardian instead of
  // the /user guardian. The runs use it; the simulation chooses fnRoot in
  // init instead. The recorded traces hold the name of the action.
  action rootIsAFunctionRef: bool = all {
    not(w.fnRoot),
    not(w.guardianDown),
    w.b.spawns == SPAWNS,
    setWorld({ ...w, fnRoot: true }),
  }

  // ---- invariants --------------------------------------------------------

  def phaseOf(n: str): Phase = act(w, n).phase

  // T1, T2: an actor closes, and so runs postStop, only once every child has
  // gone and the actor has handled its notice.
  val noCloseBeforeChildren = ACTORS.forall(n => not(isOpen(w, n)) implies act(w, n).children.size() == 0)
  // No child's notice reaches a closed parent.
  val noLostChildTerminated = w.g.lostChildTerm == 0
  // A live actor holds its name in its parent, and a held name has an actor.
  val namesHeldWhileLive = ACTORS.forall(n =>
    Set(Unborn, Alive, StartFailed).contains(phaseOf(n)) implies childrenOf(w, PARENT_OF.get(n)).contains(n))
  val heldNamesHaveActors = ACTORS.union(Set(ROOT)).forall(q =>
    (q == ROOT or phaseOf(q) != Free) implies childrenOf(w, q).forall(c => phaseOf(c) != Free))
  // T3, T4: a watcher learns of a stop only after postStop and the close.
  val noticesAfterTheEnd = w.notices.keys().forall(r => act(w, r.name).inc > r.inc or Set(Closed, Free).contains(phaseOf(r.name)))
  // T4: each incarnation's end is told once to its watchers and once to its
  // parent, and its postStop runs at most once.
  val noticesOnce = w.notices.keys().forall(r => w.notices.get(r) <= 1)
    and w.parentNotices.keys().forall(r => w.parentNotices.get(r) <= 1)
  val postStopOnce = ACTORS.forall(n => act(w, n).postStops <= 1)
  // T4: a parent that also watches handles the child's end before its Terminated.
  val parentLearnsBeforeWatchers = not(hasFlag(w, F_TERM_BEFORE_CHILD_TERM))
  // T1: an actor that is stopping has stopped watching.
  val noTerminatedToAStoppingWatcher = not(hasFlag(w, F_TERMINATED_TO_A_STOPPING_WATCHER))
  // Create is handled before Terminate: an actor closes only after its Create.
  val createBeforeTerminate = ACTORS.forall(n => phaseOf(n) == Closed implies act(w, n).handledCreate)
  // `receive` runs only on an instance, and never while the actor waits for children.
  val noReceiveWithoutInstance = not(hasFlag(w, F_RECEIVED_WITHOUT_INSTANCE))
  val noReceiveWhileWaiting = not(hasFlag(w, F_RECEIVED_WHILE_WAITING))
  // An actor that failed to start stays suspended until a retried start.
  val failedStartStaysSuspended = ACTORS.forall(n => phaseOf(n) == StartFailed implies act(w, n).suspend >= 1)
  // A retried start builds the instance only after the attempt's children have gone.
  val retryWithoutTheAttemptsChildren = not(hasFlag(w, F_CREATED_WITH_STALE_CHILDREN))
  // postRestart runs only after the children that preRestart stopped have gone.
  val restartAfterStoppedChildren = not(hasFlag(w, F_RESTARTED_WHILE_DYING))
  // A restart never begins while a restart of the same actor is under way
  // (depth 1, #251).
  val recoveryNotNested = w.g.deepestRestart <= 1
  // Stage 4b: the children of an actor whose failure is not answered yet do
  // not receive (the recursive suspend of handleInvokeFailure), except a
  // child skipped because a stale Failed envelope was still in
  // currentMessage when handleChildTerminated failed (Pekko FH220-225, #490).
  val noReceiveUnderAFailedParent = not(hasFlag(w, F_RECEIVED_UNDER_A_FAILED_PARENT_UNEXPECTED))
  // Stage 4b: a parent decides only with an instance (its strategy), so a
  // Failed waits while the parent is suspended.
  val decideWithInstance = not(hasFlag(w, F_DECIDED_WITHOUT_INSTANCE))
  // Stage 4b: the second half of every restart and every retried start run
  // on a suspended actor, so the resume of finishRecreate and finishCreate
  // answers a suspend (Pekko's asserts in faultRecreate and faultCreate,
  // dungeon/FaultHandling.scala:113, :158; #1150).
  val recreateWhileSuspended = not(hasFlag(w, F_RECREATED_UNSUSPENDED))
  // Stage 4b: a Recreate reaches an actor that is not suspended only when the
  // actor (or one above it) was skipped from Suspend by a stale Failed
  // envelope in handleChildTerminated (Pekko FH220-225, #490). There the
  // assert of faultRecreate fails the actor (FH113, #1150).
  val recreateReachesASuspendedActor = not(hasFlag(w, F_RECREATE_REACHED_UNSUSPENDED_UNEXPECTED))
  // #1278: a run of a system message that threw is the actor's own failure,
  // which reaches its supervisor: once the run has unwound, until the
  // parent's answer reaches the actor, the actor holds the failure (Pekko's
  // _failed, or FailedFatally) and stays suspended for it.
  val sysFailureReachesTheSupervisor = w.g.thrown.forall(r =>
    (isOpen(w, r.name) and act(w, r.name).inc == r.inc and w.unwinding != r.name)
      implies (act(w, r.name).failed != "" or act(w, r.name).fatal))
  // Stage 4b: a run keeps system messages aside only while the actor is
  // suspended or waits for children.
  val postRestartStopIsByParent = not(hasFlag(w, F_INVALID_POST_RESTART_STOP))
    and ACTORS.forall(n => act(w, n).sys.select(m => m == SelfStopAfterRestart).length() == 0)
  val postRestartStopFollowsReplay = not(hasFlag(w, F_INTERRUPTED_REPLAY))
  val postRestartStopReachesSiblings = not(hasFlag(w, F_INCOMPLETE_POST_RESTART_STOP))
  val preRestartPanicIsNotFatal = not(hasFlag(w, F_PRE_RESTART_PANIC_SET_FATAL))
  // #347: a restart waits for exactly the children its parent stopped
  // itself and that have not gone yet: not for a child stopped by anyone
  // else (dungeon/Children.scala:133), and not without one the parent
  // stopped (dungeon/FaultHandling.scala:114 with the shallDie of :132-145).
  val restartWaitsForWhatTheParentStopped =
    not(hasFlag(w, F_RESTART_WAITED_FOR_AN_UNASKED_CHILD)) and not(hasFlag(w, F_RESTARTED_BEFORE_AN_ASKED_CHILD_ENDED))
  // #348: an actor that waits in Termination is only suspended (Pekko's
  // SuspendedState), so it keeps aside nothing but Failed (StashWhenFailed,
  // dispatch/sysmsg/SystemMessage.scala:274-277); a Recreate, Suspend or
  // Resume reaches faultRecreate, faultSuspend or faultResume
  // (ActorCell.scala:515-520, 535-537).
  val terminationKeepsOnlyFailed = ACTORS.forall(n =>
    (isOpen(w, n) and act(w, n).wait == WTermination) implies act(w, n).stash.select(m => not(isFailed(m))).length() == 0)
  // #348: an actor with an instance that waits in Termination is never
  // restarted: faultRecreate runs faultResume for it
  // (dungeon/FaultHandling.scala:115-117).
  val noRestartWhileTerminating = not(hasFlag(w, F_RESTARTED_WHILE_TERMINATING))
  val stashOnlyWhileSuspended = ACTORS.forall(n => isOpen(w, n) and act(w, n).stash.length() > 0 implies stateOf(mode, act(w, n)) > 0)
  // When nothing is in progress, nobody waits for a child: every wait ends.
  val settled = w.unwinding == "" and ACTORS.forall(n => act(w, n).sys.length() == 0 and act(w, n).pending == NNone)
  // Left out (#348): the actors around one whose stop a retried start undid
  // (inAnUndoneLine): that actor, the actors below it, the actors above it,
  // and the other children of its parent with theirs. It is created again
  // and never ends unless it is stopped again, so while nobody stops it or an
  // actor above it again, a parent that waits for it (its terminate, a
  // retried start or a restart) waits on, and so does every actor above
  // (dungeon/FaultHandling.scala:200-210, 345-350 go no further). A stop that
  // comes after the undo ends the line (aStopAfterAnUndoEnds): Pekko's
  // terminate asks every child to stop each time (:188). The undo may also
  // come back after a later stop: a Recreate kept aside in Creation (state 2)
  // comes back once that stop's Terminate drops the state to 1
  // (ActorCell.scala:545-548) and undoes the stop again (:93-96);
  // a parent whose restart waits on leaves its other children with the
  // Suspend of its failure, which only the end of the restart answers
  // (:293-297). The Resume that undoes a stop may come from the child's own
  // parent: a parent that stops runs faultResume for a Recreate (:115-117),
  // whose resumeChildren (dungeon/Children.scala:216-222) sends it, and the
  // child's faultResume turns it into faultCreate (:137-140).
  def undid(c: str): bool = isOpen(w, c) and act(w, c).undone > 0
  def inAnUndoneLine(n: str): bool = ACTORS.exists(c => undid(c) and (
    n == c or ANCESTORS.get(c).contains(n) or ANCESTORS.get(n).contains(c)
      or (PARENT_OF.get(c) != ROOT and ANCESTORS.get(n).contains(PARENT_OF.get(c)))))
  val waitsEnd = settled implies ACTORS.forall(n => act(w, n).wait == WNone or inAnUndoneLine(n))
  // When nothing is in progress, no actor with an instance (or about to get
  // one) is left suspended or holds a system message aside: every suspend
  // was answered by one resume (one suspend per failure and per Suspend, one
  // resume per decision's effect and per Recreate or Resume), except the
  // suspend of each stop that a retried start undid (#348: Pekko leaves it,
  // so the actor created again stays suspended; `undone`).
  //
  // Left out: the actors below one whose failed start nobody answers. That
  // is a child of the /system guardian whose decider failed on its
  // failed start (it leaves the child as it is, as in stage 4a; section
  // 11.13.4); its failure suspended its children, and they stay suspended
  // with it. Under the /user guardian nothing is left out: the guardian
  // goes down and stops the child (#335).
  //
  // Also left out (#348): the actors in the line of one whose stop a retried
  // start undid (inAnUndoneLine). That actor is created again but stays
  // suspended (undoneStopStaysSuspended), so its own failure, which its
  // parent decides only once the parent is free, may never be answered, and
  // it keeps aside every Failed of its children (StashWhenFailed); a parent
  // that waits for it waits on (waitsEnd).
  def underAnAbandonedStart(n: str): bool = w.fnRoot and ANCESTORS.get(n).exists(q => phaseOf(q) == StartFailed)
  val settledMeansResumed = settled implies ACTORS.forall(n =>
    (Set(Unborn, Alive).contains(phaseOf(n)) and not(underAnAbandonedStart(n)) and not(inAnUndoneLine(n)))
      implies (act(w, n).suspend == 0 and act(w, n).stash.length() == 0))
  // #348: an actor whose stop a retried start undid keeps the suspend of each
  // such stop (the terminate's, dungeon/FaultHandling.scala:203, which the one
  // resume of finishCreate, :172, does not undo), so once created again it
  // takes no normal message — unless a stale Failed envelope in
  // handleChildTerminated skipped a Suspend to it (or an ancestor), leaving
  // an unmatched Resume/Recreate to consume that suspend (#490).
  val undoneStopStaysSuspended = ACTORS.forall(n =>
    (undid(n) and not(skippedByStaleFailed(w, n))) implies act(w, n).suspend >= act(w, n).undone)
  // #348: a stop that comes after the undo ends the actor created again.
  // When nothing is in progress, no actor whose stop a retried start undid
  // is still open once it, or an actor above it, has handled a Terminate
  // after that undo: Pekko's terminate asks every child to stop each time,
  // also in an actor that already stops (dungeon/FaultHandling.scala:188),
  // and the actor created again, which has no child left, finishes at once
  // (:200-210). Measured in Pekko v2.0.0: stopping the stuck parent again,
  // its parent, or /user ends both (design 11.13.24).
  val aStopAfterAnUndoEnds = settled implies ACTORS.forall(n => not(undid(n) and act(w, n).stoppedSinceUndo))
  // Once the guardian (/user, or /system under fnRoot) has gone down and
  // nothing is in progress, no actor is open: every one below the guardian
  // has stopped, and none started after (#335; ActorSystemSpec.scala:331-337,
  // 376-392).
  // Left out (#348): the line of an actor whose stop a retried start undid
  // (inAnUndoneLine), which stays open; the stop of /user waits for it. The
  // stop of /user reaches the actor created again only when /user went down
  // after the undo (aStopAfterAnUndoEnds); with the undo after it (a Recreate
  // kept aside in Creation that the Terminate of /user gives back, see
  // waitsEnd), nobody stops it again: /user is stopped once.
  val aDownGuardianLeavesNoActor =
    (settled and w.guardianDown) implies ACTORS.forall(n => not(isOpen(w, n)) or inAnUndoneLine(n))
  // The guardian goes down once, and decides nothing while it is down (#335;
  // a second Kill or a failure that reaches it then publishes nothing).
  val guardianGoesDownOnce = w.g.guardianDowns <= 1
  val noDecisionUnderADownGuardian = not(hasFlag(w, F_DECIDED_UNDER_A_DOWN_GUARDIAN))

  // #490: entering Termination sets FailedRef(self) unless FailedFatally is
  // already set (Pekko dungeon/FaultHandling.scala:79-82, 198-205), until a
  // Resume(true) clears it via faultResume (:136-153).
  val terminatingMarksSelfFailed = ACTORS.forall(n =>
    (isOpen(w, n) and act(w, n).wait == WTermination and not(act(w, n).resumedWhileTerminating))
      implies (act(w, n).fatal or act(w, n).failed == n))
  // #490: Pekko's _failed is a single field (NoFailedInfo | FailedRef | FailedFatally),
  // so FailedFatally and FailedRef(perpetrator) never hold at the same time (FH72-87).
  val fatalExcludesFailed = ACTORS.forall(n => not(act(w, n).fatal) or act(w, n).failed == "")

  // #1222, #1230: a parent's Suspend, Resume, Recreate and Terminate reach
  // its children by name, as Pekko's TreeMap of the children walks them.
  val childSendsGoByName = w.g.childSends.foldl(true, (ok, order) =>
    ok and order.indices().forall(i => i == 0 or NAME_RANK.get(order[i - 1]) < NAME_RANK.get(order[i])))

  // #1542: SupervisorMiscSpec L143 & ActorLifeCycleSpec L132.
  val noSpawnWhileTerminating = not(hasFlag(w, F_SPAWNED_WHILE_TERMINATING))
  val postStopFailuresAreLogged = w.g.postStopErrorsLogged == w.g.postStopFailures
  val postStopFailureStillTerminates = not(hasFlag(w, F_POST_STOP_FAILURE_LEFT_OPEN))

  // #28 (SupervisorSpec.scala:462-506): a decider failure while processing a
  // child's Failed system message must not lose system messages (Terminate,
  // ChildTerm, Recreate) or leave a live actor waiting/stashed once settled.
  // Every conjunct is already part of `invariant`; kept as a named predicate
  // for `noSystemMessageLostOnDeciderFailureTest` without duplicating SMT work.
  val noSystemMessageLostOnDeciderFailure =
    noLostChildTerminated
      and sysFailureReachesTheSupervisor
      and waitsEnd
      and settledMeansResumed

  val invariant = noCloseBeforeChildren and noLostChildTerminated and namesHeldWhileLive and heldNamesHaveActors
    and noticesAfterTheEnd and noticesOnce and postStopOnce and parentLearnsBeforeWatchers
    and noTerminatedToAStoppingWatcher and createBeforeTerminate and noReceiveWithoutInstance and noReceiveWhileWaiting
    and failedStartStaysSuspended and retryWithoutTheAttemptsChildren and restartAfterStoppedChildren
    and recoveryNotNested and noReceiveUnderAFailedParent and decideWithInstance and recreateWhileSuspended
    and recreateReachesASuspendedActor and sysFailureReachesTheSupervisor
    and stashOnlyWhileSuspended and postRestartStopIsByParent and postRestartStopFollowsReplay
    and postRestartStopReachesSiblings and preRestartPanicIsNotFatal and waitsEnd and settledMeansResumed
    and aDownGuardianLeavesNoActor and guardianGoesDownOnce and noDecisionUnderADownGuardian
    and restartWaitsForWhatTheParentStopped and terminationKeepsOnlyFailed and noRestartWhileTerminating
    and undoneStopStaysSuspended and aStopAfterAnUndoEnds and terminatingMarksSelfFailed and fatalExcludesFailed
    and childSendsGoByName and noSpawnWhileTerminating and postStopFailuresAreLogged and postStopFailureStillTerminates

  // ---- initial states and the step ---------------------------------------

  // fnRoot: ROOT stands for the /system guardian instead of the /user
  // guardian (see rootIsAFunctionRef).
  action initWithRoot(md: Mode, afo: bool, fnRoot: bool): bool =
    initWithRestartBudget(md, afo, fnRoot, RESTARTS)

  action initWithRestartBudget(md: Mode, afo: bool, fnRoot: bool, restarts: int): bool = all {
    mode' = md,
    w' = initialWorld(afo, fnRoot, restarts),
  }

  pure def initialWorld(afo: bool, fnRoot: bool, restarts: int): World = {
    actors: ACTORS.mapBy(_ => fresh(0)),
    rootChildren: Set(),
    notices: Map(),
    parentNotices: Map(),
    afo: afo,
    fnRoot: fnRoot,
    guardianDown: false,
    unwinding: "",
    g: {
      flags: Set(),
      thrown: Set(), staleFailedSkipped: Set(),
      postRestartDecisions: 0, deepestRestart: 0, asked: Set(),
      lostChildTerm: 0, guardianDowns: 0, sysDead: 0, deadLettered: 0,
      childSends: [], postStopFailures: 0, postStopErrorsLogged: 0,
    },
    b: { spawns: SPAWNS, stops: STOPS, fails: FAILS, messages: MESSAGES, restarts: restarts },
  }

  // A list, because `oneOf` on a set of variants draws in an order that depends on their names,
  // and the checks of the broken copies run with a fixed seed.
  pure val ANSWERS: List[Answer] =
    [Decides(DEscalate), Decides(DRestart), ByDefault, Decides(DStop), Decides(DResume)]

  action step = {
    nondet n = ACTORS.oneOf()
    nondet ok = Bool.oneOf()
    nondet fails = Bool.oneOf()
    nondet dAt = ANSWERS.indices().oneOf()
    nondet rdAt = ANSWERS.indices().oneOf()
    val d = ANSWERS[dAt]
    val rd = ANSWERS[rdAt]
    nondet stopKids = Bool.oneOf()
    // Only a Failed reads `d`, so on a Recreate the step reuses it for the
    // preRestart: DEscalate (a failure, so only while `fails` lasts) is a
    // preRestart that panics. A nondet of its own made the 20-step
    // simulation 1.6 to 2.2 times slower (design 11.13.20).
    // An outside Kill of the guardian ends the trace once every actor has
    // closed, so it waits until the budgets for messages, stops and failures
    // are spent (otherwise 38% of the traces took it and the restarts were
    // reached about half as often; design 11.13.21 (d)).
    // A run that threw unwinds before anything else happens.
    if (w.unwinding != "") unwindMode(mode, w.unwinding, rd)
    else any {
      spawnMode(mode, n), send(n), stopMode(mode, n),
      runSysMode(mode, n, ok, d, rd, stopKids, d != Decides(DEscalate)), runSysPostStopFailMode(mode, n),
      receiveMode(mode, n, fails, rd), tellRestMode(mode, n),
      all { w.b.messages == 0, w.b.stops == 0, w.b.fails == 0, killGuardianMode(mode) },
    }
  }
}

module actor_termination_model {
  import actor_termination_core.*
  export actor_termination_core.*

  action init = {
    nondet afo = Bool.oneOf()
    nondet fnRoot = Bool.oneOf()
    initWithRoot(Fixed, afo, fnRoot)
  }
  // Minimal smoke run so scripts/quint-check-specs.sh validates this spec directly.
  // The regression and negative-control runs live in actor_termination_tests.qnt.
}

module actor_termination {
  import actor_termination_model.*

  run smokeSpawnTest =
    initWithRoot(Fixed, false, false).then(spawn("p")).then(sysStep("p", true))
      .expect(phaseOf("p") == Alive and invariant)
}

// Stop a watched leaf, process Terminate, then notify the watcher. A user
// message and a second stop sent after closure must go to dead letters.
module actor_termination_leaf {
  import actor_termination_core.*

  var stage: int

  action leaf(md: Mode): bool = {
    nondet queued = Bool.oneOf()
    val x = initialWorld(false, false, RESTARTS)
    val live = { ...fresh(1), phase: Alive, inst: true, instance: 1, handledCreate: true }
    val parent = { ...live, children: Set(WATCHED) }
    val child = { ...live, created: 1, queue: if (queued) [Plain] else [] }
    all {
      stage' = 0,
      mode' = md,
      w' = { ...x, actors: x.actors.set(WATCHER, parent).set(WATCHED, child), rootChildren: Set(WATCHER),
        b: { ...x.b, spawns: SPAWNS - 2, messages: MESSAGES - child.queue.length() } },
    }
  }

  action fixed = leaf(Fixed)
  action duplicate = leaf(NotifyTwice)
  action unlogged = leaf(PostStopFailureUnlogged)
  action aborted = leaf(PostStopFailureAbortsTerminate)

  action finish(ok: bool): bool = all {
    stage' = stage + 1,
    if (stage == 1) {
      val x = updA(w, WATCHED, a => { ...a, sys: a.sys.tail() })
      setWorld(finishTerminateWith(mode, x, WATCHED, ok))
    } else if (stage == 2) tellRest(WATCHED)
    else if (stage == 3) send(WATCHED)
    else stopMode(Fixed, WATCHED),
  }

  def closedOnce(ok: bool): bool = {
    val r = refOf(w, WATCHED)
    val parent = act(w, WATCHER)
    val child = act(w, WATCHED)
    invariant and (if (stage == 0) true
    else if (stage == 1) child.phase == Alive and child.sys == [Terminate]
    else all {
      child.phase == Closed, child.postStops == 1, child.queue == [],
      w.g.deadLettered == MESSAGES - w.b.messages,
      child.sys == [], w.g.sysDead == (if (stage == 5) 1 else 0),
      w.g.postStopFailures == (if (ok) 0 else 1),
      parent.sys == [ChildTerm(r)],
      parent.queue == (if (stage == 2) [] else [TermOf(r)]),
    })
  }
}

module actor_termination_check {
  import actor_termination_leaf.*
  action init = fixed
  action duplicateInit = duplicate
  action step = finish(true)
  val invariant = closedOnce(true)
}
