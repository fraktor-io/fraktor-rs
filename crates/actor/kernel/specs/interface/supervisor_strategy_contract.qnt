// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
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

// supervisor_strategy: OneForOneStrategy, AllForOneStrategy, temporary/stop
// handling, same-instance restart hook order, and nested hierarchy bulk
// restart (GAP-SUP-003, GAP-SUP-004; #2086).
//
// Pekko v2.0.0 primary sources:
// - actor/src/main/scala/org/apache/pekko/actor/FaultHandling.scala:
//   - ChildRestartStats.requestRestartPermission (56-62): maxNrOfRetries < 1
//     denies restart immediately without incrementing count; otherwise
//     permits while count + 1 <= maxNrOfRetries.
//   - SupervisorStrategy.restartChild (424-436): failing child is already
//     suspended (suspendFirst = false); non-failing siblings must be suspended
//     first (suspendFirst = true).
//   - AllForOneStrategy.processFailure (468-475): if restart and all children
//     have restart permission, restarts every child (suspendFirst = c != child);
//     otherwise stops every child.
//   - OneForOneStrategy.processFailure (555-564): if restart and failing child
//     has restart permission, restarts only that child (suspendFirst = false);
//     otherwise stops only that child.
// - actor/src/main/scala/org/apache/pekko/actor/dungeon/FaultHandling.scala:
//   - faultRecreate (94-120) & finishRecreate (285-303): runs preRestart on
//     the failing instance, recreates, runs postRestart, and then restarts
//     surviving children that were kept across preRestart.
// - actor-tests/src/test/scala/org/apache/pekko/actor/SupervisorSpec.scala:
//   - 242-284: same-instance restart hook order (preStart once; per restart
//     preRestart then postRestart; on exceeding maxNrOfRetries, postStop).
//   - 286-292: temporary actor (maxNrOfRetries = 0) is stopped, not restarted.
//   - 294-411: single/multiple OneForOne & AllForOne, nested AllForOne.
// - actor-tests/src/test/scala/org/apache/pekko/actor/SupervisorHierarchySpec.scala:
//   - 769-790: boss (OneForOne) -> manager (AllForOne, empty decider = escalate)
//     -> workers: worker failure escalates to boss, restarting manager and all
//     surviving workers without touching boss's other children.
module supervisor_strategy {
  import supervision_types.* from "./guardian_strategy_contract"

  type StrategyKind = OneForOne | AllForOne
  type Hook = HPreRestart | HPostRestart | HPostStop
  type StepKind = StepNone | StepFailS1 | StepFailW1Local | StepFailW2Local | StepFailW1Escalate | StepIdle
  type Mode =
    | Fixed
    | OneForOneRestartsSiblings
    | AllForOneSkipsSiblings
    | TemporaryRestarts
    | CascadeSkipsChildren
    | HookOrderSwapped
    | SiblingNotSuspended

  type ActorState = {
    alive: bool,
    retries: int,
    restarts: int,
    preStartCount: int,
    preRestartCount: int,
    postRestartCount: int,
    postStopCount: int,
  }

  // Fixed 4-actor tree under Top:
  //   Top -> { S1, Mid }
  //   Mid -> { W1, W2 }
  // Mid preserves its surviving children in preRestart (as in Pekko's test
  // Supervisor and CountDownActor) so recreating Mid cascades restart to
  // alive W1 and W2 after Mid's postRestart completes.
  type Tree = {
    s1: ActorState,
    mid: ActorState,
    w1: ActorState,
    w2: ActorState,
  }

  type Config = {
    topStrategy: StrategyKind,
    midStrategy: StrategyKind,
    maxRetries: int,
  }

  type LastStep = {
    kind: StepKind,
    directive: Directive,
    restartedS1: bool,
    restartedMid: bool,
    restartedW1: bool,
    restartedW2: bool,
    stoppedS1: bool,
    stoppedMid: bool,
    stoppedW1: bool,
    stoppedW2: bool,
    suspendedFirstS1: bool,
    suspendedFirstMid: bool,
    suspendedFirstW1: bool,
    suspendedFirstW2: bool,
    hookOrderOk: bool,
    parentBeforeChildrenOk: bool,
    prevS1Alive: bool,
    prevMidAlive: bool,
    prevW1Alive: bool,
    prevW2Alive: bool,
    prevS1Retries: int,
    prevMidRetries: int,
    prevW1Retries: int,
    prevW2Retries: int,
  }

  var mode: Mode
  var cfg: Config
  var tree: Tree
  var last: LastStep

  // ---- pure helpers -------------------------------------------------------

  pure val freshActor: ActorState = {
    alive: true,
    retries: 0,
    restarts: 0,
    preStartCount: 1,
    preRestartCount: 0,
    postRestartCount: 0,
    postStopCount: 0,
  }

  pure val emptyLast: LastStep = {
    kind: StepNone,
    directive: DRestart,
    restartedS1: false,
    restartedMid: false,
    restartedW1: false,
    restartedW2: false,
    stoppedS1: false,
    stoppedMid: false,
    stoppedW1: false,
    stoppedW2: false,
    suspendedFirstS1: false,
    suspendedFirstMid: false,
    suspendedFirstW1: false,
    suspendedFirstW2: false,
    hookOrderOk: true,
    parentBeforeChildrenOk: true,
    prevS1Alive: true,
    prevMidAlive: true,
    prevW1Alive: true,
    prevW2Alive: true,
    prevS1Retries: 0,
    prevMidRetries: 0,
    prevW1Retries: 0,
    prevW2Retries: 0,
  }

  pure def canRestart(a: ActorState, maxR: int, md: Mode): bool =
    if (md == TemporaryRestarts) true
    else maxR >= 1 and a.retries + 1 <= maxR

  pure def restartHooks(md: Mode): List[Hook] =
    if (md == HookOrderSwapped) [HPostRestart, HPreRestart]
    else [HPreRestart, HPostRestart]

  pure def hooksValidForRestart(hs: List[Hook]): bool =
    hs == [HPreRestart, HPostRestart]

  pure def applyRestartCounted(a: ActorState): ActorState = {
    ...a,
    retries: a.retries + 1,
    restarts: a.restarts + 1,
    preRestartCount: a.preRestartCount + 1,
    postRestartCount: a.postRestartCount + 1,
  }

  // Cascade restart from parent's finishRecreate does not consume the child's
  // own supervisor retry counter.
  pure def applyRestartCascade(a: ActorState): ActorState = {
    ...a,
    restarts: a.restarts + 1,
    preRestartCount: a.preRestartCount + 1,
    postRestartCount: a.postRestartCount + 1,
  }

  pure def applyStop(a: ActorState): ActorState =
    if (a.alive) { ...a, alive: false, postStopCount: a.postStopCount + 1 }
    else a

  pure def suspendSibling(md: Mode): bool =
    if (md == SiblingNotSuspended) false else true

  pure def snapPrev(t: Tree, kind: StepKind, dir: Directive): LastStep = {
    ...emptyLast,
    kind: kind,
    directive: dir,
    prevS1Alive: t.s1.alive,
    prevMidAlive: t.mid.alive,
    prevW1Alive: t.w1.alive,
    prevW2Alive: t.w2.alive,
    prevS1Retries: t.s1.retries,
    prevMidRetries: t.mid.retries,
    prevW1Retries: t.w1.retries,
    prevW2Retries: t.w2.retries,
  }

  // Restart Mid (counted by Top) and cascade to surviving W1/W2.
  pure def restartMidWithCascade(t: Tree, md: Mode): Tree = {
    val midNext = applyRestartCounted(t.mid)
    if (md == CascadeSkipsChildren)
      { ...t, mid: midNext }
    else
      {
        ...t,
        mid: midNext,
        w1: if (t.w1.alive) applyRestartCascade(t.w1) else t.w1,
        w2: if (t.w2.alive) applyRestartCascade(t.w2) else t.w2,
      }
  }

  // Stop Mid and any alive children W1/W2.
  pure def stopMidSubtree(t: Tree): Tree = {
    ...t,
    mid: applyStop(t.mid),
    w1: applyStop(t.w1),
    w2: applyStop(t.w2),
  }

  pure def applyFailS1(t: Tree, c: Config, md: Mode, dir: Directive): (Tree, LastStep) = {
    val base = snapPrev(t, StepFailS1, dir)
    val hkOk = hooksValidForRestart(restartHooks(md))
    match c.topStrategy {
      | OneForOne => {
        val ok = dir == DRestart and canRestart(t.s1, c.maxRetries, md)
        if (ok) {
          val bugSibling = md == OneForOneRestartsSiblings and t.mid.alive
          val t1 = { ...t, s1: applyRestartCounted(t.s1) }
          val t2 = if (bugSibling) restartMidWithCascade(t1, md) else t1
          (t2, {
            ...base,
            restartedS1: true,
            restartedMid: bugSibling,
            restartedW1: bugSibling and t.w1.alive and md != CascadeSkipsChildren,
            restartedW2: bugSibling and t.w2.alive and md != CascadeSkipsChildren,
            hookOrderOk: hkOk,
            parentBeforeChildrenOk: hkOk,
          })
        } else {
          ({ ...t, s1: applyStop(t.s1) }, { ...base, stoppedS1: true })
        }
      }
      | AllForOne => {
        val s1Ok = canRestart(t.s1, c.maxRetries, md)
        val midOk = not(t.mid.alive) or canRestart(t.mid, c.maxRetries, md)
        val ok = dir == DRestart and s1Ok and midOk
        if (ok) {
          val doMid = t.mid.alive and md != AllForOneSkipsSiblings
          val t1 = { ...t, s1: applyRestartCounted(t.s1) }
          val t2 = if (doMid) restartMidWithCascade(t1, md) else t1
          (t2, {
            ...base,
            restartedS1: true,
            restartedMid: doMid,
            restartedW1: doMid and t.w1.alive and md != CascadeSkipsChildren,
            restartedW2: doMid and t.w2.alive and md != CascadeSkipsChildren,
            suspendedFirstS1: false,
            suspendedFirstMid: doMid and suspendSibling(md),
            hookOrderOk: hkOk,
            parentBeforeChildrenOk: hkOk,
          })
        } else {
          val t1 = { ...t, s1: applyStop(t.s1) }
          val t2 = if (t.mid.alive) stopMidSubtree(t1) else t1
          (t2, {
            ...base,
            stoppedS1: true,
            stoppedMid: t.mid.alive,
            stoppedW1: t.w1.alive,
            stoppedW2: t.w2.alive,
          })
        }
      }
    }
  }

  pure def applyFailWorkerLocal(t: Tree, c: Config, md: Mode, isW1: bool, dir: Directive): (Tree, LastStep) = {
    val kind = if (isW1) StepFailW1Local else StepFailW2Local
    val base = snapPrev(t, kind, dir)
    val hkOk = hooksValidForRestart(restartHooks(md))
    val selfSt = if (isW1) t.w1 else t.w2
    val sibSt = if (isW1) t.w2 else t.w1
    match c.midStrategy {
      | OneForOne => {
        val ok = dir == DRestart and canRestart(selfSt, c.maxRetries, md)
        if (ok) {
          val bugSib = md == OneForOneRestartsSiblings and sibSt.alive
          val w1Next =
            if (isW1) applyRestartCounted(t.w1)
            else if (bugSib) applyRestartCounted(t.w1) else t.w1
          val w2Next =
            if (not(isW1)) applyRestartCounted(t.w2)
            else if (bugSib) applyRestartCounted(t.w2) else t.w2
          ({ ...t, w1: w1Next, w2: w2Next }, {
            ...base,
            restartedW1: isW1 or bugSib,
            restartedW2: not(isW1) or bugSib,
            hookOrderOk: hkOk,
          })
        } else {
          val tNext = if (isW1) { ...t, w1: applyStop(t.w1) } else { ...t, w2: applyStop(t.w2) }
          (tNext, { ...base, stoppedW1: isW1, stoppedW2: not(isW1) })
        }
      }
      | AllForOne => {
        val selfOk = canRestart(selfSt, c.maxRetries, md)
        val sibOk = not(sibSt.alive) or canRestart(sibSt, c.maxRetries, md)
        val ok = dir == DRestart and selfOk and sibOk
        if (ok) {
          val doSib = sibSt.alive and md != AllForOneSkipsSiblings
          val w1Next =
            if (isW1) applyRestartCounted(t.w1)
            else if (doSib) applyRestartCounted(t.w1) else t.w1
          val w2Next =
            if (not(isW1)) applyRestartCounted(t.w2)
            else if (doSib) applyRestartCounted(t.w2) else t.w2
          ({ ...t, w1: w1Next, w2: w2Next }, {
            ...base,
            restartedW1: isW1 or doSib,
            restartedW2: not(isW1) or doSib,
            suspendedFirstW1: not(isW1) and doSib and suspendSibling(md),
            suspendedFirstW2: isW1 and doSib and suspendSibling(md),
            hookOrderOk: hkOk,
          })
        } else {
          ({ ...t, w1: applyStop(t.w1), w2: applyStop(t.w2) }, {
            ...base,
            stoppedW1: t.w1.alive,
            stoppedW2: t.w2.alive,
          })
        }
      }
    }
  }

  // W1 fails and Mid escalates to Top (SupervisorSpec nestedSupervisorsAllForOne
  // and SupervisorHierarchySpec "restart manager and workers in AllForOne").
  pure def applyFailW1Escalate(t: Tree, c: Config, md: Mode, topDir: Directive): (Tree, LastStep) = {
    val base = snapPrev(t, StepFailW1Escalate, topDir)
    val hkOk = hooksValidForRestart(restartHooks(md))
    match c.topStrategy {
      | OneForOne => {
        val ok = topDir == DRestart and canRestart(t.mid, c.maxRetries, md)
        if (ok) {
          val bugS1 = md == OneForOneRestartsSiblings and t.s1.alive
          val t1 = restartMidWithCascade(t, md)
          val t2 = if (bugS1) { ...t1, s1: applyRestartCounted(t1.s1) } else t1
          (t2, {
            ...base,
            restartedS1: bugS1,
            restartedMid: true,
            restartedW1: t.w1.alive and md != CascadeSkipsChildren,
            restartedW2: t.w2.alive and md != CascadeSkipsChildren,
            hookOrderOk: hkOk,
            parentBeforeChildrenOk: hkOk,
          })
        } else {
          (stopMidSubtree(t), {
            ...base,
            stoppedMid: true,
            stoppedW1: t.w1.alive,
            stoppedW2: t.w2.alive,
          })
        }
      }
      | AllForOne => {
        val midOk = canRestart(t.mid, c.maxRetries, md)
        val s1Ok = not(t.s1.alive) or canRestart(t.s1, c.maxRetries, md)
        val ok = topDir == DRestart and midOk and s1Ok
        if (ok) {
          val doS1 = t.s1.alive and md != AllForOneSkipsSiblings
          val t1 = restartMidWithCascade(t, md)
          val t2 = if (doS1) { ...t1, s1: applyRestartCounted(t1.s1) } else t1
          (t2, {
            ...base,
            restartedS1: doS1,
            restartedMid: true,
            restartedW1: t.w1.alive and md != CascadeSkipsChildren,
            restartedW2: t.w2.alive and md != CascadeSkipsChildren,
            suspendedFirstS1: doS1 and suspendSibling(md),
            suspendedFirstMid: false,
            hookOrderOk: hkOk,
            parentBeforeChildrenOk: hkOk,
          })
        } else {
          val t1 = stopMidSubtree(t)
          val t2 = { ...t1, s1: applyStop(t1.s1) }
          (t2, {
            ...base,
            stoppedS1: t.s1.alive,
            stoppedMid: true,
            stoppedW1: t.w1.alive,
            stoppedW2: t.w2.alive,
          })
        }
      }
    }
  }

  // ---- actions ------------------------------------------------------------

  action setResult(res: (Tree, LastStep)): bool = all {
    mode' = mode,
    cfg' = cfg,
    tree' = res._1,
    last' = res._2,
  }

  action failS1(dir: Directive): bool = all {
    tree.s1.alive,
    setResult(applyFailS1(tree, cfg, mode, dir)),
  }

  action failW1Local(dir: Directive): bool = all {
    tree.mid.alive,
    tree.w1.alive,
    setResult(applyFailWorkerLocal(tree, cfg, mode, true, dir)),
  }

  action failW2Local(dir: Directive): bool = all {
    tree.mid.alive,
    tree.w2.alive,
    setResult(applyFailWorkerLocal(tree, cfg, mode, false, dir)),
  }

  action failW1Escalate(topDir: Directive): bool = all {
    tree.mid.alive,
    tree.w1.alive,
    setResult(applyFailW1Escalate(tree, cfg, mode, topDir)),
  }

  action idle: bool = all {
    not(tree.s1.alive),
    not(tree.w1.alive),
    not(tree.w2.alive),
    mode' = mode,
    cfg' = cfg,
    tree' = tree,
    last' = { ...emptyLast, kind: StepIdle },
  }

  action initWith(md: Mode, topStrat: StrategyKind, midStrat: StrategyKind, maxR: int): bool = all {
    mode' = md,
    cfg' = { topStrategy: topStrat, midStrategy: midStrat, maxRetries: maxR },
    tree' = { s1: freshActor, mid: freshActor, w1: freshActor, w2: freshActor },
    last' = emptyLast,
  }

  action init: bool = {
    nondet topStrat = Set(OneForOne, AllForOne).oneOf()
    nondet midStrat = Set(OneForOne, AllForOne).oneOf()
    nondet maxR = Set(0, 1, 2).oneOf()
    initWith(Fixed, topStrat, midStrat, maxR)
  }

  action step: bool = {
    nondet dir = Set(DRestart, DStop).oneOf()
    any {
      failS1(dir),
      failW1Local(dir),
      failW2Local(dir),
      failW1Escalate(dir),
      idle,
    }
  }

  // ---- invariants ---------------------------------------------------------

  // The directives that reach processFailure. handleFailure answers the other two itself
  // (FaultHandling.scala:372-388): it resumes the child, or leaves the failure to its parent.
  pure def reachesProcessFailure(directive: Directive): bool =
    match directive {
      | DResume => false
      | DRestart => true
      | DStop => true
      | DEscalate => false
    }

  val onlyProcessedDirectives: bool = reachesProcessFailure(last.directive)

  pure def actorHooksConsistent(a: ActorState): bool =
    a.preStartCount == 1
      and a.preRestartCount == a.restarts
      and a.postRestartCount == a.restarts
      and (if (a.alive) a.postStopCount == 0 else a.postStopCount == 1)

  // Under OneForOneStrategy, a local failure never restarts or stops siblings
  // and never mutates their retry counters.
  val oneForOneIsolatesSiblings: bool =
    and {
      (last.kind == StepFailS1 and cfg.topStrategy == OneForOne) implies
        (not(last.restartedMid) and not(last.stoppedMid)
          and not(last.restartedW1) and not(last.restartedW2)
          and tree.mid.retries == last.prevMidRetries),
      (last.kind == StepFailW1Local and cfg.midStrategy == OneForOne) implies
        (not(last.restartedW2) and not(last.stoppedW2)
          and tree.w2.retries == last.prevW2Retries),
      (last.kind == StepFailW2Local and cfg.midStrategy == OneForOne) implies
        (not(last.restartedW1) and not(last.stoppedW1)
          and tree.w1.retries == last.prevW1Retries),
      (last.kind == StepFailW1Escalate and cfg.topStrategy == OneForOne) implies
        (not(last.restartedS1) and not(last.stoppedS1)
          and tree.s1.retries == last.prevS1Retries),
    }

  // Under AllForOneStrategy, a restart affects every alive sibling and a
  // stop/denied restart stops every alive sibling.
  val allForOneRestartsAllSiblings: bool =
    and {
      (last.kind == StepFailS1 and cfg.topStrategy == AllForOne and last.restartedS1 and last.prevMidAlive) implies
        last.restartedMid,
      (last.kind == StepFailS1 and cfg.topStrategy == AllForOne and last.stoppedS1 and last.prevMidAlive) implies
        (last.stoppedMid and not(tree.mid.alive)),
      (last.kind == StepFailW1Local and cfg.midStrategy == AllForOne and last.restartedW1 and last.prevW2Alive) implies
        last.restartedW2,
      (last.kind == StepFailW1Local and cfg.midStrategy == AllForOne and last.stoppedW1 and last.prevW2Alive) implies
        (last.stoppedW2 and not(tree.w2.alive)),
      (last.kind == StepFailW2Local and cfg.midStrategy == AllForOne and last.restartedW2 and last.prevW1Alive) implies
        last.restartedW1,
      (last.kind == StepFailW2Local and cfg.midStrategy == AllForOne and last.stoppedW2 and last.prevW1Alive) implies
        (last.stoppedW1 and not(tree.w1.alive)),
      (last.kind == StepFailW1Escalate and cfg.topStrategy == AllForOne and last.restartedMid and last.prevS1Alive) implies
        last.restartedS1,
      (last.kind == StepFailW1Escalate and cfg.topStrategy == AllForOne and last.stoppedMid and last.prevS1Alive) implies
        (last.stoppedS1 and not(tree.s1.alive)),
    }

  // Retry limit (including maxRetries == 0 for temporary actors) is never exceeded.
  val retryLimitEnforced: bool =
    tree.s1.retries <= cfg.maxRetries
      and tree.mid.retries <= cfg.maxRetries
      and tree.w1.retries <= cfg.maxRetries
      and tree.w2.retries <= cfg.maxRetries
      and (cfg.maxRetries == 0 implies
        (tree.s1.restarts == 0 and tree.mid.restarts == 0
          and tree.w1.restarts == 0 and tree.w2.restarts == 0))

  // Restarting Mid cascades restart to all of Mid's surviving children.
  val nestedCascadeRestartsChildren: bool =
    and {
      (last.restartedMid and last.prevW1Alive) implies last.restartedW1,
      (last.restartedMid and last.prevW2Alive) implies last.restartedW2,
      (tree.w1.alive or tree.w2.alive) implies tree.mid.alive,
    }

  // Lifecycle hook counts and preRestart -> postRestart (and parent -> children) order.
  val restartHookOrderValid: bool =
    actorHooksConsistent(tree.s1)
      and actorHooksConsistent(tree.mid)
      and actorHooksConsistent(tree.w1)
      and actorHooksConsistent(tree.w2)
      and last.hookOrderOk
      and last.parentBeforeChildrenOk

  // AllForOne suspends non-failing siblings first, never the already-suspended failing child.
  val allForOneSuspendsSiblingsFirst: bool =
    and {
      (last.kind == StepFailS1 and cfg.topStrategy == AllForOne and last.restartedS1) implies
        (not(last.suspendedFirstS1) and (last.restartedMid implies last.suspendedFirstMid)),
      (last.kind == StepFailW1Local and cfg.midStrategy == AllForOne and last.restartedW1) implies
        (not(last.suspendedFirstW1) and (last.restartedW2 implies last.suspendedFirstW2)),
      (last.kind == StepFailW2Local and cfg.midStrategy == AllForOne and last.restartedW2) implies
        (not(last.suspendedFirstW2) and (last.restartedW1 implies last.suspendedFirstW1)),
      (last.kind == StepFailW1Escalate and cfg.topStrategy == AllForOne and last.restartedMid) implies
        (not(last.suspendedFirstMid) and (last.restartedS1 implies last.suspendedFirstS1)),
    }

  val invariant: bool =
    onlyProcessedDirectives
      and oneForOneIsolatesSiblings
      and allForOneRestartsAllSiblings
      and retryLimitEnforced
      and nestedCascadeRestartsChildren
      and restartHookOrderValid
      and allForOneSuspendsSiblingsFirst

  // ---- positive witness runs (all actions & Pekko scenarios) --------------

  // SupervisorSpec: same-instance restart hook order up to maxNrOfRetries, then postStop.
  run oneForOneSameInstanceRestartHooksTest =
    initWith(Fixed, OneForOne, OneForOne, 2)
      .then(failS1(DRestart))
      .expect(invariant and tree.s1.alive and tree.s1.restarts == 1
        and tree.s1.preRestartCount == 1 and tree.s1.postRestartCount == 1
        and tree.s1.postStopCount == 0 and tree.mid.restarts == 0)
      .then(failS1(DRestart))
      .expect(invariant and tree.s1.alive and tree.s1.restarts == 2
        and tree.s1.preRestartCount == 2 and tree.s1.postRestartCount == 2)
      .then(failS1(DRestart))
      .expect(invariant and not(tree.s1.alive) and tree.s1.restarts == 2
        and tree.s1.postStopCount == 1 and tree.mid.alive)

  // SupervisorSpec: multiple actors OneForOne isolates siblings.
  run oneForOneMultipleChildrenIsolatedTest =
    initWith(Fixed, OneForOne, OneForOne, 3)
      .then(failW1Local(DRestart))
      .expect(invariant and tree.w1.restarts == 1 and tree.w2.restarts == 0 and tree.mid.restarts == 0)
      .then(failW2Local(DStop))
      .expect(invariant and not(tree.w2.alive) and tree.w2.postStopCount == 1
        and tree.w1.alive and tree.w1.restarts == 1)

  // SupervisorSpec: temporary actor (maxNrOfRetries = 0) stops instead of restarting.
  run temporaryActorNotRestartedTest =
    initWith(Fixed, AllForOne, AllForOne, 0)
      .then(failS1(DRestart))
      .expect(invariant and not(tree.s1.alive) and not(tree.mid.alive)
        and not(tree.w1.alive) and not(tree.w2.alive)
        and tree.s1.restarts == 0 and tree.s1.postStopCount == 1)
      .then(idle)
      .expect(invariant and last.kind == StepIdle)

  // SupervisorSpec: multiple actors AllForOne restarts all siblings and suspends non-failing sibling.
  run allForOneSiblingBulkRestartTest =
    initWith(Fixed, AllForOne, AllForOne, 3)
      .then(failW1Local(DRestart))
      .expect(invariant and tree.w1.restarts == 1 and tree.w2.restarts == 1
        and not(last.suspendedFirstW1) and last.suspendedFirstW2
        and tree.mid.restarts == 0 and tree.s1.restarts == 0)
      .then(failW2Local(DRestart))
      .expect(invariant and tree.w1.restarts == 2 and tree.w2.restarts == 2
        and last.suspendedFirstW1 and not(last.suspendedFirstW2))

  // SupervisorSpec: nestedSupervisorsAllForOne — worker failure escalates through Mid to Top (AllForOne),
  // restarting S1, Mid, W1, and W2.
  run nestedAllForOneCascadeRestartTest =
    initWith(Fixed, AllForOne, AllForOne, 3)
      .then(failW1Escalate(DRestart))
      .expect(invariant and tree.s1.restarts == 1 and tree.mid.restarts == 1
        and tree.w1.restarts == 1 and tree.w2.restarts == 1
        and last.suspendedFirstS1 and not(last.suspendedFirstMid))

  // SupervisorHierarchySpec: boss (OneForOne) -> manager (AllForOne, escalates) -> workers:
  // worker failure restarts manager and all workers, leaving boss's other child S1 untouched.
  run nestedOneForOneBossCascadeRestartTest =
    initWith(Fixed, OneForOne, AllForOne, 3)
      .then(failW1Escalate(DRestart))
      .expect(invariant and tree.s1.restarts == 0 and tree.mid.restarts == 1
        and tree.w1.restarts == 1 and tree.w2.restarts == 1)

  // ---- negative control runs (each broken mode violates its invariant) ----

  run bugOneForOneRestartsSiblingsTest =
    initWith(OneForOneRestartsSiblings, OneForOne, OneForOne, 3)
      .then(failW1Local(DRestart))
      .expect(not(oneForOneIsolatesSiblings) and last.restartedW2)

  run bugAllForOneSkipsSiblingsTest =
    initWith(AllForOneSkipsSiblings, AllForOne, AllForOne, 3)
      .then(failW1Local(DRestart))
      .expect(not(allForOneRestartsAllSiblings) and not(last.restartedW2))

  run bugTemporaryRestartsTest =
    initWith(TemporaryRestarts, OneForOne, OneForOne, 0)
      .then(failS1(DRestart))
      .expect(not(retryLimitEnforced) and tree.s1.restarts == 1)

  run bugCascadeSkipsChildrenTest =
    initWith(CascadeSkipsChildren, OneForOne, AllForOne, 3)
      .then(failW1Escalate(DRestart))
      .expect(not(nestedCascadeRestartsChildren) and last.restartedMid and not(last.restartedW1))

  run bugHookOrderSwappedTest =
    initWith(HookOrderSwapped, OneForOne, OneForOne, 3)
      .then(failS1(DRestart))
      .expect(not(restartHookOrderValid) and not(last.hookOrderOk))

  run bugSiblingNotSuspendedTest =
    initWith(SiblingNotSuspended, AllForOne, AllForOne, 3)
      .then(failW1Local(DRestart))
      .expect(not(allForOneSuspendsSiblingsFirst) and not(last.suspendedFirstW2))
}
