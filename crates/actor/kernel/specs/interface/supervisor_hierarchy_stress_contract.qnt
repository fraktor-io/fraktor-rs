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

// Supervision hierarchy stress invariants from Apache Pekko v2.0.0
// SupervisorHierarchySpec.scala:115-260, 916-941 (issues #3, #27):
// - preRestartOncePerIncarnation: each actor incarnation runs preRestart at
//   most once, even when preRestart throws or a parent restart cascades.
// - survivorsRestartWithParent: when a parent preserves children in preRestart
//   (optionally stopping a subset via stopKids), every surviving child restarts
//   with the parent.
// - escalationDecidedOnce: a failure escalated across hierarchy levels is
//   decided by at most one supervisor (no double decision on the same failure).
//
// Production Rust mapping (`crates/actor/kernel`):
// - `failChild` -> `Executor::handle_invoke_failure` / `enqueue_user_failure`
// - `parentHandleFailure` -> `Executor::handle_failed` / `decide_user_failure` / `choose_decision`
// - `rootHandleEscalation` -> `Executor::decide_user_failure` on escalated parent failure
// - `parentRunPreRestart` -> `Executor::fault_recreate` / `ActorCell::pre_restart`
// - `parentFinishRecreate` -> `Executor::finish_recreate` (cascades `Recreate` to surviving children)
// - `childRecreate` -> `Executor::fault_recreate` + `finish_recreate` on child
// - `finishCycle` -> settled post-recreate / post-resume state (`fault_resume` / `finish_recreate`)
// - `respawnChild` -> supervisor replacement spawn after `Terminated` or `post_restart`
//
// Verification bounds:
// - Fixed 3-node hierarchy (`Root -> Parent -> {C1, C2}`), `depth` in `{0, 1}`,
//   `nextFailureId <= 4`, single active failure cycle at a time, Apalache `max_steps = 10`.
// - Excludes full 500-actor multi-threaded timing, constructor/postRestart failure loops,
//   and `PingOfDeath`/`PongOfDeath` shutdown (covered by `survive_being_stressed`).
module supervisor_hierarchy_stress {
  import supervision_types.* from "./guardian_strategy_contract"

  type Node = NParent | NC1 | NC2
  type EscalationStage = NoFailure | AtParent | AtRoot | Decided

  type NodeState = {
    alive: bool,
    incarnation: int,
    preRestartCalls: int,
    preRestartDone: bool,
    suspended: bool,
    pendingRecreate: bool,
    restartedWithParent: bool,
  }

  type FailureState = {
    id: int,
    origin: Node,
    depth: int,
    directive: Directive,
    stopKids: bool,
    failPre: bool,
    stage: EscalationStage,
    decisions: int,
  }

  type State = {
    parent: NodeState,
    c1: NodeState,
    c2: NodeState,
    failure: FailureState,
    nextFailureId: int,
    parentRestarting: bool,
    c1StoppedByPreRestart: bool,
    c1SurvivedAtRestart: bool,
    c2SurvivedAtRestart: bool,
  }

  var s: State

  pure def freshNode: NodeState = {
    alive: true,
    incarnation: 1,
    preRestartCalls: 0,
    preRestartDone: false,
    suspended: false,
    pendingRecreate: false,
    restartedWithParent: false,
  }

  pure val noFailure: FailureState = {
    id: 0,
    origin: NC1,
    depth: 0,
    directive: DRestart,
    stopKids: false,
    failPre: false,
    stage: NoFailure,
    decisions: 0,
  }

  pure def runPreRestart(n: NodeState): NodeState =
    if (n.preRestartDone) n
    else { ...n, preRestartCalls: n.preRestartCalls + 1, preRestartDone: true }

  pure def finishRecreateNode(n: NodeState, withParent: bool): NodeState = {
    ...n,
    incarnation: n.incarnation + 1,
    preRestartCalls: 0,
    preRestartDone: false,
    suspended: false,
    pendingRecreate: false,
    restartedWithParent: withParent,
  }

  // The directives that a failure carries. The stress test draws none that escalates: an
  // escalation is `depth` (SupervisorHierarchySpec.scala:229-232).
  pure def carried(directive: Directive): bool =
    match directive {
      | DResume => true
      | DRestart => true
      | DStop => true
      | DEscalate => false
    }

  pure def idle(st: State): bool =
    st.failure.stage == NoFailure
      and not(st.parentRestarting)
      and not(st.parent.pendingRecreate)
      and not(st.c1.pendingRecreate)
      and not(st.c2.pendingRecreate)

  action init = s' = {
    parent: freshNode,
    c1: freshNode,
    c2: freshNode,
    failure: noFailure,
    nextFailureId: 1,
    parentRestarting: false,
    c1StoppedByPreRestart: false,
    c1SurvivedAtRestart: false,
    c2SurvivedAtRestart: false,
  }

  // A child (C1 or C2) fails with a configurable escalation depth.
  action failChild(origin: Node, depth: int, directive: Directive, stopKids: bool, failPre: bool): bool = {
    val targetAlive = if (origin == NC1) s.c1.alive else s.c2.alive
    all {
      idle(s),
      carried(directive),
      origin == NC1 or origin == NC2,
      s.parent.alive,
      targetAlive,
      depth == 0 or depth == 1,
      s.nextFailureId <= 4,
      s' = {
        ...s,
        c1: if (origin == NC1) { ...s.c1, suspended: true } else s.c1,
        c2: if (origin == NC2) { ...s.c2, suspended: true } else s.c2,
        failure: {
          id: s.nextFailureId,
          origin: origin,
          depth: depth,
          directive: directive,
          stopKids: stopKids,
          failPre: failPre,
          stage: AtParent,
          decisions: 0,
        },
        nextFailureId: s.nextFailureId + 1,
      },
    }
  }

  // Parent either escalates (depth > 0, no local decision) or decides locally (depth == 0).
  action parentHandleFailure: bool = all {
    s.failure.stage == AtParent,
    if (s.failure.depth > 0)
      s' = {
        ...s,
        parent: { ...s.parent, suspended: true },
        c1: if (s.c1.alive) { ...s.c1, suspended: true } else s.c1,
        c2: if (s.c2.alive) { ...s.c2, suspended: true } else s.c2,
        failure: { ...s.failure, depth: s.failure.depth - 1, stage: AtRoot },
      }
    else
      match s.failure.directive {
        | DResume => s' = {
          ...s,
          c1: if (s.failure.origin == NC1) { ...s.c1, suspended: false } else s.c1,
          c2: if (s.failure.origin == NC2) { ...s.c2, suspended: false } else s.c2,
          failure: { ...s.failure, stage: Decided, decisions: s.failure.decisions + 1 },
        }
        | DRestart => s' = {
          ...s,
          c1: if (s.failure.origin == NC1) { ...s.c1, pendingRecreate: true } else s.c1,
          c2: if (s.failure.origin == NC2) { ...s.c2, pendingRecreate: true } else s.c2,
          failure: { ...s.failure, stage: Decided, decisions: s.failure.decisions + 1 },
        }
        | DStop => s' = {
          ...s,
          c1: if (s.failure.origin == NC1) { ...s.c1, alive: false, suspended: false } else s.c1,
          c2: if (s.failure.origin == NC2) { ...s.c2, alive: false, suspended: false } else s.c2,
          failure: { ...s.failure, stage: Decided, decisions: s.failure.decisions + 1 },
        }
        | DEscalate => all { false, s' = s }
      },
  }

  // Root (StressTest) decides the escalated failure for Parent.
  action rootHandleEscalation: bool = all {
    s.failure.stage == AtRoot,
    match s.failure.directive {
      | DResume => s' = {
        ...s,
        parent: { ...s.parent, suspended: false },
        c1: if (s.c1.alive) { ...s.c1, suspended: false } else s.c1,
        c2: if (s.c2.alive) { ...s.c2, suspended: false } else s.c2,
        failure: { ...s.failure, stage: Decided, decisions: s.failure.decisions + 1 },
      }
      | DRestart => s' = {
        ...s,
        parent: { ...s.parent, pendingRecreate: true },
        parentRestarting: true,
        c1StoppedByPreRestart: false,
        c1SurvivedAtRestart: false,
        c2SurvivedAtRestart: false,
        failure: { ...s.failure, stage: Decided, decisions: s.failure.decisions + 1 },
      }
      | DStop => s' = {
        ...s,
        parent: { ...s.parent, alive: false, suspended: false },
        c1: { ...s.c1, alive: false, suspended: false },
        c2: { ...s.c2, alive: false, suspended: false },
        failure: { ...s.failure, stage: Decided, decisions: s.failure.decisions + 1 },
      }
      | DEscalate => all { false, s' = s }
    },
  }

  // Parent runs preRestart once for its current incarnation; may stop C1 (stopKids)
  // and may throw in preRestart (failPre), which still completes recreation without
  // re-running preRestart on the same incarnation.
  action parentRunPreRestart: bool = all {
    s.parent.pendingRecreate,
    not(s.parent.preRestartDone),
    val stopC1 = s.failure.stopKids and s.c1.alive
    val nextC1 = if (stopC1) { ...s.c1, alive: false, suspended: false, pendingRecreate: false } else s.c1
    s' = {
      ...s,
      parent: runPreRestart(s.parent),
      c1: nextC1,
      c1StoppedByPreRestart: stopC1,
    },
  }

  // Parent finishes recreation and cascades Recreate to every surviving child.
  action parentFinishRecreate: bool = all {
    s.parent.pendingRecreate,
    s.parent.preRestartDone,
    val c1Survives = s.c1.alive
    val c2Survives = s.c2.alive
    s' = {
      ...s,
      parent: finishRecreateNode(s.parent, false),
      c1: if (c1Survives) { ...s.c1, suspended: true, pendingRecreate: true, restartedWithParent: false } else s.c1,
      c2: if (c2Survives) { ...s.c2, suspended: true, pendingRecreate: true, restartedWithParent: false } else s.c2,
      c1SurvivedAtRestart: c1Survives,
      c2SurvivedAtRestart: c2Survives,
    },
  }

  // Child runs preRestart and finishes recreation (either direct or cascaded from Parent).
  action childRecreate(node: Node): bool = {
    val target = if (node == NC1) s.c1 else s.c2
    val cascaded = s.parentRestarting
    all {
      node == NC1 or node == NC2,
      target.alive,
      target.pendingRecreate,
      not(s.parent.pendingRecreate),
      val afterPre = runPreRestart(target)
      val recreated = finishRecreateNode(afterPre, cascaded)
      s' = {
        ...s,
        c1: if (node == NC1) recreated else s.c1,
        c2: if (node == NC2) recreated else s.c2,
      },
    }
  }

  // Complete a decided failure cycle once all pending recreations have finished.
  action finishCycle: bool = all {
    s.failure.stage == Decided,
    not(s.parent.pendingRecreate),
    not(s.c1.pendingRecreate),
    not(s.c2.pendingRecreate),
    s' = {
      ...s,
      failure: noFailure,
      parentRestarting: false,
      c1StoppedByPreRestart: false,
      c1SurvivedAtRestart: false,
      c2SurvivedAtRestart: false,
    },
  }

  // Respawn a stopped child (mirrors Hierarchy's Terminated/postRestart replacement).
  action respawnChild(node: Node): bool = all {
    idle(s),
    s.parent.alive,
    (node == NC1 and not(s.c1.alive)) or (node == NC2 and not(s.c2.alive)),
    s' = {
      ...s,
      c1: if (node == NC1) freshNode else s.c1,
      c2: if (node == NC2) freshNode else s.c2,
    },
  }

  action step = {
    nondet origin = Set(NC1, NC2).oneOf()
    nondet depth = Set(0, 1).oneOf()
    nondet directive = Set(DResume, DRestart, DStop).oneOf()
    nondet stopKids = Set(false, true).oneOf()
    nondet failPre = Set(false, true).oneOf()
    any {
      failChild(origin, depth, directive, stopKids, failPre),
      parentHandleFailure,
      rootHandleEscalation,
      parentRunPreRestart,
      parentFinishRecreate,
      childRecreate(NC1),
      childRecreate(NC2),
      finishCycle,
      respawnChild(NC1),
      respawnChild(NC2),
      s' = s,
    }
  }

  // ---- Design §6 invariants ----------------------------------------------

  val preRestartOncePerIncarnation =
    s.parent.preRestartCalls <= 1
      and s.c1.preRestartCalls <= 1
      and s.c2.preRestartCalls <= 1

  val survivorsRestartWithParent =
    (s.parentRestarting and not(s.parent.pendingRecreate)) implies (
      (s.c1SurvivedAtRestart implies (s.c1.pendingRecreate or s.c1.restartedWithParent))
      and (s.c2SurvivedAtRestart implies (s.c2.pendingRecreate or s.c2.restartedWithParent))
      and (not(s.c1.pendingRecreate) and s.c1SurvivedAtRestart implies s.c1.restartedWithParent)
      and (not(s.c2.pendingRecreate) and s.c2SurvivedAtRestart implies s.c2.restartedWithParent)
    )

  val escalationDecidedOnce =
    s.failure.decisions <= 1
      and ((s.failure.stage == AtParent or s.failure.stage == AtRoot) implies s.failure.decisions == 0)
      and ((s.failure.stage == Decided) implies s.failure.decisions == 1)

  val invariant =
    preRestartOncePerIncarnation
      and survivorsRestartWithParent
      and escalationDecidedOnce

  // ---- runs --------------------------------------------------------------

  run escalatedRestartCascadesToSurvivingChildrenTest =
    init
      .then(failChild(NC1, 1, DRestart, false, true))
      .then(parentHandleFailure)
      .expect(s.failure.stage == AtRoot and s.failure.decisions == 0 and invariant)
      .then(rootHandleEscalation)
      .expect(s.failure.stage == Decided and s.failure.decisions == 1 and invariant)
      .then(parentRunPreRestart)
      .expect(s.parent.preRestartCalls == 1 and invariant)
      .then(parentFinishRecreate)
      .expect(s.parent.incarnation == 2 and s.c1.pendingRecreate and s.c2.pendingRecreate and invariant)
      .then(childRecreate(NC1))
      .then(childRecreate(NC2))
      .expect(s.c1.incarnation == 2 and s.c2.incarnation == 2 and invariant)
      .then(finishCycle)
      .expect(idle(s) and invariant)

  run stopKidsExcludesStoppedChildFromCascadeTest =
    init
      .then(failChild(NC2, 1, DRestart, true, false))
      .then(parentHandleFailure)
      .then(rootHandleEscalation)
      .then(parentRunPreRestart)
      .expect(not(s.c1.alive) and s.c2.alive and invariant)
      .then(parentFinishRecreate)
      .expect(not(s.c1SurvivedAtRestart) and s.c2SurvivedAtRestart and not(s.c1.pendingRecreate) and s.c2.pendingRecreate and invariant)
      .then(childRecreate(NC2))
      .then(finishCycle)
      .then(respawnChild(NC1))
      .expect(s.c1.alive and s.c2.incarnation == 2 and invariant)

  run localResumeAndStopDecidedOnceTest =
    init
      .then(failChild(NC1, 0, DResume, false, false))
      .then(parentHandleFailure)
      .expect(s.failure.decisions == 1 and not(s.c1.suspended) and invariant)
      .then(finishCycle)
      .then(failChild(NC1, 0, DStop, false, false))
      .then(parentHandleFailure)
      .expect(s.failure.decisions == 1 and not(s.c1.alive) and invariant)
      .then(finishCycle)
      .expect(idle(s) and invariant)
}
