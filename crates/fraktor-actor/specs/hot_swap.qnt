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

// hot_swap: Actor behavior stack model derived directly from Apache Pekko v2.0.0:
//   - actor/src/main/scala/org/apache/pekko/actor/ActorCell.scala
//       (:451 behaviorStack, :609 receiveMessage, :621-622 become,
//        :629-634 unbecome, :641-653 newActor, :737-740 clearActorFields)
//   - actor/src/main/scala/org/apache/pekko/actor/dungeon/FaultHandling.scala
//       (:92-114 faultRecreate, :136-153 faultResume, :273-274 terminate,
//        :278-288 finishRecreate)
//   - actor-tests/src/test/scala/org/apache/pekko/actor/HotSwapSpec.scala (:27-134)
//   - actor-tests/src/test/scala/org/apache/pekko/actor/ActorLifeCycleSpec.scala (:142-163)
//
// Design memo: docs/design/issue-1539-hot-swap-qnt.md.
module hot_swap {
  pure val InitBehavior: int = 0
  pure val SwappedBehaviors: Set[int] = Set(1, 2, 3, 4)
  pure val AllBehaviors: Set[int] = Set(0, 1, 2, 3, 4)
  pure val MaxStackDepth: int = 6
  pure val MaxOpsPerReceive: int = 4

  pure val AllActionNames: Set[str] = Set(
    "ctor_become_replace",
    "ctor_become_push",
    "finish_ctor",
    "begin_receive",
    "become_replace",
    "become_push",
    "unbecome",
    "finish_receive",
    "restart",
    "resume",
    "stop"
  )

  // ActorCell.scala:451 — head of the list is the top of the behavior stack.
  var stack: List[int]
  // Lifecycle phase: "Constructing" | "Idle" | "Receiving" | "Stopped"
  var phase: str
  // Incarnation counter incremented on each restart (FaultHandling.scala:286).
  var incarnation: int
  // Behavior dispatched at entry to receiveMessage (ActorCell.scala:609), or -1.
  var activeFrame: int
  // Last behavior dispatched to receiveMessage, or -1 before first message.
  var lastDispatched: int
  // Number of become/unbecome operations executed in the current receive turn.
  var opsInReceive: int
  // Ghost state for relational transition invariants.
  var lastOp: str
  var preOpStack: List[int]
  var lastBecomeTarget: int
  var seenActions: Set[str]

  // ActorCell.scala:621-622:
  //   behaviorStack = behavior :: (if (discardOld && behaviorStack.nonEmpty) behaviorStack.tail else behaviorStack)
  pure def applyBecome(s: List[int], b: int, discardOld: bool, bug: str): List[int] =
    if (bug == "discard_drops_all" and discardOld)
      List(b)
    else if (bug == "push_replaces_top" and not(discardOld) and s.length() > 0)
      List(b).concat(s.tail())
    else if (discardOld and s.length() > 0)
      List(b).concat(s.tail())
    else
      List(b).concat(s)

  // ActorCell.scala:629-634:
  //   if (original.isEmpty || original.tail.isEmpty) actor.receive :: emptyBehaviorStack
  //   else original.tail
  pure def applyUnbecome(s: List[int], bug: str): List[int] =
    if (bug == "unbecome_empties" and s.length() <= 1)
      List()
    else if (s.length() <= 1)
      List(InitBehavior)
    else
      s.tail()

  // ActorCell.scala:651:
  //   behaviorStack = if (behaviorStack.isEmpty) instance.receive :: behaviorStack else behaviorStack
  pure def applyFinishConstruct(s: List[int], bug: str): List[int] =
    if (bug == "ctor_always_pushes_init")
      List(InitBehavior).concat(s)
    else if (s.length() == 0)
      List(InitBehavior)
    else
      s

  action init: bool = all {
    stack' = List(),
    phase' = "Constructing",
    incarnation' = 0,
    activeFrame' = -1,
    lastDispatched' = -1,
    opsInReceive' = 0,
    lastOp' = "init",
    preOpStack' = List(),
    lastBecomeTarget' = -1,
    seenActions' = Set(),
  }

  // Constructor calls context.become(b, discardOld) (ActorCell.scala:644-646, HotSwapSpec.scala:27-69).
  action ctorBecomeWith(bug: str, b: int, discardOld: bool): bool = {
    val opName = if (discardOld) "ctor_become_replace" else "ctor_become_push"
    all {
      phase == "Constructing",
      SwappedBehaviors.contains(b),
      discardOld or stack.length() < MaxStackDepth,
      preOpStack' = stack,
      stack' = applyBecome(stack, b, discardOld, bug),
      phase' = "Constructing",
      incarnation' = incarnation,
      activeFrame' = -1,
      lastDispatched' = lastDispatched,
      opsInReceive' = 0,
      lastOp' = opName,
      lastBecomeTarget' = b,
      seenActions' = seenActions.union(Set(opName)),
    }
  }

  // Constructor completes and ActorCell.newActor finalizes behaviorStack (ActorCell.scala:651).
  action finishConstructWith(bug: str): bool = all {
    phase == "Constructing",
    preOpStack' = stack,
    stack' = applyFinishConstruct(stack, bug),
    phase' = "Idle",
    incarnation' = incarnation,
    activeFrame' = -1,
    lastDispatched' = lastDispatched,
    opsInReceive' = 0,
    lastOp' = "finish_ctor",
    lastBecomeTarget' = -1,
    seenActions' = seenActions.union(Set("finish_ctor")),
  }

  // ActorCell.receiveMessage dispatches to behaviorStack.head (ActorCell.scala:609).
  action beginReceiveWith(bug: str): bool = {
    val dispatched = if (bug == "dispatch_uses_init") InitBehavior else stack.head()
    all {
      phase == "Idle",
      stack.length() >= 1,
      preOpStack' = stack,
      stack' = stack,
      phase' = "Receiving",
      incarnation' = incarnation,
      activeFrame' = dispatched,
      lastDispatched' = dispatched,
      opsInReceive' = 0,
      lastOp' = "begin_receive",
      lastBecomeTarget' = -1,
      seenActions' = seenActions.union(Set("begin_receive")),
    }
  }

  // Receive handler calls context.become(b, discardOld) (ActorCell.scala:621-622).
  action becomeInReceiveWith(bug: str, b: int, discardOld: bool): bool = {
    val opName = if (discardOld) "become_replace" else "become_push"
    all {
      phase == "Receiving",
      opsInReceive < MaxOpsPerReceive,
      SwappedBehaviors.contains(b),
      discardOld or stack.length() < MaxStackDepth,
      preOpStack' = stack,
      stack' = applyBecome(stack, b, discardOld, bug),
      phase' = "Receiving",
      incarnation' = incarnation,
      activeFrame' = activeFrame,
      lastDispatched' = lastDispatched,
      opsInReceive' = opsInReceive + 1,
      lastOp' = opName,
      lastBecomeTarget' = b,
      seenActions' = seenActions.union(Set(opName)),
    }
  }

  // Receive handler calls context.unbecome() (ActorCell.scala:629-634).
  action unbecomeInReceiveWith(bug: str): bool = all {
    phase == "Receiving",
    opsInReceive < MaxOpsPerReceive,
    preOpStack' = stack,
    stack' = applyUnbecome(stack, bug),
    phase' = "Receiving",
    incarnation' = incarnation,
    activeFrame' = activeFrame,
    lastDispatched' = lastDispatched,
    opsInReceive' = opsInReceive + 1,
    lastOp' = "unbecome",
    lastBecomeTarget' = -1,
    seenActions' = seenActions.union(Set("unbecome")),
  }

  // Receive handler completes normally; next message will see stack.head().
  action finishReceive: bool = all {
    phase == "Receiving",
    preOpStack' = stack,
    stack' = stack,
    phase' = "Idle",
    incarnation' = incarnation,
    activeFrame' = -1,
    lastDispatched' = lastDispatched,
    opsInReceive' = 0,
    lastOp' = "finish_receive",
    lastBecomeTarget' = -1,
    seenActions' = seenActions.union(Set("finish_receive")),
  }

  // Failure during receive followed by supervisor Restart:
  // FaultHandling.scala:110 (clearActorFields -> behaviorStack = emptyBehaviorStack)
  // followed by FaultHandling.scala:286 (newActor -> Constructing).
  action failAndRestartWith(bug: str): bool = all {
    phase == "Receiving",
    preOpStack' = stack,
    stack' = if (bug == "restart_keeps_stack") stack else List(),
    phase' = "Constructing",
    incarnation' = incarnation + 1,
    activeFrame' = -1,
    lastDispatched' = lastDispatched,
    opsInReceive' = 0,
    lastOp' = "restart",
    lastBecomeTarget' = -1,
    seenActions' = seenActions.union(Set("restart")),
  }

  // Failure during receive followed by supervisor Resume (FaultHandling.scala:136-153):
  // behaviorStack is preserved unchanged.
  action failAndResumeWith(bug: str): bool = all {
    phase == "Receiving",
    preOpStack' = stack,
    stack' = if (bug == "resume_resets_stack") List(InitBehavior) else stack,
    phase' = "Idle",
    incarnation' = incarnation,
    activeFrame' = -1,
    lastDispatched' = lastDispatched,
    opsInReceive' = 0,
    lastOp' = "resume",
    lastBecomeTarget' = -1,
    seenActions' = seenActions.union(Set("resume")),
  }

  action failAndResume: bool = failAndResumeWith("none")

  // Actor stops (FaultHandling.scala:273-274, ActorCell.scala:739):
  // clearActorFields empties behaviorStack.
  action stopActor: bool = all {
    phase == "Idle",
    preOpStack' = stack,
    stack' = List(),
    phase' = "Stopped",
    incarnation' = incarnation,
    activeFrame' = -1,
    lastDispatched' = lastDispatched,
    opsInReceive' = 0,
    lastOp' = "stop",
    lastBecomeTarget' = -1,
    seenActions' = seenActions.union(Set("stop")),
  }

  // One branch of `step`, chosen by the name of its action (`AllActionNames`)
  // and, for a `become`, the behavior it installs. The reachability run calls
  // this, so a branch missing here is missing from `step` too.
  action stepBy(name: str, b: int): bool = any {
    all { name == "ctor_become_replace", ctorBecomeWith("none", b, true) },
    all { name == "ctor_become_push", ctorBecomeWith("none", b, false) },
    all { name == "finish_ctor", finishConstructWith("none") },
    all { name == "begin_receive", beginReceiveWith("none") },
    all { name == "become_replace", becomeInReceiveWith("none", b, true) },
    all { name == "become_push", becomeInReceiveWith("none", b, false) },
    all { name == "unbecome", unbecomeInReceiveWith("none") },
    all { name == "finish_receive", finishReceive },
    all { name == "restart", failAndRestartWith("none") },
    all { name == "resume", failAndResume },
    all { name == "stop", stopActor },
  }

  action step: bool = {
    nondet name = AllActionNames.oneOf()
    nondet b = SwappedBehaviors.oneOf()
    stepBy(name, b)
  }

  // --- Safety Invariants ---

  val liveStackNonEmpty: bool =
    (phase == "Idle" or phase == "Receiving") implies stack.length() >= 1

  val stoppedStackEmpty: bool =
    phase == "Stopped" implies stack.length() == 0

  val validBehaviorsOnStack: bool =
    stack.indices().forall(i => AllBehaviors.contains(stack[i]))

  val activeFrameMatchesPhase: bool =
    (phase == "Receiving" implies AllBehaviors.contains(activeFrame))
      and (phase != "Receiving" implies activeFrame == -1)

  val dispatchMatchesStackHead: bool =
    lastOp == "begin_receive" implies (activeFrame == stack.head() and lastDispatched == stack.head())

  val discardOldPreservesLowerFrames: bool =
    (lastOp == "become_replace" or lastOp == "ctor_become_replace") implies (
      stack.length() >= 1
        and stack.head() == lastBecomeTarget
        and (if (preOpStack.length() > 0) stack.tail() == preOpStack.tail() else stack.tail() == List())
    )

  val pushPreservesAllPreviousFrames: bool =
    (lastOp == "become_push" or lastOp == "ctor_become_push") implies (
      stack.length() == preOpStack.length() + 1
        and stack.head() == lastBecomeTarget
        and stack.tail() == preOpStack
    )

  val unbecomeRevertsToTailOrInit: bool =
    lastOp == "unbecome" implies (
      if (preOpStack.length() <= 1) stack == List(InitBehavior)
      else stack == preOpStack.tail()
    )

  val finishConstructPreservesCtorBecome: bool =
    lastOp == "finish_ctor" implies (
      if (preOpStack.length() == 0) stack == List(InitBehavior)
      else stack == preOpStack
    )

  val restartClearsBehaviorStack: bool =
    lastOp == "restart" implies (phase == "Constructing" and stack == List())

  val resumePreservesBehaviorStack: bool =
    lastOp == "resume" implies (phase == "Idle" and stack == preOpStack)

  val invariant: bool =
    liveStackNonEmpty
      and stoppedStackEmpty
      and validBehaviorsOnStack
      and activeFrameMatchesPhase
      and dispatchMatchesStackHead
      and discardOldPreservesLowerFrames
      and pushPreservesAllPreviousFrames
      and unbecomeRevertsToTailOrInit
      and finishConstructPreservesCtorBecome
      and restartClearsBehaviorStack
      and resumePreservesBehaviorStack

  // --- Positive Scenario Runs (Pekko v2.0.0 HotSwapSpec & ActorLifeCycleSpec) ---

  // HotSwapSpec.scala:27-34: "be able to become in its constructor"
  run becomeInConstructorTest =
    init
      .then(ctorBecomeWith("none", 1, true))
      .then(finishConstructWith("none"))
      .then(beginReceiveWith("none"))
      .expect(lastDispatched == 1 and stack == List(1) and invariant)

  // HotSwapSpec.scala:36-43: "be able to become multiple times in its constructor"
  run becomeMultipleTimesInConstructorTest =
    init
      .then(ctorBecomeWith("none", 1, true))
      .then(ctorBecomeWith("none", 2, true))
      .then(ctorBecomeWith("none", 3, true))
      .then(ctorBecomeWith("none", 4, true))
      .then(finishConstructWith("none"))
      .then(beginReceiveWith("none"))
      .expect(lastDispatched == 4 and stack == List(4) and invariant)

  // HotSwapSpec.scala:45-54: "be able to become with stacking in its constructor"
  run becomeWithStackingInConstructorTest =
    init
      .then(ctorBecomeWith("none", 1, false))
      .then(finishConstructWith("none"))
      .then(beginReceiveWith("none"))
      .expect(lastDispatched == 1)
      .then(unbecomeInReceiveWith("none"))
      .then(finishReceive)
      .then(beginReceiveWith("none"))
      .expect(lastDispatched == InitBehavior and stack == List(InitBehavior) and invariant)

  // HotSwapSpec.scala:56-69: "be able to become, with stacking, multiple times in its constructor"
  run becomeWithStackingMultipleTimesInConstructorTest =
    init
      .then(ctorBecomeWith("none", 1, false))
      .then(ctorBecomeWith("none", 2, false))
      .then(ctorBecomeWith("none", 3, false))
      .then(ctorBecomeWith("none", 4, false))
      .then(finishConstructWith("none"))
      .then(beginReceiveWith("none"))
      .expect(lastDispatched == 4)
      .then(unbecomeInReceiveWith("none"))
      .then(finishReceive)
      .then(beginReceiveWith("none"))
      .expect(lastDispatched == 3)
      .then(unbecomeInReceiveWith("none"))
      .then(finishReceive)
      .then(beginReceiveWith("none"))
      .expect(lastDispatched == 2)
      .then(unbecomeInReceiveWith("none"))
      .then(finishReceive)
      .then(beginReceiveWith("none"))
      .expect(lastDispatched == 1)
      .then(unbecomeInReceiveWith("none"))
      .then(finishReceive)
      .then(beginReceiveWith("none"))
      .expect(lastDispatched == InitBehavior and invariant)

  // HotSwapSpec.scala:71-84: "be able to hotswap its behavior with become(..)"
  run hotswapWithBecomeTest =
    init
      .then(finishConstructWith("none"))
      .then(beginReceiveWith("none"))
      .expect(lastDispatched == InitBehavior)
      .then(becomeInReceiveWith("none", 1, true))
      .then(finishReceive)
      .then(beginReceiveWith("none"))
      .expect(lastDispatched == 1 and stack == List(1) and invariant)

  // HotSwapSpec.scala:86-108: "be able to revert hotswap its behavior with unbecome"
  run revertWithUnbecomeTest =
    init
      .then(finishConstructWith("none"))
      .then(beginReceiveWith("none"))
      .then(becomeInReceiveWith("none", 1, true))
      .then(finishReceive)
      .then(beginReceiveWith("none"))
      .expect(lastDispatched == 1)
      .then(unbecomeInReceiveWith("none"))
      .then(finishReceive)
      .then(beginReceiveWith("none"))
      .expect(lastDispatched == InitBehavior and stack == List(InitBehavior) and invariant)

  // HotSwapSpec.scala:110-133: "revert to initial state on restart"
  run revertToInitialOnRestartTest =
    init
      .then(finishConstructWith("none"))
      .then(beginReceiveWith("none"))
      .then(becomeInReceiveWith("none", 1, true))
      .then(finishReceive)
      .then(beginReceiveWith("none"))
      .expect(lastDispatched == 1)
      .then(failAndRestartWith("none"))
      .then(finishConstructWith("none"))
      .then(beginReceiveWith("none"))
      .expect(lastDispatched == InitBehavior and incarnation == 1 and stack == List(InitBehavior) and invariant)

  // ActorLifeCycleSpec.scala:142-163: "clear the behavior stack upon restart"
  run clearStackedBehaviorOnRestartTest =
    init
      .then(finishConstructWith("none"))
      .then(beginReceiveWith("none"))
      .then(becomeInReceiveWith("none", 1, false))
      .then(finishReceive)
      .then(beginReceiveWith("none"))
      .expect(lastDispatched == 1 and stack == List(1, InitBehavior))
      .then(failAndRestartWith("none"))
      .then(finishConstructWith("none"))
      .then(beginReceiveWith("none"))
      .expect(lastDispatched == InitBehavior and stack == List(InitBehavior) and invariant)

  // Multiple become/unbecome operations within a single receiveMessage turn.
  run multiOpWithinSingleReceiveTest =
    init
      .then(finishConstructWith("none"))
      .then(beginReceiveWith("none"))
      .then(becomeInReceiveWith("none", 1, false))
      .then(becomeInReceiveWith("none", 2, true))
      .expect(stack == List(2, InitBehavior) and invariant)
      .then(becomeInReceiveWith("none", 3, false))
      .then(unbecomeInReceiveWith("none"))
      .expect(stack == List(2, InitBehavior) and activeFrame == InitBehavior and invariant)
      .then(finishReceive)
      .then(beginReceiveWith("none"))
      .expect(lastDispatched == 2 and stack == List(2, InitBehavior) and invariant)

  // ActorCell.scala:622: `become(b, discardOld = true)` drops only the head,
  // so a later `unbecome` reaches the frame that was below it. The frame
  // below is not the initial behavior, which `unbecome` would restore anyway.
  run replaceKeepsLowerFramesTest =
    init
      .then(finishConstructWith("none"))
      .then(beginReceiveWith("none"))
      .then(becomeInReceiveWith("none", 1, false))
      .then(becomeInReceiveWith("none", 2, false))
      .then(finishReceive)
      .then(beginReceiveWith("none"))
      .then(becomeInReceiveWith("none", 3, true))
      .expect(stack == List(3, 1, InitBehavior) and invariant)
      .then(finishReceive)
      .then(beginReceiveWith("none"))
      .then(unbecomeInReceiveWith("none"))
      .then(finishReceive)
      .then(beginReceiveWith("none"))
      .expect(lastDispatched == 1 and stack == List(1, InitBehavior) and invariant)
      .then(finishReceive)

  // FaultHandling.scala:136-153: Resume preserves the behavior stack.
  run resumePreservesStackTest =
    init
      .then(finishConstructWith("none"))
      .then(beginReceiveWith("none"))
      .then(becomeInReceiveWith("none", 1, false))
      .then(finishReceive)
      .then(beginReceiveWith("none"))
      .then(failAndResume)
      .then(beginReceiveWith("none"))
      .expect(lastDispatched == 1 and stack == List(1, InitBehavior) and incarnation == 0 and invariant)

  // Action reachability witness: every branch of `step` fires at least once,
  // taken through `stepBy`. The restart drops both swapped frames (3 and 1),
  // so the next message reaches the initial behavior.
  run allActionsReachableTest =
    init
      .then(stepBy("ctor_become_replace", 1))
      .then(stepBy("ctor_become_push", 2))
      .then(stepBy("finish_ctor", 0))
      .then(stepBy("begin_receive", 0))
      .then(stepBy("become_replace", 3))
      .then(stepBy("become_push", 4))
      .then(stepBy("unbecome", 0))
      .then(stepBy("finish_receive", 0))
      .then(stepBy("begin_receive", 0))
      .then(stepBy("resume", 0))
      .then(stepBy("begin_receive", 0))
      .expect(stack == List(3, 1) and invariant)
      .then(stepBy("restart", 0))
      .then(stepBy("finish_ctor", 0))
      .then(stepBy("begin_receive", 0))
      .expect(lastDispatched == InitBehavior and stack == List(InitBehavior) and invariant)
      .then(stepBy("finish_receive", 0))
      .then(stepBy("stop", 0))
      .expect(seenActions == AllActionNames and invariant)

  // --- Negative Controls (proving invariants are non-vacuous) ---

  run bugDiscardDropsAllTest =
    init
      .then(finishConstructWith("none"))
      .then(beginReceiveWith("none"))
      .then(becomeInReceiveWith("none", 1, false))
      .then(becomeInReceiveWith("discard_drops_all", 2, true))
      .expect(stack == List(2) and not(discardOldPreservesLowerFrames) and not(invariant))

  run bugPushReplacesTopTest =
    init
      .then(finishConstructWith("none"))
      .then(beginReceiveWith("none"))
      .then(becomeInReceiveWith("push_replaces_top", 1, false))
      .expect(stack == List(1) and not(pushPreservesAllPreviousFrames) and not(invariant))

  run bugUnbecomeEmptiesTest =
    init
      .then(finishConstructWith("none"))
      .then(beginReceiveWith("none"))
      .then(unbecomeInReceiveWith("unbecome_empties"))
      .expect(stack == List() and not(liveStackNonEmpty) and not(unbecomeRevertsToTailOrInit) and not(invariant))

  run bugCtorAlwaysPushesInitTest =
    init
      .then(ctorBecomeWith("none", 1, true))
      .then(finishConstructWith("ctor_always_pushes_init"))
      .expect(stack == List(InitBehavior, 1) and not(finishConstructPreservesCtorBecome) and not(invariant))

  run bugRestartKeepsStackTest =
    init
      .then(finishConstructWith("none"))
      .then(beginReceiveWith("none"))
      .then(becomeInReceiveWith("none", 1, false))
      .then(finishReceive)
      .then(beginReceiveWith("none"))
      .then(failAndRestartWith("restart_keeps_stack"))
      .expect(stack == List(1, InitBehavior) and not(restartClearsBehaviorStack) and not(invariant))

  run bugResumeResetsStackTest =
    init
      .then(finishConstructWith("none"))
      .then(beginReceiveWith("none"))
      .then(becomeInReceiveWith("none", 1, false))
      .then(finishReceive)
      .then(beginReceiveWith("none"))
      .then(failAndResumeWith("resume_resets_stack"))
      .expect(stack == List(InitBehavior) and not(resumePreservesBehaviorStack) and not(invariant))

  run bugDispatchUsesInitTest =
    init
      .then(finishConstructWith("none"))
      .then(beginReceiveWith("none"))
      .then(becomeInReceiveWith("none", 1, true))
      .then(finishReceive)
      .then(beginReceiveWith("dispatch_uses_init"))
      .expect(lastDispatched == InitBehavior and not(dispatchMatchesStackHead) and not(invariant))
}
