// SPDX-License-Identifier: Apache-2.0
// spec-kind: boundary
// spec-version: 0.2.0
//
// What actor termination and unstarted-actor abort promise about dropping user-holding
// values (`behavior`, `stack`, `props`, `stash`, `failed_message`) relative to parent
// notification and child-name reuse (#2480, approved 2026-12-31).
//
// Several frames of the behaviour stack may panic when they are dropped. Each of them goes, a
// failure catcher reports each, and none keeps the actor from its end or its restart (#3890).
//
// A frame may leave the stack while it runs. It goes when its delivery ends, and that fails the
// actor once, whether the frame itself panics, its drop, or both.
//
// A restart empties the old stack first. No frame of it is left while the actor waits for its
// children, nor while the next instance runs its `post_restart`. A failed start empties its stack
// before the supervisor hears of the failure (#3988).
//
// A host without a failure catcher lets one panic out to its caller, and only once the actor has
// ended, has restarted, or has given its failure to its supervisor. The first panic is the one that
// leaves. A later one stays inside.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: actor/src/main/scala/org/apache/pekko/actor/dungeon/FaultHandling.scala:105-114, actor/src/main/scala/org/apache/pekko/actor/dungeon/FaultHandling.scala:215-245, actor/src/main/scala/org/apache/pekko/actor/dungeon/FaultHandling.scala:247-276, actor/src/main/scala/org/apache/pekko/actor/dungeon/FaultHandling.scala:278-303, actor/src/main/scala/org/apache/pekko/actor/ActorCell.scala:641-666, actor/src/main/scala/org/apache/pekko/actor/ActorCell.scala:737-745
// spec: no counterpart.
// Differences: Rust drops all five user-holding fields right after `post_stop` and before mailbox close or parent notification (`docs/pekko-differences/2480-actor-value-drop-before-parent-notification.yaml`, approved 2026-12-31, #2480).
module actor_value_drop_rules {
  // fraktor-added: stage of termination, restart, or unstarted-actor abort as observed externally.
  type Phase = Ready | DeliveryFailed | StartFailed | WaitingForChildren | PostRestartRuns | PostStopDone | ValuesCleared | ParentNotified | Unwound | Restarted

  // fraktor-added: which panic has left the system for its caller: the drop of the first frame that has gone, the one of a later frame, or a panic of something else.
  type Escape = NoPanic | FirstFrame | LaterFrame | OtherPanic

  // fraktor-added: externally observable teardown state across normal stop, unwind, and abort.
  type Contract = {
    phase: Phase,
    escaped: Escape,
    dropCount: int,
    propsDropped: bool,
    stackDropped: bool,
    stashDropped: bool,
    failedDropped: bool,
    parentNotified: bool,
    nameFree: bool,
    errorPublished: bool,
    droppedBeforeParent: bool,
    droppedBeforeNameFree: bool,
    reportedUnregistered: bool,
    framesDropped: int,
    frameErrors: int,
  }

  // fraktor-added: initial state before termination or abort begins.
  pure val initial: Contract = {
    phase: Ready,
    escaped: NoPanic,
    dropCount: 0,
    propsDropped: false,
    stackDropped: false,
    stashDropped: false,
    failedDropped: false,
    parentNotified: false,
    nameFree: false,
    errorPublished: false,
    droppedBeforeParent: true,
    droppedBeforeNameFree: true,
    reportedUnregistered: false,
    framesDropped: 0,
    frameErrors: 0,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/FaultHandling.scala:254-257
  pure def postStopCompletes(c: Contract): Contract = { ...c, phase: PostStopDone }

  // fraktor-added: all five user-holding fields drop sequentially after `post_stop`.
  pure def valuesDropped(c: Contract, dropPanickedCaught: bool): Contract = {
    ...c,
    phase: ValuesCleared,
    dropCount: c.dropCount + 1,
    propsDropped: true,
    stackDropped: true,
    stashDropped: true,
    failedDropped: true,
    errorPublished: c.errorPublished or dropPanickedCaught,
  }

  // fraktor-added: `count` frames of the behaviour stack have gone, each with a panic. A failure catcher reports each one.
  pure def panickingFramesDropped(c: Contract, count: int, caught: bool): Contract = {
    ...c,
    framesDropped: c.framesDropped + count,
    frameErrors: if (caught) c.frameErrors + count else c.frameErrors,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/FaultHandling.scala:215-245
  pure def deliveryFailed(c: Contract): Contract = { ...c, phase: DeliveryFailed }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/FaultHandling.scala:278-303
  pure def restarted(c: Contract): Contract = {
    ...c,
    phase: Restarted,
    dropCount: c.dropCount + 1,
    stackDropped: true,
    failedDropped: true,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/FaultHandling.scala:105-114
  pure def oldStackCleared(c: Contract, count: int, caught: bool): Contract = {
    ...panickingFramesDropped(c, count, caught),
    phase: WaitingForChildren,
    stackDropped: true,
    failedDropped: true,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/FaultHandling.scala:278-288
  pure def instanceReplaced(c: Contract): Contract = { ...c, phase: PostRestartRuns, dropCount: c.dropCount + 1 }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorCell.scala:661-666
  pure def startFailed(c: Contract, count: int, caught: bool): Contract = {
    ...panickingFramesDropped(c, count, caught),
    phase: StartFailed,
    dropCount: c.dropCount + 1,
    stackDropped: true,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/FaultHandling.scala:171-179
  pure def startedAgain(c: Contract, escaped: Escape): Contract = { ...c, phase: Restarted, escaped: escaped }

  // fraktor-added: an actor that never starts drops its `Props` before its child name is freed. It has none of the other values.
  pure def abortedCellDropped(c: Contract): Contract = { ...c, phase: ValuesCleared, propsDropped: true }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/FaultHandling.scala:263-267
  pure def parentTold(c: Contract, escaped: Escape): Contract = {
    ...c,
    phase: if (escaped == NoPanic) ParentNotified else Unwound,
    escaped: escaped,
    parentNotified: true,
    nameFree: true,
    droppedBeforeParent: c.droppedBeforeParent and c.dropCount == 1 and c.propsDropped and c.stackDropped and c.stashDropped and c.failedDropped,
    droppedBeforeNameFree: c.droppedBeforeNameFree and c.propsDropped,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/Children.scala:321-337
  pure def abortedNameFreed(c: Contract, escaped: Escape): Contract = {
    ...c,
    phase: if (escaped == NoPanic) ParentNotified else Unwound,
    escaped: escaped,
    nameFree: true,
    droppedBeforeNameFree: c.droppedBeforeNameFree and c.propsDropped,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorCell.scala:712-727
  pure def unregisteredReported(c: Contract): Contract = { ...c, reportedUnregistered: true }

  // fraktor-added: mutant helper recording a run that ends before the actor has ended, has restarted, or has failed at its supervisor. Nothing escapes when the process ends.
  pure def unwoundTooEarly(c: Contract, escaped: Escape): Contract = { ...c, phase: Unwound, escaped: escaped }

  // fraktor-added: mutant helper recording a double drop of the actor behavior value.
  pure def doubleDropped(c: Contract): Contract = { ...c, dropCount: c.dropCount + 1 }

  // fraktor-added: mutant helper recording teardown aborting before notifying the parent.
  pure def stoppedWithoutNotifying(c: Contract): Contract = {
    ...c,
    phase: Unwound,
    dropCount: c.dropCount + 1,
    errorPublished: true,
  }

  // fraktor-added: mutant helper recording a second panic that meets the unwind of the first one, among `count` frames.
  pure def abortedByFrames(c: Contract, count: int): Contract = {
    ...c,
    phase: Unwound,
    dropCount: c.dropCount + 1,
    framesDropped: c.framesDropped + count,
  }

  // fraktor-added: the actor behavior value is dropped at most once.
  pure def noDoubleDrop(c: Contract): bool = c.dropCount <= 1

  // fraktor-added: once the parent is notified, all five user-holding fields were already dropped.
  pure def valuesGoneBeforeParent(c: Contract): bool =
    c.parentNotified implies and {
      c.dropCount == 1,
      c.propsDropped,
      c.stackDropped,
      c.stashDropped,
      c.failedDropped,
      c.droppedBeforeParent,
    }

  // fraktor-added: once the child name is reusable, `Props` was already dropped.
  pure def propsGoneBeforeNameFree(c: Contract): bool =
    c.nameFree implies (c.propsDropped and c.droppedBeforeNameFree)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/FaultHandling.scala:254-267
  pure def completedReleasesParent(c: Contract): bool =
    Set(ParentNotified, Unwound).contains(c.phase) implies (c.parentNotified or c.nameFree)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/FaultHandling.scala:278-303
  pure def restartKeepsTheChild(c: Contract): bool =
    c.phase == Restarted implies not(c.parentNotified or c.nameFree or c.propsDropped)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/FaultHandling.scala:215-245
  pure def failedDeliveryKeepsTheInstance(c: Contract): bool =
    c.phase == DeliveryFailed implies (c.dropCount == 0 and not(c.stackDropped or c.parentNotified or c.nameFree))

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/FaultHandling.scala:105-114
  pure def oldStackGoesFirst(c: Contract): bool =
    Set(WaitingForChildren, PostRestartRuns).contains(c.phase) implies (c.stackDropped and c.failedDropped)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorCell.scala:661-666
  pure def failedStartKeepsNoStack(c: Contract): bool = c.phase == StartFailed implies c.stackDropped

  // fraktor-added: no panic reaches the caller before the actor has ended or goes on.
  pure def panicLeavesLast(c: Contract): bool =
    c.escaped != NoPanic implies (c.parentNotified or c.nameFree or c.phase == Restarted)

  // fraktor-added: all promises combined.
  pure def contractHolds(c: Contract): bool = and {
    noDoubleDrop(c),
    valuesGoneBeforeParent(c),
    propsGoneBeforeNameFree(c),
    completedReleasesParent(c),
    restartKeepsTheChild(c),
    failedDeliveryKeepsTheInstance(c),
    oldStackGoesFirst(c),
    failedStartKeepsNoStack(c),
    panicLeavesLast(c),
  }
}
