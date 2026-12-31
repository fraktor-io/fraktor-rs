// SPDX-License-Identifier: Apache-2.0
// spec-kind: boundary
// spec-version: 0.2.0
//
// What actor termination and unstarted-actor abort promise about dropping user-holding
// values (`behavior`, `stack`, `props`, `stash`, `failed_message`) relative to parent
// notification and child-name reuse (#2480, approved 2026-12-31).
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: actor/src/main/scala/org/apache/pekko/actor/dungeon/FaultHandling.scala:247-276, actor/src/main/scala/org/apache/pekko/actor/ActorCell.scala:737-745
// spec: no counterpart.
// Differences: Rust drops all five user-holding fields right after `post_stop` and before mailbox close or parent notification (`docs/pekko-differences/2480-actor-value-drop-before-parent-notification.yaml`, approved 2026-12-31, #2480).
module actor_value_drop_rules {
  // fraktor-added: stage of termination or unstarted-actor abort as observed externally.
  type Phase = Ready | PostStopDone | ValuesCleared | ParentNotified | Unwound

  // fraktor-added: externally observable teardown state across normal stop, unwind, and abort.
  type Contract = {
    phase: Phase,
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
  }

  // fraktor-added: initial state before termination or abort begins.
  pure val initial: Contract = {
    phase: Ready,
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

  // fraktor-added: an actor that never starts drops its `Props` before its child name is freed. It has none of the other values.
  pure def abortedCellDropped(c: Contract): Contract = { ...c, phase: ValuesCleared, propsDropped: true }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/FaultHandling.scala:263-267
  pure def parentTold(c: Contract, unwound: bool): Contract = {
    ...c,
    phase: if (unwound) Unwound else ParentNotified,
    parentNotified: true,
    nameFree: true,
    droppedBeforeParent: c.droppedBeforeParent and c.dropCount == 1 and c.propsDropped and c.stackDropped and c.stashDropped and c.failedDropped,
    droppedBeforeNameFree: c.droppedBeforeNameFree and c.propsDropped,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/Children.scala:321-337
  pure def abortedNameFreed(c: Contract, unwound: bool): Contract = {
    ...c,
    phase: if (unwound) Unwound else ParentNotified,
    nameFree: true,
    droppedBeforeNameFree: c.droppedBeforeNameFree and c.propsDropped,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorCell.scala:712-727
  pure def unregisteredReported(c: Contract): Contract = { ...c, reportedUnregistered: true }

  // fraktor-added: mutant helper recording an abort that unwinds before it frees the name.
  pure def unwoundWithTheName(c: Contract): Contract = { ...c, phase: Unwound }

  // fraktor-added: mutant helper recording a double drop of the actor behavior value.
  pure def doubleDropped(c: Contract): Contract = { ...c, dropCount: c.dropCount + 1 }

  // fraktor-added: mutant helper recording teardown aborting before notifying the parent.
  pure def stoppedWithoutNotifying(c: Contract): Contract = {
    ...c,
    phase: Unwound,
    dropCount: c.dropCount + 1,
    errorPublished: true,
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

  // fraktor-added: all promises combined.
  pure def contractHolds(c: Contract): bool = and {
    noDoubleDrop(c),
    valuesGoneBeforeParent(c),
    propsGoneBeforeNameFree(c),
    completedReleasesParent(c),
  }
}
