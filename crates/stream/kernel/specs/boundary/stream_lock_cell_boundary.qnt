// SPDX-License-Identifier: Apache-2.0
// spec-kind: boundary
// spec-version: 0.2.0
//
// What the caller of a stream `LockCell` is promised (`crates/stream/kernel/specs/impl/stream_lock_cell_impl.qnt`).
//
// - Two sections never run at the same time.
// - A section that has ended leaves the lock free for the next one, whether it returned or unwound.
// - A caller waits only for a lock that was found held.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: actor/src/main/scala/org/apache/pekko/actor/RepointableActorRef.scala:319-323, actor/src/main/scala/org/apache/pekko/actor/RepointableActorRef.scala:211-214
// spec: no counterpart.
// Differences: Pekko calls `ReentrantLock.lock` at once. `RawLock::lock` may put its caller to sleep, so the cell asks
// without waiting first. That changes no result of a section.
module stream_lock_cell_rules {
  // fraktor-added: two callers are enough for one that is inside and one that waits.
  pure val CONTEXTS: Set[str] = Set("A", "B")

  // fraktor-added: who is inside, and one flag for each promise, so that the last state still shows a broken one.
  type Contract = { isInside: str -> bool, hasOverlap: bool, isLockKept: bool, hasNeedlessWait: bool }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/RepointableActorRef.scala:211-214
  pure val initial: Contract =
    { isInside: CONTEXTS.mapBy(_ => false), hasOverlap: false, isLockKept: false, hasNeedlessWait: false }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/RepointableActorRef.scala:319-322
  pure def enters(c: Contract, context: str): Contract = {
    ...c,
    isInside: c.isInside.set(context, true),
    hasOverlap: c.hasOverlap or CONTEXTS.exists(other => c.isInside.get(other)),
  }

  // The section has ended. `isLetGo` says whether the lock went with it.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/RepointableActorRef.scala:322-323
  pure def leaves(c: Contract, context: str, isLetGo: bool): Contract =
    { ...c, isInside: c.isInside.set(context, false), isLockKept: c.isLockKept or not(isLetGo) }

  // fraktor-added: the caller goes to the call of the lock that may put it to sleep.
  pure def waits(c: Contract, isHeld: bool): Contract =
    { ...c, hasNeedlessWait: c.hasNeedlessWait or not(isHeld) }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/RepointableActorRef.scala:319-323
  pure def contractHolds(c: Contract): bool = and {
    not(c.hasOverlap),
    not(c.isLockKept),
    not(c.hasNeedlessWait),
  }
}
