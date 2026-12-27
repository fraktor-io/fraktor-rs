// SPDX-License-Identifier: Apache-2.0
// spec-kind: boundary
// spec-version: 0.2.0
//
// What the kernel's re-entrant cell promises to the code that uses it: one context is
// inside at a time, at any depth. Whoever is inside borrows the value, many times to read
// it or once to change it, and nobody goes out while a borrow lives (#2871).
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: actor/src/main/scala/org/apache/pekko/util/BoundedBlockingQueue.scala:46-66, actor/src/main/scala/org/apache/pekko/util/LockUtil.scala:21-34
// spec: actor-tests/src/test/scala/org/apache/pekko/util/BoundedBlockingQueueSpec.scala:113-142
// Differences: Pekko's callers reach the value directly while they hold the lock. The
// borrows are what Rust asks for in its place, and Pekko has none.
module reentrant_lock_rules {
  // fraktor-added: how often each context is inside, the live borrows, and whether a
  // promise was broken.
  type Contract = { inside: str -> int, readers: int, writing: bool, isBroken: bool }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/util/BoundedBlockingQueue.scala:46
  pure def fresh(contexts: Set[str]): Contract =
    { inside: contexts.mapBy(_ => 0), readers: 0, writing: false, isBroken: false }

  // fraktor-added: whether a borrow of the value lives.
  pure def isBorrowed(c: Contract): bool = c.writing or c.readers > 0

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/util/BoundedBlockingQueue.scala:52
  pure def enter(c: Contract, who: str, levels: int): Contract = {
    ...c,
    inside: c.inside.set(who, c.inside.get(who) + levels),
    isBroken: c.isBroken or c.inside.keys().exists(other => other != who and c.inside.get(other) > 0),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/util/BoundedBlockingQueue.scala:60-65
  pure def leave(c: Contract, who: str, levels: int): Contract = {
    ...c,
    inside: c.inside.set(who, c.inside.get(who) - levels),
    isBroken: c.isBroken or c.inside.get(who) < levels or (isBorrowed(c) and c.inside.get(who) == levels),
  }

  // fraktor-added: a shared borrow begins.
  pure def read(c: Contract): Contract =
    { ...c, readers: c.readers + 1, isBroken: c.isBroken or c.writing }

  // fraktor-added: an exclusive borrow begins.
  pure def write(c: Contract): Contract =
    { ...c, writing: true, isBroken: c.isBroken or isBorrowed(c) }

  // fraktor-added: a shared borrow ends.
  pure def returnRead(c: Contract): Contract = { ...c, readers: c.readers - 1 }

  // fraktor-added: the exclusive borrow ends.
  pure def returnWrite(c: Contract): Contract = { ...c, writing: false }

  // fraktor-added: an unwind ends every borrow.
  pure def returnAll(c: Contract): Contract = { ...c, readers: 0, writing: false }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/util/LockUtil.scala:24-34
  pure def contractHolds(c: Contract): bool = and {
    not(c.isBroken),
    c.readers >= 0,
    c.writing implies c.readers == 0,
    isBorrowed(c) implies c.inside.keys().exists(who => c.inside.get(who) > 0),
  }
}
