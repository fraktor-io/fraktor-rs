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


// bounded_blocking_queue_iterator: what the iterator's `remove` of Pekko
// v2.0.0's BoundedBlockingQueue removes (#1953):
//   - actor/src/main/scala/org/apache/pekko/util/BoundedBlockingQueue.scala
//       (:244-280 iterator; :265-276 `remove` looks for the element that is
//        `eq` to the one `next` returned, and removes the first such)
//
// An element is a value held by an object. Two objects may hold equal
// values; one object may be taken out and put in again, which is a new
// insert of the same object. `remove` removes the same object (`eq`), not
// the same insert and not an equal value.
//
// Design memo: docs/design/issue-1385-bounded-blocking-queue-and-priority-mailboxes.md (§9).
module bounded_blocking_queue_iterator {
  pure val Capacity: int = 2
  pure val MaxObjects: int = 4

  type Element = { value: int, object: int, insert: int }

  var queue: List[Element]
  // The element `next` returned last, as the iterator remembers it; the
  // object -1 when there is none to remove.
  var returned: Element
  // The elements taken out, the last taken last.
  var taken: List[Element]
  var nextObject: int
  var nextInsert: int
  var lastAction: str
  // Ghosts for the invariant of a step.
  var preQueue: List[Element]
  var preReturned: Element

  pure val NoElement: Element = { value: -1, object: -1, insert: -1 }

  // The defects the negative controls take.
  pure def matches(e: Element, target: Element, bug: str): bool =
    if (bug == "by_insert_only") e.insert == target.insert
    else if (bug == "by_value") e.value == target.value
    else e.object == target.object

  pure def removeFirst(l: List[Element], target: Element, bug: str): List[Element] =
    l.foldl({ found: false, out: List() }, (acc, e) =>
      if (not(acc.found) and matches(e, target, bug)) { ...acc, found: true }
      else { ...acc, out: acc.out.append(e) }
    ).out

  action become(q: List[Element], r: Element, t: List[Element], objects: int, inserts: int, name: str): bool = all {
    queue' = q,
    returned' = r,
    taken' = t,
    nextObject' = objects,
    nextInsert' = inserts,
    lastAction' = name,
    preQueue' = queue,
    preReturned' = returned,
  }

  action init: bool = all {
    queue' = List(),
    returned' = NoElement,
    taken' = List(),
    nextObject' = 0,
    nextInsert' = 0,
    lastAction' = "init",
    preQueue' = List(),
    preReturned' = NoElement,
  }

  // `put` of a new object holding a value of its own.
  action putNew: bool = all {
    queue.length() < Capacity,
    nextObject < MaxObjects,
    val e = { value: nextObject, object: nextObject, insert: nextInsert }
    become(queue.append(e), returned, taken, nextObject + 1, nextInsert + 1, "putNew"),
  }

  // `iterator()` and its first `next()`: the iterator returns the head.
  action iterateHead: bool = all {
    queue.length() > 0,
    become(queue, queue.head(), taken, nextObject, nextInsert, "iterateHead"),
  }

  // `poll()`: the head is taken out.
  action pollHead: bool = all {
    queue.length() > 0,
    become(queue.tail(), returned, taken.append(queue.head()), nextObject, nextInsert, "pollHead"),
  }

  // `put` of the object taken out last: the same object, a new insert.
  action reinsertTaken: bool = all {
    queue.length() < Capacity,
    taken.length() > 0,
    val last = taken[taken.length() - 1]
    val e = { ...last, insert: nextInsert }
    become(queue.append(e), returned, taken.slice(0, taken.length() - 1), nextObject, nextInsert + 1, "reinsertTaken"),
  }

  // `put` of a new object holding a value equal to the one taken out last.
  action putEqualCopy: bool = all {
    queue.length() < Capacity,
    taken.length() > 0,
    nextObject < MaxObjects,
    val e = { value: taken[taken.length() - 1].value, object: nextObject, insert: nextInsert }
    become(queue.append(e), returned, taken, nextObject + 1, nextInsert + 1, "putEqualCopy"),
  }

  // The iterator's `remove()` (:265-276): removes the first element that is
  // the object `next` returned, if the queue holds one.
  action iteratorRemoveWith(bug: str): bool = all {
    returned.object >= 0,
    become(removeFirst(queue, returned, bug), NoElement, taken, nextObject, nextInsert, "iteratorRemove"),
  }

  action iteratorRemove: bool = iteratorRemoveWith("none")

  action step: bool = any {
    putNew,
    iterateHead,
    pollHead,
    reinsertTaken,
    putEqualCopy,
    iteratorRemove,
  }

  // --- Invariants ---

  val bounded: bool = queue.length() <= Capacity

  // `remove` removed the first element that is the object `next` returned,
  // and nothing else.
  val removeTakesTheSameObject: bool =
    lastAction == "iteratorRemove" implies queue == removeFirst(preQueue, preReturned, "none")

  val invariant: bool = bounded and removeTakesTheSameObject

  // --- Runs ---

  // The object `next` returned is still in the queue.
  run removeWhileHeldTest =
    init
      .then(putNew)
      .then(putNew)
      .then(iterateHead)
      .then(iteratorRemove)
      .expect(queue == List({ value: 1, object: 1, insert: 1 }) and invariant)

  // The object `next` returned is taken out and put in again: Pekko's `eq`
  // finds it and removes it.
  run reinsertedSameObjectIsRemovedTest =
    init
      .then(putNew)
      .then(iterateHead)
      .then(pollHead)
      .then(reinsertTaken)
      .then(iteratorRemove)
      .expect(queue == List() and invariant)

  // An equal value held by another object is not the object returned.
  run equalOtherObjectStaysTest =
    init
      .then(putNew)
      .then(iterateHead)
      .then(pollHead)
      .then(putEqualCopy)
      .then(iteratorRemove)
      .expect(queue == List({ value: 0, object: 1, insert: 1 }) and invariant)

  // --- Negative controls (the invariant is not vacuous) ---

  run bugByInsertOnlyTest =
    init
      .then(putNew)
      .then(iterateHead)
      .then(pollHead)
      .then(reinsertTaken)
      .then(iteratorRemoveWith("by_insert_only"))
      .expect(queue.length() == 1 and not(removeTakesTheSameObject) and not(invariant))

  run bugByValueTest =
    init
      .then(putNew)
      .then(iterateHead)
      .then(pollHead)
      .then(putEqualCopy)
      .then(iteratorRemoveWith("by_value"))
      .expect(queue == List() and not(removeTakesTheSameObject) and not(invariant))
}
