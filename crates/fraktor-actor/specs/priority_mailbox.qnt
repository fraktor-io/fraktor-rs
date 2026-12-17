// SPDX-License-Identifier: Apache-2.0
//
// Priority and stable-priority mailboxes, priority-backed `BoundedBlockingQueue.drainTo`,
// and priority-order `cleanUp` on close (#119).
//
// Pekko v2.0.0:
// - dispatch/Mailbox.scala:542-550, 559-562, 764-769 (cleanUp polls remaining
//   normal messages in comparator order and routes them to dead letters).
// - dispatch/Mailbox.scala:755-846 (UnboundedPriorityMailbox, BoundedPriorityMailbox,
//   UnboundedStablePriorityMailbox, BoundedStablePriorityMailbox).
// - util/BoundedBlockingQueue.scala:191-209 (drainTo repeats backing.poll(),
//   so a priority-backed queue drains in comparator priority order and wakes putters).
// - actor-tests/src/test/scala/org/apache/pekko/dispatch/PriorityDispatcherSpec.scala
// - actor-tests/src/test/scala/org/apache/pekko/dispatch/StablePriorityDispatcherSpec.scala
module priority_mailbox {
  type Entry = { id: int, prio: int }

  pure val CAP = 3
  pure val MAX_ID = 5
  pure val PRIORITIES = Set(0, 1, 2, 3)
  pure val DRAIN_LIMITS = Set(1, 2, 3)

  var bounded: bool
  var stable: bool
  var closed: bool
  var nextId: int
  // Queued entries kept in arrival order so `id` strictly increases along `queued`.
  var queued: List[Entry]
  var dequeued: List[Entry]
  var drainedTo: List[Entry]
  var deadLetters: List[Entry]
  var lastDrainMoved: int
  var lastDrainWokePutters: bool
  var priorityViolation: bool
  var stabilityViolation: bool
  var drainOrderViolation: bool
  var cleanUpOrderViolation: bool

  pure def pickBest(q: List[Entry]): Entry =
    q.foldl(q[0], (best, e) =>
      if (e.prio < best.prio) e else best
    )

  pure def removeId(q: List[Entry], targetId: int): List[Entry] =
    q.select(e => e.id != targetId)

  pure def precedes(a: Entry, b: Entry, isStable: bool): bool =
    a.prio < b.prio or (a.prio == b.prio and (not(isStable) or a.id < b.id))

  pure def isOrdered(xs: List[Entry], isStable: bool): bool =
    xs.indices().forall(i =>
      xs.indices().forall(j =>
        (i < j) implies precedes(xs[i], xs[j], isStable)
      )
    )

  pure def allPrecede(moved: List[Entry], rest: List[Entry], isStable: bool): bool =
    moved.indices().forall(i =>
      rest.indices().forall(j =>
        precedes(moved[i], rest[j], isStable)
      )
    )

  pure def drainUpTo(q: List[Entry], limit: int): { moved: List[Entry], rest: List[Entry] } =
    range(0, MAX_ID).foldl({ moved: [], rest: q }, (acc, _) =>
      if (acc.moved.length() < limit and acc.rest.length() > 0) {
        val best = pickBest(acc.rest)
        { moved: acc.moved.append(best), rest: removeId(acc.rest, best.id) }
      } else {
        acc
      }
    )

  action initWith(isBounded: bool, isStable: bool): bool = all {
    bounded' = isBounded,
    stable' = isStable,
    closed' = false,
    nextId' = 1,
    queued' = [],
    dequeued' = [],
    drainedTo' = [],
    deadLetters' = [],
    lastDrainMoved' = 0,
    lastDrainWokePutters' = false,
    priorityViolation' = false,
    stabilityViolation' = false,
    drainOrderViolation' = false,
    cleanUpOrderViolation' = false,
  }

  action init = {
    nondet isBounded = Set(false, true).oneOf()
    nondet isStable = Set(false, true).oneOf()
    initWith(isBounded, isStable)
  }

  action enqueue(prio: int): bool = {
    val entry: Entry = { id: nextId, prio: prio }
    val accept = not(closed) and (not(bounded) or queued.length() < CAP)
    all {
      nextId <= MAX_ID,
      bounded' = bounded,
      stable' = stable,
      closed' = closed,
      nextId' = nextId + 1,
      queued' = if (accept) queued.append(entry) else queued,
      dequeued' = dequeued,
      drainedTo' = drainedTo,
      deadLetters' = if (accept) deadLetters else deadLetters.append(entry),
      lastDrainMoved' = 0,
      lastDrainWokePutters' = false,
      priorityViolation' = priorityViolation,
      stabilityViolation' = stabilityViolation,
      drainOrderViolation' = drainOrderViolation,
      cleanUpOrderViolation' = cleanUpOrderViolation,
    }
  }

  action dequeue = all {
    bounded' = bounded,
    stable' = stable,
    closed' = closed,
    nextId' = nextId,
    drainedTo' = drainedTo,
    deadLetters' = deadLetters,
    lastDrainMoved' = 0,
    lastDrainWokePutters' = false,
    drainOrderViolation' = drainOrderViolation,
    cleanUpOrderViolation' = cleanUpOrderViolation,
    if (queued.length() > 0) {
      val picked = pickBest(queued)
      val rest = removeId(queued, picked.id)
      val brokePrio = rest.indices().exists(i => rest[i].prio < picked.prio)
      val brokeStable = stable and rest.indices().exists(i =>
        rest[i].prio == picked.prio and rest[i].id < picked.id
      )
      all {
        queued' = rest,
        dequeued' = dequeued.append(picked),
        priorityViolation' = (priorityViolation or brokePrio),
        stabilityViolation' = (stabilityViolation or brokeStable),
      }
    } else {
      all {
        queued' = queued,
        dequeued' = dequeued,
        priorityViolation' = priorityViolation,
        stabilityViolation' = stabilityViolation,
      }
    },
  }

  action drainTo(limit: int): bool = {
    val drained = drainUpTo(queued, limit)
    val movedCount = drained.moved.length()
    val brokeOrder = not(isOrdered(drained.moved, stable)) or not(allPrecede(drained.moved, drained.rest, stable))
    all {
      bounded,
      not(closed),
      limit >= 0,
      bounded' = bounded,
      stable' = stable,
      closed' = closed,
      nextId' = nextId,
      queued' = drained.rest,
      dequeued' = dequeued,
      drainedTo' = drainedTo.concat(drained.moved),
      deadLetters' = deadLetters,
      lastDrainMoved' = movedCount,
      lastDrainWokePutters' = movedCount > 0,
      priorityViolation' = priorityViolation,
      stabilityViolation' = stabilityViolation,
      drainOrderViolation' = (drainOrderViolation or brokeOrder),
      cleanUpOrderViolation' = cleanUpOrderViolation,
    }
  }

  action closeAndCleanUp = {
    val cleaned = drainUpTo(queued, MAX_ID).moved
    val brokeOrder = not(isOrdered(cleaned, stable))
    all {
      not(closed),
      bounded' = bounded,
      stable' = stable,
      closed' = true,
      nextId' = nextId,
      queued' = [],
      dequeued' = dequeued,
      drainedTo' = drainedTo,
      deadLetters' = deadLetters.concat(cleaned),
      lastDrainMoved' = 0,
      lastDrainWokePutters' = false,
      priorityViolation' = priorityViolation,
      stabilityViolation' = stabilityViolation,
      drainOrderViolation' = drainOrderViolation,
      cleanUpOrderViolation' = (cleanUpOrderViolation or brokeOrder),
    }
  }

  action step = any {
    {
      nondet prio = PRIORITIES.oneOf()
      enqueue(prio)
    },
    dequeue,
    {
      nondet limit = DRAIN_LIMITS.oneOf()
      drainTo(limit)
    },
    closeAndCleanUp,
  }

  val allMessages = queued.concat(dequeued).concat(drainedTo).concat(deadLetters)

  val withinCapacity = bounded implies queued.length() <= CAP

  val closedHoldsNothing = closed implies queued.length() == 0

  val noLossOrDuplication =
    allMessages.length() == nextId - 1
      and allMessages.indices().forall(i =>
        allMessages[i].id >= 1
          and allMessages[i].id < nextId
          and allMessages.indices().forall(j => (i != j) implies allMessages[i].id != allMessages[j].id)
      )

  val priorityRespected = not(priorityViolation)

  val stabilityRespected = not(stabilityViolation)

  val drainToRespectsOrder = not(drainOrderViolation)

  val cleanUpRespectsOrder = not(cleanUpOrderViolation)

  val drainToWakesPutters = (lastDrainMoved > 0) implies lastDrainWokePutters

  val invariant = all {
    withinCapacity,
    closedHoldsNothing,
    noLossOrDuplication,
    priorityRespected,
    stabilityRespected,
    drainToRespectsOrder,
    cleanUpRespectsOrder,
    drainToWakesPutters,
  }

  // SCN-MBX-032: UnboundedPriorityMailbox orders distinct priorities lowest-rank first.
  run unboundedPriorityOrderTest =
    initWith(false, false)
      .then(enqueue(3))
      .then(enqueue(1))
      .then(enqueue(2))
      .then(enqueue(0))
      .then(dequeue)
      .then(dequeue)
      .then(dequeue)
      .then(dequeue)
      .expect(
        invariant
          and dequeued == [
            { id: 4, prio: 0 },
            { id: 2, prio: 1 },
            { id: 3, prio: 2 },
            { id: 1, prio: 3 },
          ]
          and deadLetters == []
      )

  // SCN-MBX-032: BoundedPriorityMailbox orders by priority and routes overflow to dead letters.
  run boundedPriorityOrderTest =
    initWith(true, false)
      .then(enqueue(3))
      .then(enqueue(1))
      .then(enqueue(2))
      .then(enqueue(0))
      .then(dequeue)
      .then(dequeue)
      .then(dequeue)
      .then(enqueue(0))
      .then(dequeue)
      .expect(
        invariant
          and dequeued == [
            { id: 2, prio: 1 },
            { id: 3, prio: 2 },
            { id: 1, prio: 3 },
            { id: 5, prio: 0 },
          ]
          and deadLetters == [{ id: 4, prio: 0 }]
      )

  // SCN-MBX-033: UnboundedStablePriorityMailbox preserves FIFO within equal priority.
  run unboundedStablePriorityOrderTest =
    initWith(false, true)
      .then(enqueue(2))
      .then(enqueue(1))
      .then(enqueue(2))
      .then(enqueue(1))
      .then(enqueue(0))
      .then(dequeue)
      .then(dequeue)
      .then(dequeue)
      .then(dequeue)
      .then(dequeue)
      .expect(
        invariant
          and dequeued == [
            { id: 5, prio: 0 },
            { id: 2, prio: 1 },
            { id: 4, prio: 1 },
            { id: 1, prio: 2 },
            { id: 3, prio: 2 },
          ]
          and deadLetters == []
      )

  // SCN-MBX-033: BoundedStablePriorityMailbox preserves FIFO within equal priority and bounds capacity.
  run boundedStablePriorityOrderTest =
    initWith(true, true)
      .then(enqueue(2))
      .then(enqueue(1))
      .then(enqueue(1))
      .then(enqueue(1))
      .then(dequeue)
      .then(dequeue)
      .then(enqueue(2))
      .then(dequeue)
      .then(dequeue)
      .expect(
        invariant
          and dequeued == [
            { id: 2, prio: 1 },
            { id: 3, prio: 1 },
            { id: 1, prio: 2 },
            { id: 5, prio: 2 },
          ]
          and deadLetters == [{ id: 4, prio: 1 }]
      )

  // SCN-MBX-034: BoundedBlockingQueue.drainTo on a priority backing queue drains in priority + FIFO order.
  run boundedPriorityDrainToTest =
    initWith(true, true)
      .then(enqueue(3))
      .then(enqueue(1))
      .then(enqueue(1))
      .then(drainTo(2))
      .then(drainTo(2))
      .expect(
        invariant
          and drainedTo == [
            { id: 2, prio: 1 },
            { id: 3, prio: 1 },
            { id: 1, prio: 3 },
          ]
          and queued == []
          and lastDrainMoved == 1
          and lastDrainWokePutters
      )

  // SCN-MBX-035: cleanUp on a priority mailbox drains remaining normal messages to dead letters in priority order.
  run priorityCleanUpOrderTest =
    initWith(false, true)
      .then(enqueue(3))
      .then(enqueue(1))
      .then(enqueue(2))
      .then(enqueue(1))
      .then(closeAndCleanUp)
      .then(enqueue(0))
      .expect(
        invariant
          and closed
          and queued == []
          and deadLetters == [
            { id: 2, prio: 1 },
            { id: 4, prio: 1 },
            { id: 3, prio: 2 },
            { id: 1, prio: 3 },
            { id: 5, prio: 0 },
          ]
      )

  // Negative-control actions (excluded from `step`) mirroring the 5 fixture mutants.
  action bugDequeueFifo = all {
    bounded' = bounded,
    stable' = stable,
    closed' = closed,
    nextId' = nextId,
    drainedTo' = drainedTo,
    deadLetters' = deadLetters,
    lastDrainMoved' = 0,
    lastDrainWokePutters' = false,
    drainOrderViolation' = drainOrderViolation,
    cleanUpOrderViolation' = cleanUpOrderViolation,
    queued.length() > 0,
    val picked = queued[0]
    val rest = removeId(queued, picked.id)
    val brokePrio = rest.indices().exists(i => rest[i].prio < picked.prio)
    all {
      queued' = rest,
      dequeued' = dequeued.append(picked),
      priorityViolation' = (priorityViolation or brokePrio),
      stabilityViolation' = stabilityViolation,
    },
  }

  action bugDequeueLifoSamePrio = all {
    bounded' = bounded,
    stable' = stable,
    closed' = closed,
    nextId' = nextId,
    drainedTo' = drainedTo,
    deadLetters' = deadLetters,
    lastDrainMoved' = 0,
    lastDrainWokePutters' = false,
    drainOrderViolation' = drainOrderViolation,
    cleanUpOrderViolation' = cleanUpOrderViolation,
    queued.length() > 0,
    val picked = queued.foldl(queued[0], (best, e) => if (e.prio <= best.prio) e else best)
    val rest = removeId(queued, picked.id)
    val brokeStable = stable and rest.indices().exists(i =>
      rest[i].prio == picked.prio and rest[i].id < picked.id
    )
    all {
      queued' = rest,
      dequeued' = dequeued.append(picked),
      priorityViolation' = priorityViolation,
      stabilityViolation' = (stabilityViolation or brokeStable),
    },
  }

  action bugEnqueuePastCap(prio: int): bool = {
    val entry: Entry = { id: nextId, prio: prio }
    all {
      nextId <= MAX_ID,
      bounded' = bounded,
      stable' = stable,
      closed' = closed,
      nextId' = nextId + 1,
      queued' = queued.append(entry),
      dequeued' = dequeued,
      drainedTo' = drainedTo,
      deadLetters' = deadLetters,
      lastDrainMoved' = 0,
      lastDrainWokePutters' = false,
      priorityViolation' = priorityViolation,
      stabilityViolation' = stabilityViolation,
      drainOrderViolation' = drainOrderViolation,
      cleanUpOrderViolation' = cleanUpOrderViolation,
    }
  }

  action bugDrainToFifo(limit: int): bool = {
    val n = if (limit < queued.length()) limit else queued.length()
    val moved = queued.slice(0, n)
    val rest = queued.slice(n, queued.length())
    val brokeOrder = not(isOrdered(moved, stable)) or not(allPrecede(moved, rest, stable))
    all {
      bounded,
      not(closed),
      bounded' = bounded,
      stable' = stable,
      closed' = closed,
      nextId' = nextId,
      queued' = rest,
      dequeued' = dequeued,
      drainedTo' = drainedTo.concat(moved),
      deadLetters' = deadLetters,
      lastDrainMoved' = moved.length(),
      lastDrainWokePutters' = moved.length() > 0,
      priorityViolation' = priorityViolation,
      stabilityViolation' = stabilityViolation,
      drainOrderViolation' = (drainOrderViolation or brokeOrder),
      cleanUpOrderViolation' = cleanUpOrderViolation,
    }
  }

  action bugCloseCleanUpFifo = {
    val brokeOrder = not(isOrdered(queued, stable))
    all {
      not(closed),
      bounded' = bounded,
      stable' = stable,
      closed' = true,
      nextId' = nextId,
      queued' = [],
      dequeued' = dequeued,
      drainedTo' = drainedTo,
      deadLetters' = deadLetters.concat(queued),
      lastDrainMoved' = 0,
      lastDrainWokePutters' = false,
      priorityViolation' = priorityViolation,
      stabilityViolation' = stabilityViolation,
      drainOrderViolation' = drainOrderViolation,
      cleanUpOrderViolation' = (cleanUpOrderViolation or brokeOrder),
    }
  }

  run bugFifoInsteadOfPriorityTest =
    initWith(false, false)
      .then(enqueue(3))
      .then(enqueue(1))
      .then(bugDequeueFifo)
      .expect(not(priorityRespected))

  run bugLifoSamePriorityTest =
    initWith(false, true)
      .then(enqueue(1))
      .then(enqueue(1))
      .then(bugDequeueLifoSamePrio)
      .expect(not(stabilityRespected))

  run bugBoundedExceedsCapacityTest =
    initWith(true, false)
      .then(enqueue(3))
      .then(enqueue(1))
      .then(enqueue(2))
      .then(bugEnqueuePastCap(0))
      .expect(not(withinCapacity))

  run bugDrainToFifoOrderTest =
    initWith(true, true)
      .then(enqueue(3))
      .then(enqueue(1))
      .then(enqueue(1))
      .then(bugDrainToFifo(2))
      .expect(not(drainToRespectsOrder))

  run bugCleanUpFifoOrderTest =
    initWith(false, true)
      .then(enqueue(3))
      .then(enqueue(1))
      .then(bugCloseCleanUpFifo)
      .expect(not(cleanUpRespectsOrder))
}
