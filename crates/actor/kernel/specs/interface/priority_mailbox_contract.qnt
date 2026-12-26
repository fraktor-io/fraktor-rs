// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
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
  // Fixed-domain maps 1..MAX_ID stored as flat integer fields so Apalache encodes
  // the queue, priorities, and output positions without List or Set arena growth.
  type SlotMap = { s1: int, s2: int, s3: int, s4: int, s5: int }

  pure val CAP = 3
  pure val MAX_ID = 5
  pure val PRIORITIES = Set(0, 1, 2)
  pure val DRAIN_LIMITS = Set(1, 2)

  pure val ABSENT = 0
  pure val IN_QUEUE = 1
  pure val DEQUEUED = 2
  pure val DRAINED_TO = 3
  pure val DEAD_LETTER = 4

  pure val ZERO_SLOTS: SlotMap = { s1: 0, s2: 0, s3: 0, s4: 0, s5: 0 }
  pure val UNSET_PRIOS: SlotMap = { s1: -1, s2: -1, s3: -1, s4: -1, s5: -1 }

  var bounded: bool
  var stable: bool
  var closed: bool
  var nextId: int
  var loc: SlotMap
  var prios: SlotMap
  var outPos: SlotMap
  var lastDrainMoved: int
  var lastDrainWokePutters: bool
  var priorityViolation: bool
  var stabilityViolation: bool
  var drainOrderViolation: bool
  var cleanUpOrderViolation: bool

  pure def slotOf(m: SlotMap, id: int): int =
    if (id == 1) m.s1 else if (id == 2) m.s2 else if (id == 3) m.s3 else if (id == 4) m.s4 else m.s5

  pure def setSlot(m: SlotMap, id: int, v: int): SlotMap = {
    s1: if (id == 1) v else m.s1, s2: if (id == 2) v else m.s2, s3: if (id == 3) v else m.s3,
    s4: if (id == 4) v else m.s4, s5: if (id == 5) v else m.s5,
  }

  pure def countLoc(m: SlotMap, target: int): int =
    (if (m.s1 == target) 1 else 0) + (if (m.s2 == target) 1 else 0) + (if (m.s3 == target) 1 else 0)
      + (if (m.s4 == target) 1 else 0) + (if (m.s5 == target) 1 else 0)

  pure def firstQueuedId(m: SlotMap): int =
    if (m.s1 == IN_QUEUE) 1 else if (m.s2 == IN_QUEUE) 2 else if (m.s3 == IN_QUEUE) 3
    else if (m.s4 == IN_QUEUE) 4 else if (m.s5 == IN_QUEUE) 5 else 0

  pure def betterByPrio(a: int, b: int, ps: SlotMap): int =
    if (a == 0) b else if (b == 0) a else if (slotOf(ps, b) < slotOf(ps, a)) b else a

  pure def betterByPrioLifo(a: int, b: int, ps: SlotMap): int =
    if (a == 0) b else if (b == 0) a else if (slotOf(ps, b) <= slotOf(ps, a)) b else a

  pure def pickBestId(m: SlotMap, ps: SlotMap): int = {
    val c1 = if (m.s1 == IN_QUEUE) 1 else 0
    val c2 = betterByPrio(c1, if (m.s2 == IN_QUEUE) 2 else 0, ps)
    val c3 = betterByPrio(c2, if (m.s3 == IN_QUEUE) 3 else 0, ps)
    val c4 = betterByPrio(c3, if (m.s4 == IN_QUEUE) 4 else 0, ps)
    betterByPrio(c4, if (m.s5 == IN_QUEUE) 5 else 0, ps)
  }

  pure def pickLifoSamePrioId(m: SlotMap, ps: SlotMap): int = {
    val c1 = if (m.s1 == IN_QUEUE) 1 else 0
    val c2 = betterByPrioLifo(c1, if (m.s2 == IN_QUEUE) 2 else 0, ps)
    val c3 = betterByPrioLifo(c2, if (m.s3 == IN_QUEUE) 3 else 0, ps)
    val c4 = betterByPrioLifo(c3, if (m.s4 == IN_QUEUE) 4 else 0, ps)
    betterByPrioLifo(c4, if (m.s5 == IN_QUEUE) 5 else 0, ps)
  }

  pure def pickDequeueId(m: SlotMap, ps: SlotMap): int = pickBestId(m, ps)

  pure def strictlyHigherCount(m: SlotMap, ps: SlotMap, id: int): int = {
    val p = slotOf(ps, id)
    (if (m.s1 == IN_QUEUE and ps.s1 < p) 1 else 0) + (if (m.s2 == IN_QUEUE and ps.s2 < p) 1 else 0)
      + (if (m.s3 == IN_QUEUE and ps.s3 < p) 1 else 0) + (if (m.s4 == IN_QUEUE and ps.s4 < p) 1 else 0)
      + (if (m.s5 == IN_QUEUE and ps.s5 < p) 1 else 0)
  }

  pure def earlierSamePrioCount(m: SlotMap, ps: SlotMap, id: int): int = {
    val p = slotOf(ps, id)
    (if (m.s1 == IN_QUEUE and 1 < id and ps.s1 == p) 1 else 0)
      + (if (m.s2 == IN_QUEUE and 2 < id and ps.s2 == p) 1 else 0)
      + (if (m.s3 == IN_QUEUE and 3 < id and ps.s3 == p) 1 else 0)
      + (if (m.s4 == IN_QUEUE and 4 < id and ps.s4 == p) 1 else 0)
      + (if (m.s5 == IN_QUEUE and 5 < id and ps.s5 == p) 1 else 0)
  }

  pure def prioRank(m: SlotMap, ps: SlotMap, id: int): int =
    strictlyHigherCount(m, ps, id) + earlierSamePrioCount(m, ps, id)

  pure def fifoRank(m: SlotMap, id: int): int =
    (if (m.s1 == IN_QUEUE and 1 < id) 1 else 0) + (if (m.s2 == IN_QUEUE and 2 < id) 1 else 0)
      + (if (m.s3 == IN_QUEUE and 3 < id) 1 else 0) + (if (m.s4 == IN_QUEUE and 4 < id) 1 else 0)
      + (if (m.s5 == IN_QUEUE and 5 < id) 1 else 0)

  pure def drainRank(m: SlotMap, ps: SlotMap, id: int): int = prioRank(m, ps, id)

  pure def cleanRank(m: SlotMap, ps: SlotMap, id: int): int = prioRank(m, ps, id)

  action initWith(isBounded: bool, isStable: bool): bool = all {
    bounded' = isBounded, stable' = isStable, closed' = false, nextId' = 1,
    loc' = ZERO_SLOTS, prios' = UNSET_PRIOS, outPos' = ZERO_SLOTS,
    lastDrainMoved' = 0, lastDrainWokePutters' = false,
    priorityViolation' = false, stabilityViolation' = false,
    drainOrderViolation' = false, cleanUpOrderViolation' = false,
  }

  action init = {
    nondet isBounded = Set(false, true).oneOf()
    nondet isStable = Set(false, true).oneOf()
    initWith(isBounded, isStable)
  }

  action enqueue(prio: int): bool = {
    val accept = not(closed) and (not(bounded) or countLoc(loc, IN_QUEUE) < CAP)
    val deadBase = countLoc(loc, DEAD_LETTER)
    all {
      nextId <= MAX_ID,
      bounded' = bounded, stable' = stable, closed' = closed, nextId' = nextId + 1,
      prios' = setSlot(prios, nextId, prio),
      loc' = setSlot(loc, nextId, if (accept) IN_QUEUE else DEAD_LETTER),
      outPos' = if (accept) outPos else setSlot(outPos, nextId, deadBase + 1),
      lastDrainMoved' = 0, lastDrainWokePutters' = false,
      priorityViolation' = priorityViolation, stabilityViolation' = stabilityViolation,
      drainOrderViolation' = drainOrderViolation, cleanUpOrderViolation' = cleanUpOrderViolation,
    }
  }

  action dequeueWith(picked: int): bool = {
    val brokePrio = strictlyHigherCount(loc, prios, picked) > 0
    val brokeStable = stable and earlierSamePrioCount(loc, prios, picked) > 0
    val deqBase = countLoc(loc, DEQUEUED)
    all {
      picked != 0,
      bounded' = bounded, stable' = stable, closed' = closed, nextId' = nextId, prios' = prios,
      loc' = setSlot(loc, picked, DEQUEUED),
      outPos' = setSlot(outPos, picked, deqBase + 1),
      lastDrainMoved' = 0, lastDrainWokePutters' = false,
      priorityViolation' = (priorityViolation or brokePrio),
      stabilityViolation' = (stabilityViolation or brokeStable),
      drainOrderViolation' = drainOrderViolation, cleanUpOrderViolation' = cleanUpOrderViolation,
    }
  }

  action dequeue = {
    val picked = pickDequeueId(loc, prios)
    val brokePrio = strictlyHigherCount(loc, prios, picked) > 0
    val brokeStable = stable and earlierSamePrioCount(loc, prios, picked) > 0
    val deqBase = countLoc(loc, DEQUEUED)
    all {
      picked != 0,
      bounded' = bounded, stable' = stable, closed' = closed, nextId' = nextId, prios' = prios,
      loc' = setSlot(loc, picked, DEQUEUED),
      outPos' = setSlot(outPos, picked, deqBase + 1),
      lastDrainMoved' = 0, lastDrainWokePutters' = false,
      priorityViolation' = (priorityViolation or brokePrio),
      stabilityViolation' = (stabilityViolation or brokeStable),
      drainOrderViolation' = drainOrderViolation, cleanUpOrderViolation' = cleanUpOrderViolation,
    }
  }

  action drainTo(limit: int): bool = {
    val r1 = drainRank(loc, prios, 1)
    val r2 = drainRank(loc, prios, 2)
    val r3 = drainRank(loc, prios, 3)
    val r4 = drainRank(loc, prios, 4)
    val r5 = drainRank(loc, prios, 5)
    val m1 = loc.s1 == IN_QUEUE and r1 < limit
    val m2 = loc.s2 == IN_QUEUE and r2 < limit
    val m3 = loc.s3 == IN_QUEUE and r3 < limit
    val m4 = loc.s4 == IN_QUEUE and r4 < limit
    val m5 = loc.s5 == IN_QUEUE and r5 < limit
    val movedCount =
      (if (m1) 1 else 0) + (if (m2) 1 else 0) + (if (m3) 1 else 0) + (if (m4) 1 else 0) + (if (m5) 1 else 0)
    val drainBase = countLoc(loc, DRAINED_TO)
    val broke =
      (m1 and r1 != prioRank(loc, prios, 1)) or (m2 and r2 != prioRank(loc, prios, 2))
        or (m3 and r3 != prioRank(loc, prios, 3)) or (m4 and r4 != prioRank(loc, prios, 4))
        or (m5 and r5 != prioRank(loc, prios, 5))
    all {
      bounded, not(closed), limit >= 0, firstQueuedId(loc) != 0,
      bounded' = bounded, stable' = stable, closed' = closed, nextId' = nextId, prios' = prios,
      loc' = {
        s1: if (m1) DRAINED_TO else loc.s1, s2: if (m2) DRAINED_TO else loc.s2,
        s3: if (m3) DRAINED_TO else loc.s3, s4: if (m4) DRAINED_TO else loc.s4,
        s5: if (m5) DRAINED_TO else loc.s5,
      },
      outPos' = {
        s1: if (m1) drainBase + 1 + r1 else outPos.s1, s2: if (m2) drainBase + 1 + r2 else outPos.s2,
        s3: if (m3) drainBase + 1 + r3 else outPos.s3, s4: if (m4) drainBase + 1 + r4 else outPos.s4,
        s5: if (m5) drainBase + 1 + r5 else outPos.s5,
      },
      lastDrainMoved' = movedCount, lastDrainWokePutters' = movedCount > 0,
      priorityViolation' = priorityViolation, stabilityViolation' = stabilityViolation,
      drainOrderViolation' = (drainOrderViolation or broke), cleanUpOrderViolation' = cleanUpOrderViolation,
    }
  }

  action closeAndCleanUp = {
    val r1 = cleanRank(loc, prios, 1)
    val r2 = cleanRank(loc, prios, 2)
    val r3 = cleanRank(loc, prios, 3)
    val r4 = cleanRank(loc, prios, 4)
    val r5 = cleanRank(loc, prios, 5)
    val deadBase = countLoc(loc, DEAD_LETTER)
    val broke =
      (loc.s1 == IN_QUEUE and r1 != prioRank(loc, prios, 1))
        or (loc.s2 == IN_QUEUE and r2 != prioRank(loc, prios, 2))
        or (loc.s3 == IN_QUEUE and r3 != prioRank(loc, prios, 3))
        or (loc.s4 == IN_QUEUE and r4 != prioRank(loc, prios, 4))
        or (loc.s5 == IN_QUEUE and r5 != prioRank(loc, prios, 5))
    all {
      not(closed),
      bounded' = bounded, stable' = stable, closed' = true, nextId' = nextId, prios' = prios,
      loc' = {
        s1: if (loc.s1 == IN_QUEUE) DEAD_LETTER else loc.s1,
        s2: if (loc.s2 == IN_QUEUE) DEAD_LETTER else loc.s2,
        s3: if (loc.s3 == IN_QUEUE) DEAD_LETTER else loc.s3,
        s4: if (loc.s4 == IN_QUEUE) DEAD_LETTER else loc.s4,
        s5: if (loc.s5 == IN_QUEUE) DEAD_LETTER else loc.s5,
      },
      outPos' = {
        s1: if (loc.s1 == IN_QUEUE) deadBase + 1 + r1 else outPos.s1,
        s2: if (loc.s2 == IN_QUEUE) deadBase + 1 + r2 else outPos.s2,
        s3: if (loc.s3 == IN_QUEUE) deadBase + 1 + r3 else outPos.s3,
        s4: if (loc.s4 == IN_QUEUE) deadBase + 1 + r4 else outPos.s4,
        s5: if (loc.s5 == IN_QUEUE) deadBase + 1 + r5 else outPos.s5,
      },
      lastDrainMoved' = 0, lastDrainWokePutters' = false,
      priorityViolation' = priorityViolation, stabilityViolation' = stabilityViolation,
      drainOrderViolation' = drainOrderViolation, cleanUpOrderViolation' = (cleanUpOrderViolation or broke),
    }
  }

  action step = any {
    { nondet prio = PRIORITIES.oneOf() enqueue(prio) },
    dequeue,
    { nondet limit = DRAIN_LIMITS.oneOf() drainTo(limit) },
    closeAndCleanUp,
  }

  val withinCapacity = bounded implies countLoc(loc, IN_QUEUE) <= CAP
  val closedHoldsNothing = closed implies countLoc(loc, IN_QUEUE) == 0
  val noLossOrDuplication = countLoc(loc, ABSENT) == MAX_ID - (nextId - 1)
  val priorityRespected = not(priorityViolation)
  val stabilityRespected = not(stabilityViolation)
  val drainToRespectsOrder = not(drainOrderViolation)
  val cleanUpRespectsOrder = not(cleanUpOrderViolation)
  val drainToWakesPutters = (lastDrainMoved > 0) implies lastDrainWokePutters

  val invariant = all {
    withinCapacity, closedHoldsNothing, noLossOrDuplication, priorityRespected,
    stabilityRespected, drainToRespectsOrder, cleanUpRespectsOrder, drainToWakesPutters,
  }

  // SCN-MBX-032: UnboundedPriorityMailbox orders distinct priorities lowest-rank first.
  run unboundedPriorityOrderTest =
    initWith(false, false)
      .then(enqueue(3)).then(enqueue(1)).then(enqueue(2)).then(enqueue(0))
      .then(dequeue).then(dequeue).then(dequeue).then(dequeue)
      .expect(
        invariant
          and loc == { s1: DEQUEUED, s2: DEQUEUED, s3: DEQUEUED, s4: DEQUEUED, s5: ABSENT }
          and outPos == { s1: 4, s2: 2, s3: 3, s4: 1, s5: 0 }
          and countLoc(loc, DEAD_LETTER) == 0
      )

  // SCN-MBX-032: BoundedPriorityMailbox orders by priority and routes overflow to dead letters.
  run boundedPriorityOrderTest =
    initWith(true, false)
      .then(enqueue(3)).then(enqueue(1)).then(enqueue(2)).then(enqueue(0))
      .then(dequeue).then(dequeue).then(dequeue).then(enqueue(0)).then(dequeue)
      .expect(
        invariant
          and loc == { s1: DEQUEUED, s2: DEQUEUED, s3: DEQUEUED, s4: DEAD_LETTER, s5: DEQUEUED }
          and outPos == { s1: 3, s2: 1, s3: 2, s4: 1, s5: 4 }
          and countLoc(loc, DEAD_LETTER) == 1
      )

  // SCN-MBX-033: UnboundedStablePriorityMailbox preserves FIFO within equal priority.
  run unboundedStablePriorityOrderTest =
    initWith(false, true)
      .then(enqueue(2)).then(enqueue(1)).then(enqueue(2)).then(enqueue(1)).then(enqueue(0))
      .then(dequeue).then(dequeue).then(dequeue).then(dequeue).then(dequeue)
      .expect(
        invariant
          and loc == { s1: DEQUEUED, s2: DEQUEUED, s3: DEQUEUED, s4: DEQUEUED, s5: DEQUEUED }
          and outPos == { s1: 4, s2: 2, s3: 5, s4: 3, s5: 1 }
          and countLoc(loc, DEAD_LETTER) == 0
      )

  // SCN-MBX-033: BoundedStablePriorityMailbox preserves FIFO within equal priority and bounds capacity.
  run boundedStablePriorityOrderTest =
    initWith(true, true)
      .then(enqueue(2)).then(enqueue(1)).then(enqueue(1)).then(enqueue(1))
      .then(dequeue).then(dequeue).then(enqueue(2)).then(dequeue).then(dequeue)
      .expect(
        invariant
          and loc == { s1: DEQUEUED, s2: DEQUEUED, s3: DEQUEUED, s4: DEAD_LETTER, s5: DEQUEUED }
          and outPos == { s1: 3, s2: 1, s3: 2, s4: 1, s5: 4 }
          and countLoc(loc, DEAD_LETTER) == 1
      )

  // SCN-MBX-034: BoundedBlockingQueue.drainTo on a priority backing queue drains in priority + FIFO order.
  run boundedPriorityDrainToTest =
    initWith(true, true)
      .then(enqueue(3)).then(enqueue(1)).then(enqueue(1)).then(drainTo(2)).then(drainTo(2))
      .expect(
        invariant
          and loc == { s1: DRAINED_TO, s2: DRAINED_TO, s3: DRAINED_TO, s4: ABSENT, s5: ABSENT }
          and outPos == { s1: 3, s2: 1, s3: 2, s4: 0, s5: 0 }
          and lastDrainMoved == 1 and lastDrainWokePutters
      )

  // SCN-MBX-035: cleanUp on a priority mailbox drains remaining normal messages to dead letters in priority order.
  run priorityCleanUpOrderTest =
    initWith(false, true)
      .then(enqueue(3)).then(enqueue(1)).then(enqueue(2)).then(enqueue(1))
      .then(closeAndCleanUp).then(enqueue(0))
      .expect(
        invariant and closed
          and loc == { s1: DEAD_LETTER, s2: DEAD_LETTER, s3: DEAD_LETTER, s4: DEAD_LETTER, s5: DEAD_LETTER }
          and outPos == { s1: 4, s2: 1, s3: 3, s4: 2, s5: 5 }
          and countLoc(loc, DEAD_LETTER) == 5
      )

  // Negative-control actions (excluded from `step`) mirroring the 5 fixture mutants.
  action bugDequeueFifo = dequeueWith(firstQueuedId(loc))
  action bugDequeueLifoSamePrio = dequeueWith(pickLifoSamePrioId(loc, prios))

  action bugEnqueuePastCap(prio: int): bool = all {
    nextId <= MAX_ID,
    bounded' = bounded, stable' = stable, closed' = closed, nextId' = nextId + 1,
    prios' = setSlot(prios, nextId, prio), loc' = setSlot(loc, nextId, IN_QUEUE), outPos' = outPos,
    lastDrainMoved' = 0, lastDrainWokePutters' = false,
    priorityViolation' = priorityViolation, stabilityViolation' = stabilityViolation,
    drainOrderViolation' = drainOrderViolation, cleanUpOrderViolation' = cleanUpOrderViolation,
  }

  action bugDrainToFifo(limit: int): bool = {
    val r1 = fifoRank(loc, 1)
    val r2 = fifoRank(loc, 2)
    val r3 = fifoRank(loc, 3)
    val r4 = fifoRank(loc, 4)
    val r5 = fifoRank(loc, 5)
    val m1 = loc.s1 == IN_QUEUE and r1 < limit
    val m2 = loc.s2 == IN_QUEUE and r2 < limit
    val m3 = loc.s3 == IN_QUEUE and r3 < limit
    val m4 = loc.s4 == IN_QUEUE and r4 < limit
    val m5 = loc.s5 == IN_QUEUE and r5 < limit
    val movedCount =
      (if (m1) 1 else 0) + (if (m2) 1 else 0) + (if (m3) 1 else 0) + (if (m4) 1 else 0) + (if (m5) 1 else 0)
    val drainBase = countLoc(loc, DRAINED_TO)
    val broke =
      (m1 and r1 != prioRank(loc, prios, 1)) or (m2 and r2 != prioRank(loc, prios, 2))
        or (m3 and r3 != prioRank(loc, prios, 3)) or (m4 and r4 != prioRank(loc, prios, 4))
        or (m5 and r5 != prioRank(loc, prios, 5))
    all {
      bounded, not(closed),
      bounded' = bounded, stable' = stable, closed' = closed, nextId' = nextId, prios' = prios,
      loc' = {
        s1: if (m1) DRAINED_TO else loc.s1, s2: if (m2) DRAINED_TO else loc.s2,
        s3: if (m3) DRAINED_TO else loc.s3, s4: if (m4) DRAINED_TO else loc.s4,
        s5: if (m5) DRAINED_TO else loc.s5,
      },
      outPos' = {
        s1: if (m1) drainBase + 1 + r1 else outPos.s1, s2: if (m2) drainBase + 1 + r2 else outPos.s2,
        s3: if (m3) drainBase + 1 + r3 else outPos.s3, s4: if (m4) drainBase + 1 + r4 else outPos.s4,
        s5: if (m5) drainBase + 1 + r5 else outPos.s5,
      },
      lastDrainMoved' = movedCount, lastDrainWokePutters' = movedCount > 0,
      priorityViolation' = priorityViolation, stabilityViolation' = stabilityViolation,
      drainOrderViolation' = (drainOrderViolation or broke), cleanUpOrderViolation' = cleanUpOrderViolation,
    }
  }

  action bugCloseCleanUpFifo = {
    val r1 = fifoRank(loc, 1)
    val r2 = fifoRank(loc, 2)
    val r3 = fifoRank(loc, 3)
    val r4 = fifoRank(loc, 4)
    val r5 = fifoRank(loc, 5)
    val deadBase = countLoc(loc, DEAD_LETTER)
    val broke =
      (loc.s1 == IN_QUEUE and r1 != prioRank(loc, prios, 1))
        or (loc.s2 == IN_QUEUE and r2 != prioRank(loc, prios, 2))
        or (loc.s3 == IN_QUEUE and r3 != prioRank(loc, prios, 3))
        or (loc.s4 == IN_QUEUE and r4 != prioRank(loc, prios, 4))
        or (loc.s5 == IN_QUEUE and r5 != prioRank(loc, prios, 5))
    all {
      not(closed),
      bounded' = bounded, stable' = stable, closed' = true, nextId' = nextId, prios' = prios,
      loc' = {
        s1: if (loc.s1 == IN_QUEUE) DEAD_LETTER else loc.s1,
        s2: if (loc.s2 == IN_QUEUE) DEAD_LETTER else loc.s2,
        s3: if (loc.s3 == IN_QUEUE) DEAD_LETTER else loc.s3,
        s4: if (loc.s4 == IN_QUEUE) DEAD_LETTER else loc.s4,
        s5: if (loc.s5 == IN_QUEUE) DEAD_LETTER else loc.s5,
      },
      outPos' = {
        s1: if (loc.s1 == IN_QUEUE) deadBase + 1 + r1 else outPos.s1,
        s2: if (loc.s2 == IN_QUEUE) deadBase + 1 + r2 else outPos.s2,
        s3: if (loc.s3 == IN_QUEUE) deadBase + 1 + r3 else outPos.s3,
        s4: if (loc.s4 == IN_QUEUE) deadBase + 1 + r4 else outPos.s4,
        s5: if (loc.s5 == IN_QUEUE) deadBase + 1 + r5 else outPos.s5,
      },
      lastDrainMoved' = 0, lastDrainWokePutters' = false,
      priorityViolation' = priorityViolation, stabilityViolation' = stabilityViolation,
      drainOrderViolation' = drainOrderViolation, cleanUpOrderViolation' = (cleanUpOrderViolation or broke),
    }
  }

  run bugFifoInsteadOfPriorityTest =
    initWith(false, false).then(enqueue(3)).then(enqueue(1)).then(bugDequeueFifo).expect(not(priorityRespected))

  run bugLifoSamePriorityTest =
    initWith(false, true).then(enqueue(1)).then(enqueue(1)).then(bugDequeueLifoSamePrio).expect(not(stabilityRespected))

  run bugBoundedExceedsCapacityTest =
    initWith(true, false).then(enqueue(3)).then(enqueue(1)).then(enqueue(2))
      .then(bugEnqueuePastCap(0)).expect(not(withinCapacity))

  run bugDrainToFifoOrderTest =
    initWith(true, true).then(enqueue(3)).then(enqueue(1)).then(enqueue(1))
      .then(bugDrainToFifo(2)).expect(not(drainToRespectsOrder))

  run bugCleanUpFifoOrderTest =
    initWith(false, true).then(enqueue(3)).then(enqueue(1)).then(bugCloseCleanUpFifo).expect(not(cleanUpRespectsOrder))
}
