// spec-kind: interface
// Pekko v2.0.0: dispatch/Mailbox.scala (ControlAwareMessageQueueSemantics L897-916,
// UnboundedControlAwareMailbox L934-951, BoundedControlAwareMailbox L957-1055) and
// actor-tests/src/test/scala/org/apache/pekko/actor/ActorMailboxSpec.scala (L292-316).
// Models ControlMessage priority dequeue, intra-kind FIFO ordering, and shared
// bounded capacity overflow to dead letters.
module control_aware_mailbox {
  type MsgKind = Control | Normal
  type DequeueResult = NoMsg | Got({ kind: MsgKind, id: int })
  type Action = Init | EnqueueControl | EnqueueNormal | Dequeue
  // Fixed-domain map 1..MAX_ID -> {ABSENT, IN_CONTROL, IN_NORMAL}, stored as
  // flat integer fields so Apalache encodes both queues without List or Set
  // arena growth.
  type QueueMap = { p1: int, p2: int, p3: int, p4: int, p5: int }

  pure val CAP = 3
  pure val MAX_ID = 5

  pure val ABSENT = 0
  pure val IN_CONTROL = 1
  pure val IN_NORMAL = 2

  pure val EMPTY_QUEUES: QueueMap = {
    p1: ABSENT,
    p2: ABSENT,
    p3: ABSENT,
    p4: ABSENT,
    p5: ABSENT,
  }

  var bounded: bool
  // Message ids increase in send order, so the oldest message in each queue is
  // the smallest id mapped to IN_CONTROL or IN_NORMAL. Queue sizes are derived
  // directly from `queues` so counters cannot drift from slot occupancy.
  var queues: QueueMap
  var nextId: int
  // What left the queue, kept small for Apalache: how many messages were
  // dequeued, the number of the last control and normal message dequeued, and
  // whether a kind ever left out of its order.
  var dequeuedCount: int
  var lastControlOut: int
  var lastNormalOut: int
  var controlFifoBroken: bool
  var normalFifoBroken: bool
  // How many messages went to the dead letters.
  var deadCount: int
  var hadControlBeforeDequeue: bool
  var lastDequeued: DequeueResult
  var lastOverflowed: bool
  var lastAction: Action

  pure def hasSlot(q: QueueMap, target: int): bool =
    q.p1 == target or q.p2 == target or q.p3 == target or q.p4 == target or q.p5 == target

  pure def countSlot(q: QueueMap, target: int): int =
    (if (q.p1 == target) 1 else 0)
      + (if (q.p2 == target) 1 else 0)
      + (if (q.p3 == target) 1 else 0)
      + (if (q.p4 == target) 1 else 0)
      + (if (q.p5 == target) 1 else 0)

  pure def totalQueued(q: QueueMap): int =
    (if (q.p1 != ABSENT) 1 else 0)
      + (if (q.p2 != ABSENT) 1 else 0)
      + (if (q.p3 != ABSENT) 1 else 0)
      + (if (q.p4 != ABSENT) 1 else 0)
      + (if (q.p5 != ABSENT) 1 else 0)

  pure def queueOf(q: QueueMap, id: int): int =
    if (id == 1) q.p1
    else if (id == 2) q.p2
    else if (id == 3) q.p3
    else if (id == 4) q.p4
    else q.p5

  pure def setQueue(q: QueueMap, id: int, slot: int): QueueMap = {
    p1: if (id == 1) slot else q.p1,
    p2: if (id == 2) slot else q.p2,
    p3: if (id == 3) slot else q.p3,
    p4: if (id == 4) slot else q.p4,
    p5: if (id == 5) slot else q.p5,
  }

  pure def minId(q: QueueMap, target: int): int =
    if (q.p1 == target) 1
    else if (q.p2 == target) 2
    else if (q.p3 == target) 3
    else if (q.p4 == target) 4
    else 5

  pure def maxId(q: QueueMap, target: int): int =
    if (q.p5 == target) 5
    else if (q.p4 == target) 4
    else if (q.p3 == target) 3
    else if (q.p2 == target) 2
    else 1

  action init = all {
    bounded' = true,
    queues' = EMPTY_QUEUES,
    nextId' = 1,
    dequeuedCount' = 0,
    lastControlOut' = 0,
    lastNormalOut' = 0,
    controlFifoBroken' = false,
    normalFifoBroken' = false,
    deadCount' = 0,
    hadControlBeforeDequeue' = false,
    lastDequeued' = NoMsg,
    lastOverflowed' = false,
    lastAction' = Init,
  }

  action initUnbounded = all {
    bounded' = false,
    queues' = EMPTY_QUEUES,
    nextId' = 1,
    dequeuedCount' = 0,
    lastControlOut' = 0,
    lastNormalOut' = 0,
    controlFifoBroken' = false,
    normalFifoBroken' = false,
    deadCount' = 0,
    hadControlBeforeDequeue' = false,
    lastDequeued' = NoMsg,
    lastOverflowed' = false,
    lastAction' = Init,
  }

  // What left the queue stays as it was.
  action keepOut = all {
    dequeuedCount' = dequeuedCount,
    lastControlOut' = lastControlOut,
    lastNormalOut' = lastNormalOut,
    controlFifoBroken' = controlFifoBroken,
    normalFifoBroken' = normalFifoBroken,
  }

  // One control message leaves the queue.
  action takeOutControl(id: int): bool = all {
    dequeuedCount' = dequeuedCount + 1,
    lastControlOut' = id,
    lastNormalOut' = lastNormalOut,
    controlFifoBroken' = (controlFifoBroken or (id <= lastControlOut)),
    normalFifoBroken' = normalFifoBroken,
    lastDequeued' = Got({ kind: Control, id: id }),
  }

  // One normal message leaves the queue.
  action takeOutNormal(id: int): bool = all {
    dequeuedCount' = dequeuedCount + 1,
    lastControlOut' = lastControlOut,
    lastNormalOut' = id,
    controlFifoBroken' = controlFifoBroken,
    normalFifoBroken' = (normalFifoBroken or (id <= lastNormalOut)),
    lastDequeued' = Got({ kind: Normal, id: id }),
  }

  action enqueueControl = {
    val accept = not(bounded) or totalQueued(queues) < CAP
    all {
      nextId <= MAX_ID,
      bounded' = bounded,
      nextId' = nextId + 1,
      keepOut,
      hadControlBeforeDequeue' = false,
      lastDequeued' = NoMsg,
      lastAction' = EnqueueControl,
      queues' = if (accept) setQueue(queues, nextId, IN_CONTROL) else queues,
      deadCount' = if (accept) deadCount else deadCount + 1,
      lastOverflowed' = not(accept),
    }
  }

  action enqueueNormal = {
    val accept = not(bounded) or totalQueued(queues) < CAP
    all {
      nextId <= MAX_ID,
      bounded' = bounded,
      nextId' = nextId + 1,
      keepOut,
      hadControlBeforeDequeue' = false,
      lastDequeued' = NoMsg,
      lastAction' = EnqueueNormal,
      queues' = if (accept) setQueue(queues, nextId, IN_NORMAL) else queues,
      deadCount' = if (accept) deadCount else deadCount + 1,
      lastOverflowed' = not(accept),
    }
  }

  action dequeue = all {
    bounded' = bounded,
    nextId' = nextId,
    deadCount' = deadCount,
    hadControlBeforeDequeue' = hasSlot(queues, IN_CONTROL),
    lastOverflowed' = false,
    lastAction' = Dequeue,
    if (hasSlot(queues, IN_CONTROL)) {
      val id = minId(queues, IN_CONTROL)
      all {
        queues' = setQueue(queues, id, ABSENT),
        takeOutControl(id),
      }
    } else if (hasSlot(queues, IN_NORMAL)) {
      val id = minId(queues, IN_NORMAL)
      all {
        queues' = setQueue(queues, id, ABSENT),
        takeOutNormal(id),
      }
    } else all {
      queues' = queues,
      keepOut,
      lastDequeued' = NoMsg,
    },
  }

  // Defect 1: pops normalQueue before controlQueue.
  action dequeueBugNormalFirst = {
    val id = minId(queues, IN_NORMAL)
    all {
      hasSlot(queues, IN_NORMAL),
      bounded' = bounded,
      nextId' = nextId,
      deadCount' = deadCount,
      hadControlBeforeDequeue' = hasSlot(queues, IN_CONTROL),
      queues' = setQueue(queues, id, ABSENT),
      takeOutNormal(id),
      lastOverflowed' = false,
      lastAction' = Dequeue,
    }
  }

  // Defect 2: ignores bounded capacity on enqueueControl.
  action enqueueControlBugExceedsCapacity = all {
    nextId <= MAX_ID,
    bounded' = bounded,
    nextId' = nextId + 1,
    queues' = setQueue(queues, nextId, IN_CONTROL),
    keepOut,
    deadCount' = deadCount,
    hadControlBeforeDequeue' = false,
    lastDequeued' = NoMsg,
    lastOverflowed' = false,
    lastAction' = EnqueueControl,
  }

  // Defect 4: a control message goes in with the number of the message sent
  // just before it, which the full queue refused, so that number is in two
  // places (the queue and the dead letters) and the new one in none, while
  // the counts still add up.
  action enqueueControlBugReusesRejectedId = all {
    nextId <= MAX_ID,
    deadCount > 0,
    not(bounded) or totalQueued(queues) < CAP,
    bounded' = bounded,
    nextId' = nextId + 1,
    queues' = setQueue(queues, nextId - 1, IN_CONTROL),
    keepOut,
    deadCount' = deadCount,
    hadControlBeforeDequeue' = false,
    lastDequeued' = NoMsg,
    lastOverflowed' = false,
    lastAction' = EnqueueControl,
  }

  // Defect 3: pops controlQueue in LIFO order instead of FIFO.
  action dequeueBugControlLifo = {
    val id = maxId(queues, IN_CONTROL)
    all {
      countSlot(queues, IN_CONTROL) >= 2,
      bounded' = bounded,
      nextId' = nextId,
      deadCount' = deadCount,
      hadControlBeforeDequeue' = true,
      queues' = setQueue(queues, id, ABSENT),
      takeOutControl(id),
      lastOverflowed' = false,
      lastAction' = Dequeue,
    }
  }

  action step = any {
    enqueueControl,
    enqueueNormal,
    dequeue,
  }

  val sizeWithinCapacity =
    bounded implies totalQueued(queues) <= CAP

  val controlPriorityRespected =
    (lastAction == Dequeue and hadControlBeforeDequeue) implies match lastDequeued {
      | Got(m) => m.kind == Control
      | NoMsg => false
    }

  val controlFifoPreserved = not(controlFifoBroken)

  val normalFifoPreserved = not(normalFifoBroken)

  // Every message sent is in exactly one place: a queue, dequeued, or the
  // dead letters. Because `queues` maps each id to at most one queue
  // (IN_CONTROL or IN_NORMAL) and `totalQueued` counts occupied slots directly,
  // the two queues are disjoint, duplicate-free, and cannot drift from counts.
  val noMessageLostOrDuplicated =
    (queues.p1 != ABSENT implies 1 < nextId)
      and (queues.p2 != ABSENT implies 2 < nextId)
      and (queues.p3 != ABSENT implies 3 < nextId)
      and (queues.p4 != ABSENT implies 4 < nextId)
      and (queues.p5 != ABSENT implies 5 < nextId)
      and totalQueued(queues) + dequeuedCount + deadCount == nextId - 1

  val enqueuedOwnNumber =
    (lastAction == EnqueueControl and not(lastOverflowed) implies
      queueOf(queues, nextId - 1) == IN_CONTROL)
      and (lastAction == EnqueueNormal and not(lastOverflowed) implies
        queueOf(queues, nextId - 1) == IN_NORMAL)

  val invariant =
    sizeWithinCapacity
      and enqueuedOwnNumber
      and controlPriorityRespected
      and controlFifoPreserved
      and normalFifoPreserved
      and noMessageLostOrDuplicated

  // Action reachability witnesses.
  val enqueuedControl = lastAction == EnqueueControl
  val enqueuedNormal = lastAction == EnqueueNormal
  val dequeuedMsg = lastAction == Dequeue and lastDequeued != NoMsg
  val overflowedToDeadLetters = lastOverflowed

  run priorityAndFifoTest = init
    .then(enqueueNormal)
    .then(enqueueNormal)
    .then(enqueueControl)
    .expect(totalQueued(queues) == 3 and invariant)
    .then(dequeue)
    .expect(lastDequeued == Got({ kind: Control, id: 3 }) and invariant)
    .then(dequeue)
    .expect(lastDequeued == Got({ kind: Normal, id: 1 }) and invariant)
    .then(dequeue)
    .expect(lastDequeued == Got({ kind: Normal, id: 2 }) and invariant)
    .then(dequeue)
    .expect(lastDequeued == NoMsg and invariant)

  // Two control messages around a normal one: control messages leave first,
  // in the order they came (Mailbox.scala:897-916, one FIFO per kind).
  run controlFifoTest = init
    .then(enqueueControl)
    .then(enqueueNormal)
    .then(enqueueControl)
    .then(dequeue)
    .expect(lastDequeued == Got({ kind: Control, id: 1 }) and invariant)
    .then(dequeue)
    .expect(lastDequeued == Got({ kind: Control, id: 3 }) and invariant)
    .then(dequeue)
    .expect(lastDequeued == Got({ kind: Normal, id: 2 }) and invariant)

  run boundedOverflowToDeadLettersTest = init
    .then(enqueueNormal)
    .then(enqueueControl)
    .then(enqueueNormal)
    .then(enqueueControl)
    .expect(lastOverflowed and deadCount == 1 and invariant)
    .then(dequeue)
    .expect(lastDequeued == Got({ kind: Control, id: 2 }) and invariant)
    .then(enqueueControl)
    .expect(not(lastOverflowed) and invariant)
    .then(dequeue)
    .expect(lastDequeued == Got({ kind: Control, id: 5 }) and invariant)

  run unboundedAcceptsPastCapTest = initUnbounded
    .then(enqueueNormal)
    .then(enqueueNormal)
    .then(enqueueNormal)
    .then(enqueueControl)
    .expect(not(lastOverflowed) and totalQueued(queues) == 4 and invariant)
    .then(dequeue)
    .expect(lastDequeued == Got({ kind: Control, id: 4 }) and invariant)

  run bugNormalBeforeControlTest = init
    .then(enqueueNormal)
    .then(enqueueControl)
    .then(dequeueBugNormalFirst)
    .expect(not(controlPriorityRespected) and not(invariant))

  run bugExceedsCapacityTest = init
    .then(enqueueNormal)
    .then(enqueueNormal)
    .then(enqueueNormal)
    .then(enqueueControlBugExceedsCapacity)
    .expect(not(sizeWithinCapacity) and not(invariant))

  run bugControlLifoTest = init
    .then(enqueueControl)
    .then(enqueueControl)
    .then(dequeueBugControlLifo)
    .then(dequeue)
    .expect(not(controlFifoPreserved) and not(invariant))

  run bugReusesRejectedIdTest = init
    .then(enqueueNormal)
    .then(enqueueNormal)
    .then(enqueueNormal)
    .then(enqueueControl)
    .expect(lastOverflowed)
    .then(dequeue)
    .then(enqueueControlBugReusesRejectedId)
    .expect(totalQueued(queues) + dequeuedCount + deadCount == nextId - 1
      and not(enqueuedOwnNumber) and not(invariant))
}
