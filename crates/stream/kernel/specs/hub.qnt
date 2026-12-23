// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// Clean-room Quint specification of MergeHub / BroadcastHub / PartitionHub
// (Pekko v2.0.0, commit 9fbd2283b1cf701c90a1223bf621942c191db61f).
//
// Sources:
//   - stream/src/main/scala/org/apache/pekko/stream/scaladsl/Hub.scala:201-225  (MergeHub demand per producer)
//   - stream/src/main/scala/org/apache/pekko/stream/scaladsl/Hub.scala:227-362  (MergeHub consumer logic)
//   - stream/src/main/scala/org/apache/pekko/stream/scaladsl/Hub.scala:377-430  (MergeHub producer sink)
//   - stream/src/main/scala/org/apache/pekko/stream/scaladsl/Hub.scala:576-871  (BroadcastHub sink logic)
//   - stream/src/main/scala/org/apache/pekko/stream/scaladsl/Hub.scala:879-992  (BroadcastHub consumer source)
//   - stream/src/main/scala/org/apache/pekko/stream/scaladsl/Hub.scala:1296-1480 (PartitionHub sink logic)
//
// Changed on purpose:
//   - The Wakeup command is left out. It tells a waiting consumer to poll again, and the Rust consumers are
//     polled by their caller.
//
// Not Pekko yet, and a bug in the hubs as well:
//   - A PartitionHub gives every waiting element to the first consumer, never chooses an unknown consumer and
//     starts without a minimum number of consumers (:1212-1236, :1332-1359, :1403-1420). See #2470.
//   - No producer, consumer or hub goes away without cleanup, although postStop covers that (:346-362,
//     :401-404, :813-852, :965-973, :1446-1475, :1552-1555). See #2473.
//   - A BroadcastHub stays open when upstream has finished and no consumer is left (:621, :676-688,
//     :749-754, :801-810). See #2512.
//   - A PartitionHub completes a consumer that registers while the others drain. Pekko attaches it and never
//     completes it, because Completed was queued for the earlier consumers only (:1370-1381, :1403-1430). The
//     model leaves that registration out. See #2474.
//   - A MergeHub producer waits until the hub has processed its registration. In Pekko it sends at once,
//     because Register and the elements share one queue (:229-335, :377-399). See #2545.
//   - After its buffer was full, a BroadcastHub or PartitionHub takes the next element as soon as one place
//     is free. In Pekko the reports of the consumers decide that: the head of a BroadcastHub moves only on
//     Advance, NeedWakeup and UnRegister (:636-652, :676-688, :749-768, :940-961), and a PartitionHub pulls
//     only on TryPull, NeedWakeup, a registration and UnRegister (:1383-1430, :1480-1486). See #2556.
//   - A BroadcastHub has no startAfterNrOfConsumers (:612-618, :671-674). See #2558.
//
// Two producers (MergeHub) and two consumers (BroadcastHub / PartitionHub).
// Offsets are abstract counters bounded for model checking.
//
// Rust-specific abnormal transitions (owner approval 2026-12-10):
//   (1) deferred: a MergeHub Register event or a BroadcastHub registration sits
//       in the shared state before the hub logic has processed it.
//   (2) Drop: when the hub stops, queued registrations and active peers are
//       cancelled or completed; none is left waiting on a dropped hub.
//   (3) re-entry: the consumer callback (Initialize) runs outside the lock that
//       guards the registration list.
module hub {
  pure val MERGE_MAX_TOTAL = 2
  pure val MERGE_PER_PRODUCER = 3
  pure val MERGE_DELIVERED_BOUND = 4
  pure val BROADCAST_BUF = 2
  pure val PARTITION_BUF = 2
  pure val BOUND = 3

  // MergeHub producer: 0 = none, 1 = Register queued, 2 = active,
  //                    3 = cancelled by hub, 4 = finished (deregistered)
  // BroadcastHub consumer: 0 = none, 1 = registration pending, 2 = active,
  //                        3 = completed or failed by hub, 4 = unregistered
  // PartitionHub consumer: 0 = none, 1 = active, 2 = unregistered, 3 = completed or failed by hub
  // PartitionHub pClosed: 0 = open, 1 = upstream finished (consumers drain their queues),
  //                       2 = failed, 3 = stopped after completion
  // The last action, so that a replay can repeat it: `quint test` records no action name.
  // Apalache cannot type a sum type of one variant, so `init` has its own.
  type LastAction = Began({ name: str }) | Taken({ name: str })

  var lastAction: LastAction
  var mp0: int
  var mp1: int
  var mBuf: int
  // The producer of each buffered element, oldest first.
  var mQueue: List[int]
  // Elements the producer may still push, and reads left until the hub signals more demand.
  var mDemand0: int
  var mDemand1: int
  var mUntil0: int
  var mUntil1: int
  var mDelivered: int
  var mDraining: bool
  var mStopped: bool
  var mCompleted: bool
  var mAtDrain0: bool
  var mAtDrain1: bool

  var bc0: int
  var bc1: int
  var bo0: int
  var bo1: int
  var bHead: int
  var bTail: int
  var bUpstreamDone: bool
  var bClosed: int
  var bLockHeld: bool
  var bInCallback: bool

  var pc0: int
  var pc1: int
  var pq0: int
  var pq1: int
  var pPend: int
  var pDropped: int
  var pClosed: int
  var pOutstanding: int

  // Hub.scala:303 — MergeHub total buffer check (0 disables the limit).
  pure def mergeBufferFull(maxTotalBufferSize: int, buffered: int): bool =
    maxTotalBufferSize > 0 and buffered >= maxTotalBufferSize

  // Hub.scala:201 — half of the per-producer buffer, rounded up.
  pure def mergeDemandThreshold(perProducerBufferSize: int): int =
    (perProducerBufferSize / 2) + (perProducerBufferSize % 2)

  // Hub.scala:1296 — PartitionHub demand threshold.
  pure def partitionDemandThreshold(bufferSize: int): int = (bufferSize / 2) + (bufferSize % 2)

  // Hub.scala:1354 — a negative partition index drops the element.
  pure def partitionDrops(index: int): bool = index < 0

  action init: bool = all {
    lastAction' = Began({ name: "init" }),
    mp0' = 0, mp1' = 0, mBuf' = 0, mDelivered' = 0, mQueue' = [],
    mDemand0' = MERGE_PER_PRODUCER, mDemand1' = MERGE_PER_PRODUCER,
    mUntil0' = mergeDemandThreshold(MERGE_PER_PRODUCER), mUntil1' = mergeDemandThreshold(MERGE_PER_PRODUCER),
    mDraining' = false, mStopped' = false, mCompleted' = false,
    mAtDrain0' = false, mAtDrain1' = false,
    bc0' = 0, bc1' = 0, bo0' = 0, bo1' = 0, bHead' = 0, bTail' = 0,
    bUpstreamDone' = false, bClosed' = 0, bLockHeld' = false, bInCallback' = false,
    pc0' = 0, pc1' = 0, pq0' = 0, pq1' = 0, pPend' = 0, pDropped' = 0, pClosed' = 0,
    pOutstanding' = 0,
  }

  action keepDemand: bool = all {
    mDemand0' = mDemand0, mDemand1' = mDemand1, mUntil0' = mUntil0, mUntil1' = mUntil1,
  }

  action keepMerge: bool = all {
    keepDemand, mQueue' = mQueue,
    mp0' = mp0, mp1' = mp1, mBuf' = mBuf, mDelivered' = mDelivered,
    mDraining' = mDraining, mStopped' = mStopped, mCompleted' = mCompleted,
    mAtDrain0' = mAtDrain0, mAtDrain1' = mAtDrain1,
  }

  action keepBroadcast: bool = all {
    bc0' = bc0, bc1' = bc1, bo0' = bo0, bo1' = bo1, bHead' = bHead, bTail' = bTail,
    bUpstreamDone' = bUpstreamDone, bClosed' = bClosed, bLockHeld' = bLockHeld, bInCallback' = bInCallback,
  }

  action keepPartition: bool = all {
    pc0' = pc0, pc1' = pc1, pq0' = pq0, pq1' = pq1,
    pPend' = pPend, pDropped' = pDropped, pClosed' = pClosed, pOutstanding' = pOutstanding,
  }

  // ===== MergeHub =====
  val mergeGateOpen =
    not(mDraining) and not(mStopped) and not(mergeBufferFull(MERGE_MAX_TOTAL, mBuf))

  pure def mergeLiveProducer(p: int): bool = p == 1 or p == 2
  pure def cancelIfLive(p: int): int = if (p == 1 or p == 2) 3 else p

  // Hub.scala:384-398 — preStart enqueues Register only when not draining, not
  // shutting down and the total buffer is not full; otherwise completeStage.
  action mergeProducerStart0: bool = all {
    lastAction' = Taken({ name: "mergeProducerStart0" }),
    mp0 == 0,
    mp0' = if (mergeGateOpen) 1 else 3,
    mp1' = mp1, mBuf' = mBuf, mDelivered' = mDelivered,
    mDraining' = mDraining, mStopped' = mStopped, mCompleted' = mCompleted,
    mAtDrain0' = mAtDrain0, mAtDrain1' = mAtDrain1,
    mQueue' = mQueue, keepDemand, keepBroadcast, keepPartition,
  }

  action mergeProducerStart1: bool = all {
    lastAction' = Taken({ name: "mergeProducerStart1" }),
    mp1 == 0,
    mp0' = mp0, mp1' = if (mergeGateOpen) 1 else 3,
    mBuf' = mBuf, mDelivered' = mDelivered,
    mDraining' = mDraining, mStopped' = mStopped, mCompleted' = mCompleted,
    mAtDrain0' = mAtDrain0, mAtDrain1' = mAtDrain1,
    mQueue' = mQueue, keepDemand, keepBroadcast, keepPartition,
  }

  // Hub.scala:282-284 — the consumer processes a queued Register.
  action mergeProcessRegister: bool = all {
    lastAction' = Taken({ name: "mergeProcessRegister" }),
    not(mStopped), mp0 == 1 or mp1 == 1,
    mp0' = if (mp0 == 1) 2 else mp0,
    mp1' = if (mp0 == 1) mp1 else 2,
    mBuf' = mBuf, mDelivered' = mDelivered,
    mDraining' = mDraining, mStopped' = mStopped, mCompleted' = mCompleted,
    mAtDrain0' = mAtDrain0, mAtDrain1' = mAtDrain1,
    mQueue' = mQueue, keepDemand, keepBroadcast, keepPartition,
  }

  pure def demandAfterRead(demand: int, until: int): int =
    if (until == 1) demand + mergeDemandThreshold(MERGE_PER_PRODUCER) else demand
  pure def untilAfterRead(until: int): int =
    if (until == 1) mergeDemandThreshold(MERGE_PER_PRODUCER) else until - 1

  action mergePushed(id: int): bool = all {
    mp0' = mp0, mp1' = mp1, mBuf' = mBuf + 1, mDelivered' = mDelivered, mQueue' = mQueue.append(id),
    mDraining' = mDraining, mStopped' = mStopped, mCompleted' = mCompleted,
    mAtDrain0' = mAtDrain0, mAtDrain1' = mAtDrain1, mUntil0' = mUntil0, mUntil1' = mUntil1,
    keepBroadcast, keepPartition,
  }

  // Hub.scala:406-414, :306-310 — an admitted producer keeps enqueueing even
  // when the total buffer is full; each element uses one of its own demand.
  action mergeProducerPush0: bool = all {
    lastAction' = Taken({ name: "mergeProducerPush0" }),
    not(mStopped), mp0 == 2, mDemand0 > 0,
    mDemand0' = mDemand0 - 1, mDemand1' = mDemand1,
    mergePushed(0),
  }

  action mergeProducerPush1: bool = all {
    lastAction' = Taken({ name: "mergeProducerPush1" }),
    not(mStopped), mp1 == 2, mDemand1 > 0,
    mDemand0' = mDemand0, mDemand1' = mDemand1 - 1,
    mergePushed(1),
  }

  // Hub.scala:408, :425-428 — without demand the producer does not pull, so its element stays upstream.
  action mergeProducerPushRefused0: bool = all {
    lastAction' = Taken({ name: "mergeProducerPushRefused0" }),
    not(mStopped), mp0 == 2, mDemand0 == 0,
    keepMerge, keepBroadcast, keepPartition,
  }

  // Hub.scala:211-217, :263, :277-280 — onPull polls one element. Every DemandThreshold
  // elements of one producer give that producer DemandThreshold more demand.
  action mergeConsumerPull: bool = all {
    lastAction' = Taken({ name: "mergeConsumerPull" }),
    not(mStopped), mBuf > 0, mDelivered < MERGE_DELIVERED_BOUND,
    mp0' = mp0, mp1' = mp1, mBuf' = mBuf - 1, mDelivered' = mDelivered + 1, mQueue' = mQueue.tail(),
    mDraining' = mDraining, mStopped' = mStopped, mCompleted' = mCompleted,
    mAtDrain0' = mAtDrain0, mAtDrain1' = mAtDrain1,
    mDemand0' = if (mQueue.head() == 0) demandAfterRead(mDemand0, mUntil0) else mDemand0,
    mDemand1' = if (mQueue.head() == 1) demandAfterRead(mDemand1, mUntil1) else mDemand1,
    mUntil0' = if (mQueue.head() == 0) untilAfterRead(mUntil0) else mUntil0,
    mUntil1' = if (mQueue.head() == 1) untilAfterRead(mUntil1) else mUntil1,
    keepBroadcast, keepPartition,
  }

  // Hub.scala:401-404 — producer postStop enqueues Deregister.
  action mergeProducerFinish: bool = all {
    lastAction' = Taken({ name: "mergeProducerFinish" }),
    not(mStopped), mp0 == 2 or mp1 == 2,
    mp0' = if (mp0 == 2) 4 else mp0,
    mp1' = if (mp0 == 2) mp1 else 4,
    mBuf' = mBuf, mDelivered' = mDelivered,
    mDraining' = mDraining, mStopped' = mStopped, mCompleted' = mCompleted,
    mAtDrain0' = mAtDrain0, mAtDrain1' = mAtDrain1,
    mQueue' = mQueue, keepDemand, keepBroadcast, keepPartition,
  }

  // Hub.scala:184-190, :244-251 — drainAndComplete; the producers live at this
  // point are the only ones that may still finish.
  action mergeStartDraining: bool = all {
    lastAction' = Taken({ name: "mergeStartDraining" }),
    not(mStopped), not(mDraining),
    mp0' = mp0, mp1' = mp1, mBuf' = mBuf, mDelivered' = mDelivered,
    mDraining' = true, mStopped' = mStopped, mCompleted' = mCompleted,
    mAtDrain0' = mergeLiveProducer(mp0), mAtDrain1' = mergeLiveProducer(mp1),
    mQueue' = mQueue, keepDemand, keepBroadcast, keepPartition,
  }

  // Hub.scala:257-261 — complete once no producer is registered and the queue is empty.
  action mergeDrainComplete: bool = all {
    lastAction' = Taken({ name: "mergeDrainComplete" }),
    mDraining, not(mStopped), mBuf == 0,
    mp0 != 1, mp0 != 2, mp1 != 1, mp1 != 2,
    mp0' = mp0, mp1' = mp1, mBuf' = mBuf, mDelivered' = mDelivered,
    mDraining' = mDraining, mStopped' = true, mCompleted' = true,
    mAtDrain0' = mAtDrain0, mAtDrain1' = mAtDrain1,
    mQueue' = mQueue, keepDemand, keepBroadcast, keepPartition,
  }

  // Hub.scala:346-362 — postStop sends Cancel to queued Register events and
  // closes every registered producer; buffered elements are discarded.
  action mergeConsumerCancel: bool = all {
    lastAction' = Taken({ name: "mergeConsumerCancel" }),
    not(mStopped),
    mp0' = cancelIfLive(mp0), mp1' = cancelIfLive(mp1), mBuf' = 0, mDelivered' = mDelivered,
    mDraining' = mDraining, mStopped' = true, mCompleted' = mCompleted,
    mAtDrain0' = mAtDrain0, mAtDrain1' = mAtDrain1,
    mQueue' = [], keepDemand, keepBroadcast, keepPartition,
  }

  // ===== BroadcastHub =====
  pure def minActive(c0: int, o0: int, c1: int, o1: int, dflt: int): int =
    if (c0 == 2 and c1 == 2) (if (o0 <= o1) o0 else o1)
    else if (c0 == 2) o0
    else if (c1 == 2) o1
    else dflt

  pure def completeIfLive(c: int): int = if (c == 1 or c == 2) 3 else c

  // Hub.scala:917-927 — register CASes the consumer into Open.registrations
  // (under the lock); a closed hub completes or fails the consumer at once.
  action broadcastRegister0: bool = all {
    lastAction' = Taken({ name: "broadcastRegister0" }),
    bc0 == 0, not(bLockHeld), not(bInCallback),
    bc0' = if (bClosed == 0) 1 else 3, bc1' = bc1, bo0' = bo0, bo1' = bo1,
    bHead' = bHead, bTail' = bTail, bUpstreamDone' = bUpstreamDone, bClosed' = bClosed,
    bLockHeld' = (bClosed == 0), bInCallback' = bInCallback,
    keepMerge, keepPartition,
  }

  action broadcastRegister1: bool = all {
    lastAction' = Taken({ name: "broadcastRegister1" }),
    bc1 == 0, not(bLockHeld), not(bInCallback),
    bc0' = bc0, bc1' = if (bClosed == 0) 1 else 3, bo0' = bo0, bo1' = bo1,
    bHead' = bHead, bTail' = bTail, bUpstreamDone' = bUpstreamDone, bClosed' = bClosed,
    bLockHeld' = (bClosed == 0), bInCallback' = bInCallback,
    keepMerge, keepPartition,
  }

  action broadcastReleaseLock: bool = all {
    lastAction' = Taken({ name: "broadcastReleaseLock" }),
    bLockHeld,
    bc0' = bc0, bc1' = bc1, bo0' = bo0, bo1' = bo1,
    bHead' = bHead, bTail' = bTail, bUpstreamDone' = bUpstreamDone, bClosed' = bClosed,
    bLockHeld' = false, bInCallback' = bInCallback,
    keepMerge, keepPartition,
  }

  // Hub.scala:655-674, :980-984 — RegistrationPending starts the consumer at head
  // and invokes its Initialize callback outside the lock.
  action broadcastInitialize: bool = all {
    lastAction' = Taken({ name: "broadcastInitialize" }),
    bClosed == 0, not(bLockHeld), not(bInCallback),
    bc0 == 1 or bc1 == 1,
    bc0' = if (bc0 == 1) 2 else bc0,
    bc1' = if (bc0 == 1) bc1 else 2,
    bo0' = if (bc0 == 1) bHead else bo0,
    bo1' = if (bc0 == 1) bo1 else bHead,
    bHead' = bHead, bTail' = bTail, bUpstreamDone' = bUpstreamDone, bClosed' = bClosed,
    bLockHeld' = bLockHeld, bInCallback' = true,
    keepMerge, keepPartition,
  }

  action broadcastExitCallback: bool = all {
    lastAction' = Taken({ name: "broadcastExitCallback" }),
    bInCallback,
    bc0' = bc0, bc1' = bc1, bo0' = bo0, bo1' = bo1,
    bHead' = bHead, bTail' = bTail, bUpstreamDone' = bUpstreamDone, bClosed' = bClosed,
    bLockHeld' = bLockHeld, bInCallback' = false,
    keepMerge, keepPartition,
  }

  // Hub.scala:623-626, :710, :854-861 — publish while the buffer is not full.
  action broadcastPublish: bool = all {
    lastAction' = Taken({ name: "broadcastPublish" }),
    bClosed == 0, not(bUpstreamDone),
    bTail - bHead < BROADCAST_BUF, bTail < BOUND,
    bc0' = bc0, bc1' = bc1, bo0' = bo0, bo1' = bo1,
    bHead' = bHead, bTail' = bTail + 1, bUpstreamDone' = bUpstreamDone, bClosed' = bClosed,
    bLockHeld' = bLockHeld, bInCallback' = bInCallback,
    keepMerge, keepPartition,
  }

  // Hub.scala:940-961, :636-643, :756-768 — a consumer reads its offset; head
  // advances to the slowest active consumer.
  action broadcastConsume0: bool = all {
    lastAction' = Taken({ name: "broadcastConsume0" }),
    bc0 == 2, bo0 < bTail,
    bc0' = bc0, bc1' = bc1, bo0' = bo0 + 1, bo1' = bo1,
    bHead' = minActive(2, bo0 + 1, bc1, bo1, bHead),
    bTail' = bTail, bUpstreamDone' = bUpstreamDone, bClosed' = bClosed,
    bLockHeld' = bLockHeld, bInCallback' = bInCallback,
    keepMerge, keepPartition,
  }

  action broadcastConsume1: bool = all {
    lastAction' = Taken({ name: "broadcastConsume1" }),
    bc1 == 2, bo1 < bTail,
    bc0' = bc0, bc1' = bc1, bo0' = bo0, bo1' = bo1 + 1,
    bHead' = minActive(bc0, bo0, 2, bo1 + 1, bHead),
    bTail' = bTail, bUpstreamDone' = bUpstreamDone, bClosed' = bClosed,
    bLockHeld' = bLockHeld, bInCallback' = bInCallback,
    keepMerge, keepPartition,
  }

  // Hub.scala:965-973, :676-688 — a cancelled consumer unregisters; with no
  // active consumer left the head moves to the leaving consumer's offset.
  action broadcastConsumerCancel0: bool = all {
    lastAction' = Taken({ name: "broadcastConsumerCancel0" }),
    bc0 == 2,
    bc0' = 4, bc1' = bc1, bo0' = bo0, bo1' = bo1,
    bHead' = minActive(4, bo0, bc1, bo1, bo0),
    bTail' = bTail, bUpstreamDone' = bUpstreamDone, bClosed' = bClosed,
    bLockHeld' = bLockHeld, bInCallback' = bInCallback,
    keepMerge, keepPartition,
  }

  action broadcastConsumerCancel1: bool = all {
    lastAction' = Taken({ name: "broadcastConsumerCancel1" }),
    bc1 == 2,
    bc0' = bc0, bc1' = 4, bo0' = bo0, bo1' = bo1,
    bHead' = minActive(bc0, bo0, 4, bo1, bo1),
    bTail' = bTail, bUpstreamDone' = bUpstreamDone, bClosed' = bClosed,
    bLockHeld' = bLockHeld, bInCallback' = bInCallback,
    keepMerge, keepPartition,
  }

  // Hub.scala:621, :801-811, :949-950 — upstream finish appends Completed; a
  // consumer completes when it reaches it.
  action broadcastUpstreamFinish: bool = all {
    lastAction' = Taken({ name: "broadcastUpstreamFinish" }),
    bClosed == 0, not(bUpstreamDone),
    bc0' = bc0, bc1' = bc1, bo0' = bo0, bo1' = bo1,
    bHead' = bHead, bTail' = bTail, bUpstreamDone' = true, bClosed' = bClosed,
    bLockHeld' = bLockHeld, bInCallback' = bInCallback,
    keepMerge, keepPartition,
  }

  action broadcastConsumerReachesEnd: bool = all {
    lastAction' = Taken({ name: "broadcastConsumerReachesEnd" }),
    bUpstreamDone,
    (bc0 == 2 and bo0 == bTail) or (bc1 == 2 and bo1 == bTail),
    val end0 = bc0 == 2 and bo0 == bTail
    all {
      bc0' = if (end0) 3 else bc0,
      bc1' = if (end0) bc1 else 3,
      bo0' = bo0, bo1' = bo1, bHead' = bHead, bTail' = bTail,
      bUpstreamDone' = bUpstreamDone, bClosed' = bClosed,
      bLockHeld' = bLockHeld, bInCallback' = bInCallback,
      keepMerge, keepPartition,
    },
  }

  // Hub.scala:712-723, :813-852 — failure or stop closes the state and sends
  // HubCompleted to pending registrations and registered consumers.
  action broadcastClose(kind: int): bool = all {
    bc0' = completeIfLive(bc0), bc1' = completeIfLive(bc1), bo0' = bo0, bo1' = bo1,
    bHead' = bHead, bTail' = bTail, bUpstreamDone' = bUpstreamDone, bClosed' = kind,
    bLockHeld' = false, bInCallback' = bInCallback,
    keepMerge, keepPartition,
  }

  action broadcastUpstreamFail: bool = all {
    lastAction' = Taken({ name: "broadcastUpstreamFail" }),
    bClosed == 0, not(bLockHeld), not(bInCallback),
    broadcastClose(2),
  }

  action broadcastHubStop: bool = all {
    lastAction' = Taken({ name: "broadcastHubStop" }),
    bClosed == 0, not(bLockHeld), not(bInCallback),
    broadcastClose(1),
  }

  // ===== PartitionHub =====
  val partitionTotal = pq0 + pq1 + pPend
  val partitionCanPublish = pClosed == 0 and partitionTotal < PARTITION_BUF
  pure def partitionCompleteIfLive(c: int): int = if (c == 1) 3 else c

  // Hub.scala:1403-1418 — a registered consumer receives the pending elements;
  // a hub that has stopped completes or fails it at once (closed state).
  action partitionRegister0: bool = all {
    lastAction' = Taken({ name: "partitionRegister0" }),
    pc0 == 0, pClosed != 1,
    val open = pClosed == 0
    all {
      pc0' = if (open) 1 else 3, pc1' = pc1,
      pq0' = if (open) pq0 + pPend else pq0, pq1' = pq1,
      pPend' = if (open) 0 else pPend, pDropped' = pDropped,
      pClosed' = pClosed, pOutstanding' = pOutstanding,
      keepMerge, keepBroadcast,
    },
  }

  action partitionRegister1: bool = all {
    lastAction' = Taken({ name: "partitionRegister1" }),
    pc1 == 0, pClosed != 1,
    val open = pClosed == 0
    all {
      pc0' = pc0, pc1' = if (open) 1 else 3,
      pq0' = pq0, pq1' = if (open) pq1 + pPend else pq1,
      pPend' = if (open) 0 else pPend, pDropped' = pDropped,
      pClosed' = pClosed, pOutstanding' = pOutstanding,
      keepMerge, keepBroadcast,
    },
  }

  // Hub.scala:1339-1359, :1344-1346 — publish while not full; with no consumer
  // the element waits in pending.
  action partitionPublishPending: bool = all {
    lastAction' = Taken({ name: "partitionPublishPending" }),
    partitionCanPublish, pc0 != 1, pc1 != 1,
    pc0' = pc0, pc1' = pc1, pq0' = pq0, pq1' = pq1,
    pPend' = pPend + 1, pDropped' = pDropped, pClosed' = pClosed,
    pOutstanding' = pOutstanding + 1,
    keepMerge, keepBroadcast,
  }

  action partitionPublishTo0: bool = all {
    lastAction' = Taken({ name: "partitionPublishTo0" }),
    partitionCanPublish, pc0 == 1,
    pc0' = pc0, pc1' = pc1, pq0' = pq0 + 1, pq1' = pq1,
    pPend' = pPend, pDropped' = pDropped, pClosed' = pClosed,
    pOutstanding' = pOutstanding + 1,
    keepMerge, keepBroadcast,
  }

  action partitionPublishTo1: bool = all {
    lastAction' = Taken({ name: "partitionPublishTo1" }),
    partitionCanPublish, pc1 == 1,
    pc0' = pc0, pc1' = pc1, pq0' = pq0, pq1' = pq1 + 1,
    pPend' = pPend, pDropped' = pDropped, pClosed' = pClosed,
    pOutstanding' = pOutstanding + 1,
    keepMerge, keepBroadcast,
  }

  // Hub.scala:1353-1357 — a negative partition index drops the element.
  action partitionPublishDrop: bool = all {
    lastAction' = Taken({ name: "partitionPublishDrop" }),
    partitionCanPublish, pc0 == 1 or pc1 == 1, pDropped < BOUND,
    pc0' = pc0, pc1' = pc1, pq0' = pq0, pq1' = pq1,
    pPend' = pPend, pDropped' = pDropped + 1, pClosed' = pClosed,
    pOutstanding' = pOutstanding,
    keepMerge, keepBroadcast,
  }

  action partitionConsume: bool = all {
    lastAction' = Taken({ name: "partitionConsume" }),
    pq0 > 0 or pq1 > 0,
    pc0' = pc0, pc1' = pc1,
    pq0' = if (pq0 > 0) pq0 - 1 else pq0,
    pq1' = if (pq0 > 0) pq1 else pq1 - 1,
    pPend' = pPend, pDropped' = pDropped, pClosed' = pClosed,
    pOutstanding' = pOutstanding - 1,
    keepMerge, keepBroadcast,
  }

  // Hub.scala:1422-1429 — unregister removes the consumer's queue; with upstream
  // closed and no consumer left the hub completes.
  action partitionUnregister0: bool = all {
    lastAction' = Taken({ name: "partitionUnregister0" }),
    pc0 == 1,
    pc0' = 2, pc1' = pc1, pq0' = 0, pq1' = pq1,
    pPend' = pPend, pDropped' = pDropped,
    pClosed' = if (pClosed == 1 and pc1 != 1) 3 else pClosed,
    pOutstanding' = pOutstanding - pq0,
    keepMerge, keepBroadcast,
  }

  action partitionUnregister1: bool = all {
    lastAction' = Taken({ name: "partitionUnregister1" }),
    pc1 == 1,
    pc0' = pc0, pc1' = 2, pq0' = pq0, pq1' = 0,
    pPend' = pPend, pDropped' = pDropped,
    pClosed' = if (pClosed == 1 and pc0 != 1) 3 else pClosed,
    pOutstanding' = pOutstanding - pq1,
    keepMerge, keepBroadcast,
  }

  // Hub.scala:1370-1381 — upstream finish completes at once without consumers;
  // otherwise it queues Completed behind each consumer's elements.
  action partitionUpstreamFinish: bool = all {
    lastAction' = Taken({ name: "partitionUpstreamFinish" }),
    pClosed == 0,
    val noneActive = pc0 != 1 and pc1 != 1
    all {
      pc0' = pc0, pc1' = pc1, pq0' = pq0, pq1' = pq1,
      pPend' = if (noneActive) 0 else pPend,
      pDropped' = pDropped,
      pClosed' = if (noneActive) 3 else 1,
      pOutstanding' = if (noneActive) pOutstanding - pPend else pOutstanding,
      keepMerge, keepBroadcast,
    },
  }

  // Hub.scala:1378-1381, :1537-1550 — a consumer that has read its queue reaches
  // Completed and completes.
  action partitionConsumerCompletes: bool = all {
    lastAction' = Taken({ name: "partitionConsumerCompletes" }),
    pClosed == 1,
    (pc0 == 1 and pq0 == 0) or (pc1 == 1 and pq1 == 0),
    val done0 = pc0 == 1 and pq0 == 0
    val nextPc0 = if (done0) 3 else pc0
    val nextPc1 = if (done0) pc1 else 3
    all {
      pc0' = nextPc0, pc1' = nextPc1, pq0' = pq0, pq1' = pq1,
      pPend' = pPend, pDropped' = pDropped,
      pClosed' = if (nextPc0 != 1 and nextPc1 != 1) 3 else 1,
      pOutstanding' = pOutstanding,
      keepMerge, keepBroadcast,
    },
  }

  // Hub.scala:1433-1475 — failure sends HubCompleted(Some(ex)) to every consumer,
  // which fails at once and skips its buffered elements.
  action partitionUpstreamFail: bool = all {
    lastAction' = Taken({ name: "partitionUpstreamFail" }),
    pClosed == 0,
    pc0' = partitionCompleteIfLive(pc0), pc1' = partitionCompleteIfLive(pc1),
    pq0' = 0, pq1' = 0, pPend' = 0, pDropped' = pDropped,
    pClosed' = 2, pOutstanding' = 0,
    keepMerge, keepBroadcast,
  }

  action idle: bool = all {
    lastAction' = Taken({ name: "idle" }),
    keepMerge, keepBroadcast, keepPartition }

  action step: bool = any {
    mergeProducerStart0,
    mergeProducerStart1,
    mergeProcessRegister,
    mergeProducerPush0,
    mergeProducerPush1,
    mergeProducerPushRefused0,
    mergeConsumerPull,
    mergeProducerFinish,
    mergeStartDraining,
    mergeDrainComplete,
    mergeConsumerCancel,
    broadcastRegister0,
    broadcastRegister1,
    broadcastReleaseLock,
    broadcastInitialize,
    broadcastExitCallback,
    broadcastPublish,
    broadcastConsume0,
    broadcastConsume1,
    broadcastConsumerCancel0,
    broadcastConsumerCancel1,
    broadcastUpstreamFinish,
    broadcastConsumerReachesEnd,
    broadcastUpstreamFail,
    broadcastHubStop,
    partitionRegister0,
    partitionRegister1,
    partitionPublishPending,
    partitionPublishTo0,
    partitionPublishTo1,
    partitionPublishDrop,
    partitionConsume,
    partitionUnregister0,
    partitionUnregister1,
    partitionUpstreamFinish,
    partitionConsumerCompletes,
    partitionUpstreamFail,
    idle,
  }

  // --- Invariants ---
  val mergeNoAdmissionWhileDraining = mDraining implies and {
    mergeLiveProducer(mp0) implies mAtDrain0,
    mergeLiveProducer(mp1) implies mAtDrain1,
  }
  val mergeStopCancelsProducers =
    mStopped implies (mp0 != 1 and mp0 != 2 and mp1 != 1 and mp1 != 2)
  val mergeDrainCompletesWhenEmpty = mCompleted implies (mDraining and mBuf == 0)
  pure def queuedFrom(queue: List[int], id: int): int =
    queue.foldl(0, (n, from) => if (from == id) n + 1 else n)
  val mergeQueueCounted = mBuf == length(mQueue)
  val mergeProducerBufferBounded = and {
    queuedFrom(mQueue, 0) <= MERGE_PER_PRODUCER,
    queuedFrom(mQueue, 1) <= MERGE_PER_PRODUCER,
  }
  // Hub.scala:211-217 — demand, buffered elements and reads not yet signalled always make up the buffer.
  pure def demandAccounted(demand: int, queued: int, until: int): bool =
    demand + queued + mergeDemandThreshold(MERGE_PER_PRODUCER) - until == MERGE_PER_PRODUCER
  val mergeDemandAccounted = and {
    mp0 == 2 implies demandAccounted(mDemand0, queuedFrom(mQueue, 0), mUntil0),
    mp1 == 2 implies demandAccounted(mDemand1, queuedFrom(mQueue, 1), mUntil1),
  }
  val broadcastBufferBounded = bHead <= bTail and bTail - bHead <= BROADCAST_BUF
  val broadcastNoGap = and {
    bc0 == 2 implies (bHead <= bo0 and bo0 <= bTail),
    bc1 == 2 implies (bHead <= bo1 and bo1 <= bTail),
  }
  val broadcastClosedNotifiesConsumers =
    bClosed != 0 implies (bc0 != 1 and bc0 != 2 and bc1 != 1 and bc1 != 2)
  val broadcastNoCallbackUnderLock = not(bLockHeld and bInCallback)
  val partitionBufferBounded = pq0 + pq1 + pPend <= PARTITION_BUF
  val partitionRoutesOnlyToActive = (pq0 > 0 implies pc0 == 1) and (pq1 > 0 implies pc1 == 1)
  val partitionClosedNotifiesConsumers = (pClosed == 2 or pClosed == 3) implies (pc0 != 1 and pc1 != 1)
  // Elements published and not yet consumed, dropped by index or discarded
  // (unregister, failure) are exactly the ones still queued or pending.
  val partitionElementsAccounted = pOutstanding == pq0 + pq1 + pPend

  val invariant = and {
    mergeNoAdmissionWhileDraining,
    mergeStopCancelsProducers,
    mergeDrainCompletesWhenEmpty,
    mergeQueueCounted,
    mergeProducerBufferBounded,
    mergeDemandAccounted,
    broadcastBufferBounded,
    broadcastNoGap,
    broadcastClosedNotifiesConsumers,
    broadcastNoCallbackUnderLock,
    partitionBufferBounded,
    partitionRoutesOnlyToActive,
    partitionClosedNotifiesConsumers,
    partitionElementsAccounted,
  }

  // --- Negative-control bug actions ---
  // A producer is admitted although the hub is draining.
  action bugAdmitWhileDraining: bool = all {
    lastAction' = Taken({ name: "bugAdmitWhileDraining" }),
    mp0 == 0, mDraining, not(mStopped),
    mp0' = 1, mp1' = mp1, mBuf' = mBuf, mDelivered' = mDelivered,
    mDraining' = mDraining, mStopped' = mStopped, mCompleted' = mCompleted,
    mAtDrain0' = mAtDrain0, mAtDrain1' = mAtDrain1,
    mQueue' = mQueue, keepDemand, keepBroadcast, keepPartition,
  }

  // postStop closes active producers but leaves a queued Register waiting.
  action bugStopLeavesQueuedRegister: bool = all {
    lastAction' = Taken({ name: "bugStopLeavesQueuedRegister" }),
    not(mStopped), mp0 == 1,
    mp0' = mp0, mp1' = cancelIfLive(mp1), mBuf' = 0, mDelivered' = mDelivered,
    mDraining' = mDraining, mStopped' = true, mCompleted' = mCompleted,
    mAtDrain0' = mAtDrain0, mAtDrain1' = mAtDrain1,
    mQueue' = [], keepDemand, keepBroadcast, keepPartition,
  }

  // Draining completes while elements are still buffered.
  action bugDrainCompletesWithBuffered: bool = all {
    lastAction' = Taken({ name: "bugDrainCompletesWithBuffered" }),
    mDraining, not(mStopped), mBuf > 0,
    mp0' = cancelIfLive(mp0), mp1' = cancelIfLive(mp1), mBuf' = mBuf, mDelivered' = mDelivered,
    mDraining' = mDraining, mStopped' = true, mCompleted' = true,
    mAtDrain0' = mAtDrain0, mAtDrain1' = mAtDrain1,
    mQueue' = mQueue, keepDemand, keepBroadcast, keepPartition,
  }

  // A producer pushes although it has no demand left.
  action bugPushWithoutDemand: bool = all {
    lastAction' = Taken({ name: "bugPushWithoutDemand" }),
    not(mStopped), mp0 == 2, mDemand0 == 0,
    mDemand0' = mDemand0, mDemand1' = mDemand1,
    mergePushed(0),
  }

  // Every read signals DemandThreshold, not only every DemandThreshold-th one.
  action bugDemandAfterEveryRead: bool = all {
    lastAction' = Taken({ name: "bugDemandAfterEveryRead" }),
    not(mStopped), mBuf > 0, mQueue.head() == 0, mUntil0 > 1,
    mp0' = mp0, mp1' = mp1, mBuf' = mBuf - 1, mDelivered' = mDelivered + 1, mQueue' = mQueue.tail(),
    mDraining' = mDraining, mStopped' = mStopped, mCompleted' = mCompleted,
    mAtDrain0' = mAtDrain0, mAtDrain1' = mAtDrain1,
    mDemand0' = mDemand0 + mergeDemandThreshold(MERGE_PER_PRODUCER), mDemand1' = mDemand1, mUntil0' = mUntil0, mUntil1' = mUntil1,
    keepBroadcast, keepPartition,
  }

  // The demand of a read element goes to the other producer.
  action bugDemandToOtherProducer: bool = all {
    lastAction' = Taken({ name: "bugDemandToOtherProducer" }),
    not(mStopped), mBuf > 0, mQueue.head() == 0, mp1 == 2,
    mp0' = mp0, mp1' = mp1, mBuf' = mBuf - 1, mDelivered' = mDelivered + 1, mQueue' = mQueue.tail(),
    mDraining' = mDraining, mStopped' = mStopped, mCompleted' = mCompleted,
    mAtDrain0' = mAtDrain0, mAtDrain1' = mAtDrain1,
    mDemand0' = mDemand0, mDemand1' = demandAfterRead(mDemand1, mUntil1),
    mUntil0' = mUntil0, mUntil1' = untilAfterRead(mUntil1),
    keepBroadcast, keepPartition,
  }

  // Publishes although the slowest consumer has not freed a slot.
  action bugPublishBeyondBuffer: bool = all {
    lastAction' = Taken({ name: "bugPublishBeyondBuffer" }),
    bClosed == 0, bTail - bHead >= BROADCAST_BUF,
    bc0' = bc0, bc1' = bc1, bo0' = bo0, bo1' = bo1,
    bHead' = bHead, bTail' = bTail + 1, bUpstreamDone' = bUpstreamDone, bClosed' = bClosed,
    bLockHeld' = bLockHeld, bInCallback' = bInCallback,
    keepMerge, keepPartition,
  }

  // Head jumps to the fastest consumer and skips elements of the slower one.
  action bugHeadPassesSlowConsumer: bool = all {
    lastAction' = Taken({ name: "bugHeadPassesSlowConsumer" }),
    bc0 == 2, bc1 == 2, bo0 < bTail,
    bc0' = bc0, bc1' = bc1, bo0' = bo0 + 1, bo1' = bo1,
    bHead' = bo0 + 1, bTail' = bTail, bUpstreamDone' = bUpstreamDone, bClosed' = bClosed,
    bLockHeld' = bLockHeld, bInCallback' = bInCallback,
    keepMerge, keepPartition,
  }

  // Closing the hub forgets a pending registration.
  action bugCloseSkipsPendingRegistration: bool = all {
    lastAction' = Taken({ name: "bugCloseSkipsPendingRegistration" }),
    bClosed == 0, bc0 == 1,
    bc0' = bc0, bc1' = completeIfLive(bc1), bo0' = bo0, bo1' = bo1,
    bHead' = bHead, bTail' = bTail, bUpstreamDone' = bUpstreamDone, bClosed' = 1,
    bLockHeld' = false, bInCallback' = bInCallback,
    keepMerge, keepPartition,
  }

  // Initialize is invoked while the registration lock is held.
  action bugInitializeUnderLock: bool = all {
    lastAction' = Taken({ name: "bugInitializeUnderLock" }),
    bClosed == 0, bLockHeld, bc0 == 1,
    bc0' = 2, bc1' = bc1, bo0' = bHead, bo1' = bo1,
    bHead' = bHead, bTail' = bTail, bUpstreamDone' = bUpstreamDone, bClosed' = bClosed,
    bLockHeld' = bLockHeld, bInCallback' = true,
    keepMerge, keepPartition,
  }

  // Publishes although the partition buffer is full.
  action bugPartitionIgnoresBackpressure: bool = all {
    lastAction' = Taken({ name: "bugPartitionIgnoresBackpressure" }),
    partitionTotal >= PARTITION_BUF, pc0 == 1,
    pc0' = pc0, pc1' = pc1, pq0' = pq0 + 1, pq1' = pq1,
    pPend' = pPend, pDropped' = pDropped, pClosed' = pClosed, pOutstanding' = pOutstanding,
    keepMerge, keepBroadcast,
  }

  // Routes an element to a consumer that has unregistered.
  action bugRouteToUnregistered: bool = all {
    lastAction' = Taken({ name: "bugRouteToUnregistered" }),
    pc0 == 2,
    pc0' = pc0, pc1' = pc1, pq0' = pq0 + 1, pq1' = pq1,
    pPend' = pPend, pDropped' = pDropped, pClosed' = pClosed, pOutstanding' = pOutstanding,
    keepMerge, keepBroadcast,
  }

  // Closing the PartitionHub forgets a registered consumer.
  action bugPartitionCloseSkipsConsumer: bool = all {
    lastAction' = Taken({ name: "bugPartitionCloseSkipsConsumer" }),
    pClosed == 0, pc0 == 1,
    pc0' = pc0, pc1' = partitionCompleteIfLive(pc1), pq0' = 0, pq1' = 0,
    pPend' = 0, pDropped' = pDropped, pClosed' = 2, pOutstanding' = 0,
    keepMerge, keepBroadcast,
  }

  // Normal upstream finish throws away elements the consumers have not read.
  action bugPartitionFinishDropsBuffered: bool = all {
    lastAction' = Taken({ name: "bugPartitionFinishDropsBuffered" }),
    pClosed == 0, pc0 == 1, pq0 > 0,
    pc0' = pc0, pc1' = pc1, pq0' = 0, pq1' = pq1,
    pPend' = pPend, pDropped' = pDropped, pClosed' = 1, pOutstanding' = pOutstanding,
    keepMerge, keepBroadcast,
  }

  action mutantStep: bool = any { step, bugStopLeavesQueuedRegister }

  // --- Positive witness runs ---
  run mergeHappyPathTest =
    init
      .then(mergeProducerStart0)
      .then(mergeProducerStart1)
      .then(mergeProcessRegister)
      .then(mergeProcessRegister)
      .then(mergeProducerPush0)
      .then(mergeConsumerPull)
      .then(mergeProducerFinish)
      .expect(and { invariant, mp0 == 4, mp1 == 2, mDelivered == 1 })

  // HubSpec.scala:102-153 — a producer waits until half of its buffer, rounded up, has been read.
  run mergeRespectsProducerBufferTest =
    init
      .then(mergeProducerStart0)
      .then(mergeProcessRegister)
      .then(3.reps(_ => mergeProducerPush0))
      .then(mergeProducerPushRefused0)
      .then(mergeConsumerPull)
      .then(mergeProducerPushRefused0)
      .then(mergeConsumerPull)
      .then(2.reps(_ => mergeProducerPush0))
      .then(mergeProducerPushRefused0)
      .then(mergeConsumerPull)
      .then(mergeProducerPushRefused0)
      .then(mergeConsumerPull)
      .then(2.reps(_ => mergeProducerPush0))
      .expect(and { invariant, mBuf == 3, mDelivered == 4, mDemand0 == 0,
                    mergeDemandThreshold(1) == 1, mergeDemandThreshold(3) == 2, mergeDemandThreshold(4) == 2 })

  // A full producer does not hold back another one, and the total buffer only stops new producers.
  run mergeProducersHaveOwnBuffersTest =
    init
      .then(mergeProducerStart0)
      .then(mergeProducerStart1)
      .then(mergeProcessRegister)
      .then(mergeProcessRegister)
      .then(3.reps(_ => mergeProducerPush0))
      .then(mergeProducerPushRefused0)
      .then(3.reps(_ => mergeProducerPush1))
      .then(2.reps(_ => mergeConsumerPull))
      .then(2.reps(_ => mergeProducerPush0))
      .expect(and { invariant, mBuf == 6, mDemand0 == 0, mDemand1 == 0, mUntil1 == 2 })

  run mergeAdmissionAndDrainingTest =
    init
      .then(mergeProducerStart0)
      .then(mergeProcessRegister)
      .then(mergeProducerPush0)
      .then(mergeProducerPush0)
      .then(mergeProducerStart1)
      .then(mergeStartDraining)
      .then(mergeConsumerPull)
      .then(mergeConsumerPull)
      .then(mergeProducerFinish)
      .then(mergeDrainComplete)
      .expect(and { invariant, mp1 == 3, mp0 == 4, mCompleted, mDelivered == 2,
                    mergeBufferFull(2, 2), not(mergeBufferFull(0, 5)), not(mergeBufferFull(2, 1)) })

  run mergeConsumerCancelTest =
    init
      .then(mergeProducerStart0)
      .then(mergeProcessRegister)
      .then(mergeProducerStart1)
      .then(mergeProducerPush0)
      .then(mergeConsumerCancel)
      .expect(and { invariant, mp0 == 3, mp1 == 3, mBuf == 0 })

  run broadcastSlowestControlsRateTest =
    init
      .then(broadcastRegister0)
      .then(broadcastReleaseLock)
      .then(broadcastInitialize)
      .then(broadcastExitCallback)
      .then(broadcastRegister1)
      .then(broadcastReleaseLock)
      .then(broadcastInitialize)
      .then(broadcastExitCallback)
      .then(broadcastPublish)
      .then(broadcastPublish)
      .then(broadcastConsume0)
      .then(broadcastConsume0)
      .then(broadcastConsume1)
      .then(broadcastPublish)
      .expect(and { invariant, bHead == 1, bTail == 3, bo0 == 2, bo1 == 1 })

  run broadcastCompletionTest =
    init
      .then(broadcastRegister0)
      .then(broadcastReleaseLock)
      .then(broadcastInitialize)
      .then(broadcastExitCallback)
      .then(broadcastPublish)
      .then(broadcastUpstreamFinish)
      .then(broadcastConsume0)
      .then(broadcastConsumerReachesEnd)
      .then(broadcastHubStop)
      .then(broadcastRegister1)
      .expect(and { invariant, bc0 == 3, bc1 == 3, bClosed == 1 })

  run broadcastFailureNotifiesPendingTest =
    init
      .then(broadcastRegister0)
      .then(broadcastReleaseLock)
      .then(broadcastInitialize)
      .then(broadcastExitCallback)
      .then(broadcastRegister1)
      .then(broadcastReleaseLock)
      .then(broadcastUpstreamFail)
      .expect(and { invariant, bc0 == 3, bc1 == 3, bClosed == 2 })

  run broadcastUnregisterDuringRegistrationTest =
    init
      .then(broadcastRegister0)
      .then(broadcastReleaseLock)
      .then(broadcastInitialize)
      .then(broadcastExitCallback)
      .then(broadcastPublish)
      .then(broadcastRegister1)
      .then(broadcastReleaseLock)
      .then(broadcastConsumerCancel0)
      .then(broadcastInitialize)
      .then(broadcastExitCallback)
      .expect(and { invariant, bc0 == 4, bc1 == 2, bo1 == bHead })

  run partitionRoutingTest =
    init
      .then(partitionPublishPending)
      .then(partitionRegister0)
      .then(partitionRegister1)
      .then(partitionPublishTo1)
      .then(partitionConsume)
      .then(partitionPublishDrop)
      .expect(and { invariant, pq0 == 0, pq1 == 1, pDropped == 1,
                    partitionDrops(-1), not(partitionDrops(0)),
                    partitionDemandThreshold(3) == 2, partitionDemandThreshold(4) == 2 })

  run partitionUnregisterTest =
    init
      .then(partitionRegister0)
      .then(partitionRegister1)
      .then(partitionPublishTo0)
      .then(partitionPublishTo1)
      .then(partitionUnregister0)
      .then(partitionConsume)
      .then(partitionUnregister1)
      .expect(and { invariant, pc0 == 2, pc1 == 2, pq0 == 0, pq1 == 0 })

  run partitionCloseNotifiesConsumersTest =
    init
      .then(partitionRegister0)
      .then(partitionPublishTo0)
      .then(partitionUpstreamFail)
      .then(partitionRegister1)
      .expect(and { invariant, pc0 == 3, pc1 == 3, pq0 == 0, pClosed == 2, pOutstanding == 0 })

  run partitionUpstreamFinishTest =
    init
      .then(partitionRegister0)
      .then(partitionPublishTo0)
      .then(partitionUpstreamFinish)
      .then(partitionConsume)
      .then(partitionConsumerCompletes)
      .then(partitionRegister1)
      .expect(and { invariant, pc0 == 3, pc1 == 3, pClosed == 3,
                    pOutstanding == 0 })

  run partitionUpstreamFinishWithoutConsumersTest =
    init
      .then(partitionUpstreamFinish)
      .expect(and { invariant, pClosed == 3 })

  // --- Negative-control runs ---
  run bugAdmitWhileDrainingTest =
    init
      .then(mergeStartDraining)
      .then(bugAdmitWhileDraining)
      .expect(not(mergeNoAdmissionWhileDraining) and not(invariant))

  run bugAdmitAfterProducerSwapWhileDrainingTest =
    init
      .then(mergeProducerStart1)
      .then(mergeProcessRegister)
      .then(mergeStartDraining)
      .then(mergeProducerFinish)
      .then(bugAdmitWhileDraining)
      .expect(not(mergeNoAdmissionWhileDraining) and not(invariant))

  run bugPartitionFinishDropsBufferedTest =
    init
      .then(partitionRegister0)
      .then(partitionPublishTo0)
      .then(bugPartitionFinishDropsBuffered)
      .expect(not(partitionElementsAccounted) and not(invariant))

  run bugPartitionCloseSkipsConsumerTest =
    init
      .then(partitionRegister0)
      .then(bugPartitionCloseSkipsConsumer)
      .expect(not(partitionClosedNotifiesConsumers) and not(invariant))

  run bugPushWithoutDemandTest =
    init
      .then(mergeProducerStart0)
      .then(mergeProcessRegister)
      .then(3.reps(_ => mergeProducerPush0))
      .then(bugPushWithoutDemand)
      .expect(not(mergeProducerBufferBounded) and not(invariant))

  run bugDemandAfterEveryReadTest =
    init
      .then(mergeProducerStart0)
      .then(mergeProcessRegister)
      .then(3.reps(_ => mergeProducerPush0))
      .then(bugDemandAfterEveryRead)
      .expect(not(mergeDemandAccounted) and not(invariant))
      .then(mergeProducerPush0)

  run bugDemandToOtherProducerTest =
    init
      .then(mergeProducerStart0)
      .then(mergeProducerStart1)
      .then(mergeProcessRegister)
      .then(mergeProcessRegister)
      .then(3.reps(_ => mergeProducerPush0))
      .then(2.reps(_ => bugDemandToOtherProducer))
      .expect(not(mergeDemandAccounted) and not(invariant))
      .then(3.reps(_ => mergeProducerPush1))
      .then(mergeProducerPush1)

  run bugStopLeavesQueuedRegisterTest =
    init
      .then(mergeProducerStart0)
      .then(bugStopLeavesQueuedRegister)
      .expect(not(mergeStopCancelsProducers) and not(invariant))

  run bugDrainCompletesWithBufferedTest =
    init
      .then(mergeProducerStart0)
      .then(mergeProcessRegister)
      .then(mergeProducerPush0)
      .then(mergeStartDraining)
      .then(bugDrainCompletesWithBuffered)
      .expect(not(mergeDrainCompletesWhenEmpty) and not(invariant))

  run bugPublishBeyondBufferTest =
    init
      .then(broadcastPublish)
      .then(broadcastPublish)
      .then(bugPublishBeyondBuffer)
      .expect(not(broadcastBufferBounded) and not(invariant))

  run bugHeadPassesSlowConsumerTest =
    init
      .then(broadcastRegister0)
      .then(broadcastReleaseLock)
      .then(broadcastInitialize)
      .then(broadcastExitCallback)
      .then(broadcastRegister1)
      .then(broadcastReleaseLock)
      .then(broadcastInitialize)
      .then(broadcastExitCallback)
      .then(broadcastPublish)
      .then(bugHeadPassesSlowConsumer)
      .expect(not(broadcastNoGap) and not(invariant))

  run bugCloseSkipsPendingRegistrationTest =
    init
      .then(broadcastRegister0)
      .then(broadcastReleaseLock)
      .then(bugCloseSkipsPendingRegistration)
      .expect(not(broadcastClosedNotifiesConsumers) and not(invariant))

  run bugInitializeUnderLockTest =
    init
      .then(broadcastRegister0)
      .then(bugInitializeUnderLock)
      .expect(not(broadcastNoCallbackUnderLock) and not(invariant))

  run bugPartitionIgnoresBackpressureTest =
    init
      .then(partitionRegister0)
      .then(partitionPublishTo0)
      .then(partitionPublishTo0)
      .then(bugPartitionIgnoresBackpressure)
      .expect(not(partitionBufferBounded) and not(invariant))

  run bugRouteToUnregisteredTest =
    init
      .then(partitionRegister0)
      .then(partitionUnregister0)
      .then(bugRouteToUnregistered)
      .expect(not(partitionRoutesOnlyToActive) and not(invariant))
}
