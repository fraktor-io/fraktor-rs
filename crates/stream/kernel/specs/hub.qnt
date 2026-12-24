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
//   - stream/src/main/scala/org/apache/pekko/stream/scaladsl/Hub.scala:1212-1236 (PartitionHub queue of a consumer)
//   - stream/src/main/scala/org/apache/pekko/stream/scaladsl/Hub.scala:1296-1480 (PartitionHub sink logic)
//
// Changed on purpose:
//   - The Wakeup command is left out. It tells a waiting consumer to poll again, and the Rust consumers are
//     polled by their caller.
//
// Not Pekko yet, and a bug in the hubs as well:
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
//       A peer or a hub can also go without saying so: dropping its handle does what
//       `postStop` does in Pekko (the `Vanish` actions).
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
  // PartitionHub consumer: 0 = none, 1 = registration pending, 2 = active, 3 = completed by hub,
  //                        4 = unregistered, 5 = failed by hub
  // PartitionHub pClosed: 0 = open, 1 = upstream finished (consumers drain their queues),
  //                       2 = failed by upstream, 3 = stopped after completion,
  //                       4 = failed because the partitioner chose an unknown consumer
  // Code 6, of a producer or a consumer: its handle is gone and the hub still counts on it. No action
  // of the spec leads there; the broken hubs below do.
  // Each PartitionHub element carries the choice of the partitioner: one of the two consumers, or
  // `drop`. A waiting element is counted under its choice in pWait0, pWait1 and pWaitDrop.
  // pStrayed counts the elements that did not go where the partitioner sent them.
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
  var pWait0: int
  var pWait1: int
  var pWaitDrop: int
  var pStartAfter: int
  var pInitialized: bool
  // A consumer left before the hub handled its registration.
  var pLeft0: bool
  var pLeft1: bool
  // The largest set of consumers that the hub had when it handled registrations.
  var pMostAttached: int
  var pStrayed: int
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

  action initStartingAfter(consumers: int): bool = all {
    lastAction' = Began({ name: if (consumers == 0) "init" else "initStartingAfterTwo" }),
    mp0' = 0, mp1' = 0, mBuf' = 0, mDelivered' = 0, mQueue' = [],
    mDemand0' = MERGE_PER_PRODUCER, mDemand1' = MERGE_PER_PRODUCER,
    mUntil0' = mergeDemandThreshold(MERGE_PER_PRODUCER), mUntil1' = mergeDemandThreshold(MERGE_PER_PRODUCER),
    mDraining' = false, mStopped' = false, mCompleted' = false,
    mAtDrain0' = false, mAtDrain1' = false,
    bc0' = 0, bc1' = 0, bo0' = 0, bo1' = 0, bHead' = 0, bTail' = 0,
    bUpstreamDone' = false, bClosed' = 0, bLockHeld' = false, bInCallback' = false,
    pc0' = 0, pc1' = 0, pq0' = 0, pq1' = 0, pPend' = 0, pDropped' = 0, pClosed' = 0,
    pOutstanding' = 0, pWait0' = 0, pWait1' = 0, pWaitDrop' = 0,
    pStartAfter' = consumers, pInitialized' = false, pStrayed' = 0,
    pLeft0' = false, pLeft1' = false, pMostAttached' = 0,
  }

  action init: bool = {
    nondet consumers = Set(0, 2).oneOf()
    initStartingAfter(consumers)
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
    keepWaiting, keepStart, pStrayed' = pStrayed,
  }

  action keepWaiting: bool = all { pWait0' = pWait0, pWait1' = pWait1, pWaitDrop' = pWaitDrop }
  // Remembers a consumer that leaves before the hub has handled its registration.
  action partitionLeaves(before0: bool, before1: bool): bool = all {
    pStartAfter' = pStartAfter, pInitialized' = pInitialized, pMostAttached' = pMostAttached,
    pLeft0' = (pLeft0 or before0), pLeft1' = (pLeft1 or before1),
  }

  action keepStart: bool = partitionLeaves(false, false)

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

  // Hub.scala:401-404 — `postStop` of a producer runs however the producer ends, also before the hub
  // has processed its Register.
  action mergeProducerVanish0: bool = all {
    lastAction' = Taken({ name: "mergeProducerVanish0" }),
    mergeLiveProducer(mp0),
    mp0' = 4, mp1' = mp1, mBuf' = mBuf, mDelivered' = mDelivered,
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
    not(mergeLiveProducer(mp0)), not(mergeLiveProducer(mp1)), mp0 != 6,
    mp0' = mp0, mp1' = mp1, mBuf' = mBuf, mDelivered' = mDelivered,
    mDraining' = mDraining, mStopped' = true, mCompleted' = true,
    mAtDrain0' = mAtDrain0, mAtDrain1' = mAtDrain1,
    mQueue' = mQueue, keepDemand, keepBroadcast, keepPartition,
  }

  // Hub.scala:346-362 — postStop sends Cancel to queued Register events and
  // closes every registered producer; buffered elements are discarded.
  action mergeHubEnds: bool = all {
    not(mStopped),
    mp0' = cancelIfLive(mp0), mp1' = cancelIfLive(mp1), mBuf' = 0, mDelivered' = mDelivered,
    mDraining' = mDraining, mStopped' = true, mCompleted' = mCompleted,
    mAtDrain0' = mAtDrain0, mAtDrain1' = mAtDrain1,
    mQueue' = [], keepDemand, keepBroadcast, keepPartition,
  }

  action mergeConsumerCancel: bool = all {
    lastAction' = Taken({ name: "mergeConsumerCancel" }),
    mergeHubEnds,
  }

  // Hub.scala:346-362 — `postStop` of the hub runs however the hub ends.
  action mergeHubVanish: bool = all {
    lastAction' = Taken({ name: "mergeHubVanish" }),
    mergeHubEnds,
  }

  // The hub has nothing to give and waits for a producer.
  action mergeConsumerWaits: bool = all {
    lastAction' = Taken({ name: "mergeConsumerWaits" }),
    not(mStopped), mBuf == 0,
    not(mDraining) or mergeLiveProducer(mp0) or mergeLiveProducer(mp1) or mp0 == 6,
    keepMerge, keepBroadcast, keepPartition,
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

  // Hub.scala:965-973 — `postStop` of a consumer runs however the consumer ends. A consumer that never
  // got its offset leaves the head where it is.
  action broadcastConsumerVanish0: bool = all {
    lastAction' = Taken({ name: "broadcastConsumerVanish0" }),
    bc0 == 1 or bc0 == 2, not(bLockHeld), not(bInCallback),
    bc0' = 4, bc1' = bc1, bo0' = bo0, bo1' = bo1,
    bHead' = if (bc0 == 2) minActive(4, bo0, bc1, bo1, bo0) else bHead,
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

  action broadcastEnd(kind: int): bool = all {
    bClosed == 0, not(bLockHeld), not(bInCallback),
    broadcastClose(kind),
  }

  action broadcastUpstreamFail: bool = all {
    lastAction' = Taken({ name: "broadcastUpstreamFail" }),
    broadcastEnd(2),
  }

  action broadcastHubStop: bool = all {
    lastAction' = Taken({ name: "broadcastHubStop" }),
    broadcastEnd(1),
  }

  // Hub.scala:813-852 — `postStop` of the hub runs however the hub ends, also before the consumers have
  // read everything that was published.
  action broadcastHubVanish: bool = all {
    lastAction' = Taken({ name: "broadcastHubVanish" }),
    broadcastEnd(1),
  }

  // ===== PartitionHub =====
  val partitionTotal = pq0 + pq1 + pPend
  val partitionHasConsumer = pc0 == 2 or pc1 == 2
  // Hub.scala:1332-1337, :1341-1346, :1383-1386 — upstream is pulled only while the buffer has room, and
  // with a positive startAfterNrOfConsumers only once that many consumers were attached.
  val partitionCanPublish =
    pClosed == 0 and partitionTotal < PARTITION_BUF and (pInitialized or pStartAfter == 0)
  // How a hub that has stopped ends a consumer that registers.
  pure def partitionEndCode(closed: int): int = if (closed == 2) 5 else 3
  pure def partitionEnd(c: int, code: int): int = if (c == 1 or c == 2) code else c

  action partitionKeepQueues: bool = all {
    pq0' = pq0, pq1' = pq1, pPend' = pPend, keepWaiting,
    pDropped' = pDropped, pOutstanding' = pOutstanding, pStrayed' = pStrayed,
  }

  // The hub stops: it ends its consumers with `code` and discards every element.
  action partitionStop(closed: int, code: int): bool = all {
    pc0' = partitionEnd(pc0, code), pc1' = partitionEnd(pc1, code),
    pq0' = 0, pq1' = 0, pPend' = 0, pWait0' = 0, pWait1' = 0, pWaitDrop' = 0,
    pDropped' = pDropped, pOutstanding' = 0, pStrayed' = pStrayed,
    pClosed' = closed, keepStart,
  }

  // Hub.scala:1510-1530 — a registration waits for the hub; a hub that has stopped completes or fails
  // the consumer at once (closed state).
  action partitionRegister0: bool = all {
    lastAction' = Taken({ name: "partitionRegister0" }),
    pc0 == 0, pClosed != 1,
    pc0' = if (pClosed == 0) 1 else partitionEndCode(pClosed), pc1' = pc1,
    pClosed' = pClosed, keepStart, partitionKeepQueues,
    keepMerge, keepBroadcast,
  }

  action partitionRegister1: bool = all {
    lastAction' = Taken({ name: "partitionRegister1" }),
    pc1 == 0, pClosed != 1,
    pc0' = pc0, pc1' = if (pClosed == 0) 1 else partitionEndCode(pClosed),
    pClosed' = pClosed, keepStart, partitionKeepQueues,
    keepMerge, keepBroadcast,
  }

  // Hub.scala:1403-1430 — RegistrationPending attaches every registered consumer. Once enough of them
  // are attached, each waiting element goes through the partitioner like any other one. The UnRegister
  // of a consumer that has left meanwhile comes behind it, so that consumer counts, and it takes the
  // elements that the partitioner gives it.
  action partitionProcessRegistrations: bool = all {
    lastAction' = Taken({ name: "partitionProcessRegistrations" }),
    pClosed == 0, pc0 == 1 or pc1 == 1 or pLeft0 or pLeft1,
    val next0 = if (pc0 == 1) 2 else pc0
    val next1 = if (pc1 == 1) 2 else pc1
    val there0 = (next0 == 2 or pLeft0)
    val there1 = (next1 == 2 or pLeft1)
    val attached = (if (there0) 1 else 0) + (if (there1) 1 else 0)
    val gone = pWaitDrop + (if (pLeft0) pWait0 else 0) + (if (pLeft1) pWait1 else 0)
    val initialized = (pInitialized or attached >= pStartAfter)
    if (initialized and ((pWait0 > 0 and not(there0)) or (pWait1 > 0 and not(there1)))) partitionStop(4, 3)
    else all {
      pc0' = next0, pc1' = next1,
      pStartAfter' = pStartAfter, pInitialized' = initialized,
      pLeft0' = false, pLeft1' = false,
      pMostAttached' = if (attached > pMostAttached) attached else pMostAttached,
      pq0' = if (initialized and next0 == 2) pq0 + pWait0 else pq0,
      pq1' = if (initialized and next1 == 2) pq1 + pWait1 else pq1,
      pDropped' = if (initialized) pDropped + gone else pDropped,
      pOutstanding' = if (initialized) pOutstanding - gone else pOutstanding,
      pPend' = if (initialized) 0 else pPend,
      pWait0' = if (initialized) 0 else pWait0,
      pWait1' = if (initialized) 0 else pWait1,
      pWaitDrop' = if (initialized) 0 else pWaitDrop,
      pClosed' = pClosed, pStrayed' = pStrayed,
    },
    keepMerge, keepBroadcast,
  }

  // Hub.scala:1348-1352 — without a consumer the element waits, and the partitioner is not called.
  action partitionWait(for0: int, for1: int, forDrop: int): bool = all {
    partitionCanPublish, not(partitionHasConsumer),
    pc0' = pc0, pc1' = pc1, pq0' = pq0, pq1' = pq1, pPend' = pPend + 1,
    pWait0' = pWait0 + for0, pWait1' = pWait1 + for1, pWaitDrop' = pWaitDrop + forDrop,
    pDropped' = pDropped, pOutstanding' = pOutstanding + 1, pStrayed' = pStrayed,
    pClosed' = pClosed, keepStart,
    keepMerge, keepBroadcast,
  }

  action partitionPublishWaitingFor0: bool = all {
    lastAction' = Taken({ name: "partitionPublishWaitingFor0" }),
    partitionWait(1, 0, 0),
  }

  action partitionPublishWaitingFor1: bool = all {
    lastAction' = Taken({ name: "partitionPublishWaitingFor1" }),
    partitionWait(0, 1, 0),
  }

  action partitionPublishWaitingForDrop: bool = all {
    lastAction' = Taken({ name: "partitionPublishWaitingForDrop" }),
    partitionWait(0, 0, 1),
  }

  // Hub.scala:1353-1356 — the element goes to the consumer that the partitioner chose.
  action partitionRoute(to0: int, to1: int): bool = all {
    partitionCanPublish,
    pc0' = pc0, pc1' = pc1, pq0' = pq0 + to0, pq1' = pq1 + to1, pPend' = pPend, keepWaiting,
    pDropped' = pDropped, pOutstanding' = pOutstanding + 1, pStrayed' = pStrayed,
    pClosed' = pClosed, keepStart,
    keepMerge, keepBroadcast,
  }

  action partitionPublishTo0: bool = all {
    lastAction' = Taken({ name: "partitionPublishTo0" }),
    pc0 == 2,
    partitionRoute(1, 0),
  }

  action partitionPublishTo1: bool = all {
    lastAction' = Taken({ name: "partitionPublishTo1" }),
    pc1 == 2,
    partitionRoute(0, 1),
  }

  // Hub.scala:1354 — a negative partition index drops the element.
  action partitionPublishDrop: bool = all {
    lastAction' = Taken({ name: "partitionPublishDrop" }),
    partitionCanPublish, partitionHasConsumer, pDropped < BOUND,
    pc0' = pc0, pc1' = pc1, pq0' = pq0, pq1' = pq1, pPend' = pPend, keepWaiting,
    pDropped' = pDropped + 1, pOutstanding' = pOutstanding, pStrayed' = pStrayed,
    pClosed' = pClosed, keepStart,
    keepMerge, keepBroadcast,
  }

  // Hub.scala:1212-1236 — `queue.offer` throws for an id that is not attached. The exception fails the
  // operator, and `postStop` (:1446-1475) finds the hub open, so it completes the consumers at once.
  action partitionPublishUnknown: bool = all {
    lastAction' = Taken({ name: "partitionPublishUnknown" }),
    partitionCanPublish, partitionHasConsumer,
    partitionStop(4, 3),
    keepMerge, keepBroadcast,
  }

  // Hub.scala:1335-1346, :1383-1386 — the hub does not pull, so upstream keeps the element.
  action partitionOfferRefused: bool = all {
    lastAction' = Taken({ name: "partitionOfferRefused" }),
    not(partitionCanPublish),
    keepPartition, keepMerge, keepBroadcast,
  }

  action partitionConsume: bool = all {
    lastAction' = Taken({ name: "partitionConsume" }),
    pq0 > 0 or pq1 > 0,
    pc0' = pc0, pc1' = pc1,
    pq0' = if (pq0 > 0) pq0 - 1 else pq0,
    pq1' = if (pq0 > 0) pq1 else pq1 - 1,
    pPend' = pPend, keepWaiting, pDropped' = pDropped, pStrayed' = pStrayed,
    pOutstanding' = pOutstanding - 1,
    pClosed' = pClosed, keepStart,
    keepMerge, keepBroadcast,
  }

  // Hub.scala:1422-1430 — unregister removes the consumer's queue; with upstream
  // closed and no consumer left the hub completes.
  action partitionConsumerEnds0: bool = all {
    pc0 == 1 or pc0 == 2,
    pc0' = 4, pc1' = pc1, pq0' = 0, pq1' = pq1,
    pPend' = pPend, keepWaiting, pDropped' = pDropped, pStrayed' = pStrayed,
    pOutstanding' = pOutstanding - pq0,
    pClosed' = if (pClosed == 1 and pc1 != 2) 3 else pClosed, partitionLeaves(pc0 == 1, false),
    keepMerge, keepBroadcast,
  }

  action partitionUnregister0: bool = all {
    lastAction' = Taken({ name: "partitionUnregister0" }),
    partitionConsumerEnds0,
  }

  action partitionUnregister1: bool = all {
    lastAction' = Taken({ name: "partitionUnregister1" }),
    pc1 == 1 or pc1 == 2,
    pc0' = pc0, pc1' = 4, pq0' = pq0, pq1' = 0,
    pPend' = pPend, keepWaiting, pDropped' = pDropped, pStrayed' = pStrayed,
    pOutstanding' = pOutstanding - pq1,
    pClosed' = if (pClosed == 1 and pc0 != 2) 3 else pClosed, partitionLeaves(false, pc1 == 1),
    keepMerge, keepBroadcast,
  }

  // Hub.scala:1552-1555 — `postStop` of a consumer runs however the consumer ends.
  action partitionConsumerVanish0: bool = all {
    lastAction' = Taken({ name: "partitionConsumerVanish0" }),
    partitionConsumerEnds0,
  }

  // Hub.scala:1446-1475 — `postStop` of the hub runs however the hub ends, also before the consumers
  // have read their queues.
  action partitionHubVanish: bool = all {
    lastAction' = Taken({ name: "partitionHubVanish" }),
    pClosed == 0 or pClosed == 1,
    partitionStop(3, 3),
    keepMerge, keepBroadcast,
  }

  // Hub.scala:1370-1381 — upstream finish completes at once without consumers;
  // otherwise it queues Completed behind each consumer's elements.
  action partitionUpstreamFinish: bool = all {
    lastAction' = Taken({ name: "partitionUpstreamFinish" }),
    pClosed == 0,
    if (partitionHasConsumer) all {
      pc0' = if (pc0 == 1) 3 else pc0, pc1' = if (pc1 == 1) 3 else pc1,
      pClosed' = 1, keepStart, partitionKeepQueues,
    } else partitionStop(3, 3),
    keepMerge, keepBroadcast,
  }

  // Hub.scala:1378-1381, :1537-1550 — a consumer that has read its queue reaches
  // Completed and completes.
  action partitionConsumerCompletes: bool = all {
    lastAction' = Taken({ name: "partitionConsumerCompletes" }),
    pClosed == 1,
    (pc0 == 2 and pq0 == 0) or (pc1 == 2 and pq1 == 0),
    val done0 = (pc0 == 2 and pq0 == 0)
    val nextPc0 = if (done0) 3 else pc0
    val nextPc1 = if (done0) pc1 else 3
    all {
      pc0' = nextPc0, pc1' = nextPc1,
      pClosed' = if (nextPc0 != 2 and nextPc1 != 2) 3 else 1,
      keepStart, partitionKeepQueues,
      keepMerge, keepBroadcast,
    },
  }

  // Hub.scala:1433-1475 — failure sends HubCompleted(Some(ex)) to every consumer,
  // which fails at once and skips its buffered elements.
  action partitionUpstreamFail: bool = all {
    lastAction' = Taken({ name: "partitionUpstreamFail" }),
    pClosed == 0,
    partitionStop(2, 5),
    keepMerge, keepBroadcast,
  }

  // The actions below differ from each other in one value only. For Apalache, hub_verify takes each group as
  // one transition.
  action broadcastFailOrStop: bool = {
    nondet kind = Set(1, 2).oneOf()
    all {
      lastAction' = Taken({ name: if (kind == 1) "broadcastHubStop" else "broadcastUpstreamFail" }),
      broadcastEnd(kind),
    }
  }

  action partitionPublishWaiting: bool = {
    nondet choice = Set(0, 1, 2).oneOf()
    all {
      lastAction' = Taken({ name:
        if (choice == 0) "partitionPublishWaitingFor0"
        else if (choice == 1) "partitionPublishWaitingFor1"
        else "partitionPublishWaitingForDrop" }),
      partitionWait(if (choice == 0) 1 else 0, if (choice == 1) 1 else 0, if (choice == 2) 1 else 0),
    }
  }

  action partitionPublishToEither: bool = {
    nondet choice = Set(0, 1).oneOf()
    all {
      lastAction' = Taken({ name: if (choice == 0) "partitionPublishTo0" else "partitionPublishTo1" }),
      (if (choice == 0) pc0 else pc1) == 2,
      partitionRoute(1 - choice, choice),
    }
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
    mergeProducerVanish0,
    mergeHubVanish,
    mergeConsumerWaits,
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
    broadcastConsumerVanish0,
    broadcastHubVanish,
    partitionRegister0,
    partitionRegister1,
    partitionProcessRegistrations,
    partitionPublishWaitingFor0,
    partitionPublishWaitingFor1,
    partitionPublishWaitingForDrop,
    partitionPublishTo0,
    partitionPublishTo1,
    partitionPublishDrop,
    partitionPublishUnknown,
    partitionOfferRefused,
    partitionConsume,
    partitionUnregister0,
    partitionUnregister1,
    partitionUpstreamFinish,
    partitionConsumerCompletes,
    partitionUpstreamFail,
    partitionConsumerVanish0,
    partitionHubVanish,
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
  val partitionRoutesOnlyToActive = (pq0 > 0 implies pc0 == 2) and (pq1 > 0 implies pc1 == 2)
  // A failure of upstream fails the consumers; every other end completes them.
  val partitionClosedNotifiesConsumers = and {
    pClosed >= 2 implies (pc0 != 1 and pc0 != 2 and pc1 != 1 and pc1 != 2),
    (pc0 == 5 or pc1 == 5) implies pClosed == 2,
  }
  // The partitioner decides for every element, also for one that waited for a consumer.
  val partitionFollowsPartitioner = pStrayed == 0
  val partitionWaitsOnlyWithoutConsumers = and {
    pPend == pWait0 + pWait1 + pWaitDrop,
    pPend > 0 implies not(partitionHasConsumer),
  }
  val partitionStartsWithEnoughConsumers =
    (pStartAfter > 0 and not(pInitialized)) implies (partitionTotal == 0 and pDropped == 0)
  // A consumer counts at the start also when it left before the hub handled its registration.
  val partitionCountsEveryRegistration =
    (pClosed == 0 and pStartAfter > 0) implies (pInitialized iff pMostAttached >= pStartAfter)
  // Elements published and not yet consumed, dropped by index or discarded
  // (unregister, failure) are exactly the ones still queued or pending.
  val partitionElementsAccounted = pOutstanding == pq0 + pq1 + pPend

  // Hub.scala:401-404, :965-973, :1552-1555 — no hub counts on a peer whose handle is gone.
  val vanishedPeersAreForgotten = mp0 != 6 and bc0 != 6 and pc0 != 6

  val invariant = and {
    vanishedPeersAreForgotten,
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
    partitionFollowsPartitioner,
    partitionWaitsOnlyWithoutConsumers,
    partitionStartsWithEnoughConsumers,
    partitionCountsEveryRegistration,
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
    partitionTotal >= PARTITION_BUF, pc0 == 2,
    pc0' = pc0, pc1' = pc1, pq0' = pq0 + 1, pq1' = pq1, pPend' = pPend, keepWaiting,
    pDropped' = pDropped, pOutstanding' = pOutstanding + 1, pStrayed' = pStrayed,
    pClosed' = pClosed, keepStart,
    keepMerge, keepBroadcast,
  }

  // Routes an element to a consumer that has unregistered.
  action bugRouteToUnregistered: bool = all {
    lastAction' = Taken({ name: "bugRouteToUnregistered" }),
    pc0 == 4,
    pc0' = pc0, pc1' = pc1, pq0' = pq0 + 1, pq1' = pq1, pPend' = pPend, keepWaiting,
    pDropped' = pDropped, pOutstanding' = pOutstanding + 1, pStrayed' = pStrayed,
    pClosed' = pClosed, keepStart,
    keepMerge, keepBroadcast,
  }

  // Closing the PartitionHub forgets a registered consumer.
  action bugPartitionCloseSkipsConsumer: bool = all {
    lastAction' = Taken({ name: "bugPartitionCloseSkipsConsumer" }),
    pClosed == 0, pc0 == 2,
    pc0' = pc0, pc1' = partitionEnd(pc1, 5), pq0' = 0, pq1' = 0,
    pPend' = 0, pWait0' = 0, pWait1' = 0, pWaitDrop' = 0,
    pDropped' = pDropped, pOutstanding' = 0, pStrayed' = pStrayed,
    pClosed' = 2, keepStart,
    keepMerge, keepBroadcast,
  }

  // Normal upstream finish throws away elements the consumers have not read.
  action bugPartitionFinishDropsBuffered: bool = all {
    lastAction' = Taken({ name: "bugPartitionFinishDropsBuffered" }),
    pClosed == 0, pc0 == 2, pq0 > 0,
    pc0' = pc0, pc1' = pc1, pq0' = 0, pq1' = pq1, pPend' = pPend, keepWaiting,
    pDropped' = pDropped, pOutstanding' = pOutstanding, pStrayed' = pStrayed,
    pClosed' = 1, keepStart,
    keepMerge, keepBroadcast,
  }

  // The first consumer takes every waiting element, whatever the partitioner says.
  action bugWaitingSkipsPartitioner: bool = all {
    lastAction' = Taken({ name: "bugWaitingSkipsPartitioner" }),
    pClosed == 0, pc0 == 1, pPend > 0,
    pc0' = 2, pc1' = pc1, pq0' = pq0 + pPend, pq1' = pq1,
    pPend' = 0, pWait0' = 0, pWait1' = 0, pWaitDrop' = 0,
    pDropped' = pDropped, pOutstanding' = pOutstanding, pStrayed' = pStrayed + pWait1 + pWaitDrop,
    pClosed' = pClosed, pStartAfter' = pStartAfter, pInitialized' = true,
    pLeft0' = pLeft0, pLeft1' = pLeft1, pMostAttached' = 1,
    keepMerge, keepBroadcast,
  }

  // An element for an unknown consumer disappears, and the hub goes on.
  action bugUnknownConsumerDrops: bool = all {
    lastAction' = Taken({ name: "bugUnknownConsumerDrops" }),
    partitionCanPublish, partitionHasConsumer,
    pc0' = pc0, pc1' = pc1, pq0' = pq0, pq1' = pq1, pPend' = pPend, keepWaiting,
    pDropped' = pDropped, pOutstanding' = pOutstanding, pStrayed' = pStrayed + 1,
    pClosed' = pClosed, keepStart,
    keepMerge, keepBroadcast,
  }

  // The hub routes to the first consumer although it has to wait for a second one.
  action bugStartsTooEarly: bool = all {
    lastAction' = Taken({ name: "bugStartsTooEarly" }),
    pClosed == 0, not(pInitialized), pStartAfter > 0, pc0 == 2,
    pc0' = pc0, pc1' = pc1, pq0' = pq0 + 1, pq1' = pq1, pPend' = pPend, keepWaiting,
    pDropped' = pDropped, pOutstanding' = pOutstanding + 1, pStrayed' = pStrayed,
    pClosed' = pClosed, keepStart,
    keepMerge, keepBroadcast,
  }

  // Two consumers registered, but the hub forgets the one that has left and does not start.
  action bugLeaverIsNotCounted: bool = all {
    lastAction' = Taken({ name: "bugLeaverIsNotCounted" }),
    pClosed == 0, not(pInitialized), pStartAfter == 2, pLeft0, pc1 == 1,
    pc0' = pc0, pc1' = 2, pStartAfter' = pStartAfter, pInitialized' = false,
    pLeft0' = false, pLeft1' = false, pMostAttached' = 2,
    pClosed' = pClosed, partitionKeepQueues,
    keepMerge, keepBroadcast,
  }

  // The handle of a peer goes, and the hub keeps counting on the peer.
  action bugVanishedProducerStaysLive: bool = all {
    lastAction' = Taken({ name: "bugVanishedProducerStaysLive" }),
    mergeLiveProducer(mp0),
    mp0' = 6, mp1' = mp1, mBuf' = mBuf, mDelivered' = mDelivered,
    mDraining' = mDraining, mStopped' = mStopped, mCompleted' = mCompleted,
    mAtDrain0' = mAtDrain0, mAtDrain1' = mAtDrain1,
    mQueue' = mQueue, keepDemand, keepBroadcast, keepPartition,
  }

  action bugVanishedConsumerHoldsBroadcastHead: bool = all {
    lastAction' = Taken({ name: "bugVanishedConsumerHoldsBroadcastHead" }),
    bc0 == 2,
    bc0' = 6, bc1' = bc1, bo0' = bo0, bo1' = bo1,
    bHead' = bHead, bTail' = bTail, bUpstreamDone' = bUpstreamDone, bClosed' = bClosed,
    bLockHeld' = bLockHeld, bInCallback' = bInCallback,
    keepMerge, keepPartition,
  }

  action bugVanishedConsumerKeepsPartitionQueue: bool = all {
    lastAction' = Taken({ name: "bugVanishedConsumerKeepsPartitionQueue" }),
    pc0 == 2,
    pc0' = 6, pc1' = pc1, pClosed' = pClosed, keepStart, partitionKeepQueues,
    keepMerge, keepBroadcast,
  }

  // The handle of a hub goes, and nothing tells its peers.
  action bugVanishedMergeHubLeavesProducer: bool = all {
    lastAction' = Taken({ name: "bugVanishedMergeHubLeavesProducer" }),
    not(mStopped),
    mp0' = mp0, mp1' = mp1, mBuf' = 0, mDelivered' = mDelivered,
    mDraining' = mDraining, mStopped' = true, mCompleted' = mCompleted,
    mAtDrain0' = mAtDrain0, mAtDrain1' = mAtDrain1,
    mQueue' = [], keepDemand, keepBroadcast, keepPartition,
  }

  action bugVanishedBroadcastHubLeavesConsumer: bool = all {
    lastAction' = Taken({ name: "bugVanishedBroadcastHubLeavesConsumer" }),
    bClosed == 0,
    bc0' = bc0, bc1' = bc1, bo0' = bo0, bo1' = bo1,
    bHead' = bHead, bTail' = bTail, bUpstreamDone' = bUpstreamDone, bClosed' = 1,
    bLockHeld' = bLockHeld, bInCallback' = bInCallback,
    keepMerge, keepPartition,
  }

  action bugVanishedPartitionHubLeavesConsumer: bool = all {
    lastAction' = Taken({ name: "bugVanishedPartitionHubLeavesConsumer" }),
    pClosed == 0,
    pc0' = pc0, pc1' = pc1, pClosed' = 3, keepStart, partitionKeepQueues,
    keepMerge, keepBroadcast,
  }

  action mutantStep: bool = any { step, bugStopLeavesQueuedRegister }

  // --- Positive witness runs ---
  run mergeHappyPathTest =
    initStartingAfter(0)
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
    initStartingAfter(0)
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
    initStartingAfter(0)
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
    initStartingAfter(0)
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
    initStartingAfter(0)
      .then(mergeProducerStart0)
      .then(mergeProcessRegister)
      .then(mergeProducerStart1)
      .then(mergeProducerPush0)
      .then(mergeConsumerCancel)
      .expect(and { invariant, mp0 == 3, mp1 == 3, mBuf == 0 })

  run broadcastSlowestControlsRateTest =
    initStartingAfter(0)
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
    initStartingAfter(0)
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
    initStartingAfter(0)
      .then(broadcastRegister0)
      .then(broadcastReleaseLock)
      .then(broadcastInitialize)
      .then(broadcastExitCallback)
      .then(broadcastRegister1)
      .then(broadcastReleaseLock)
      .then(broadcastUpstreamFail)
      .expect(and { invariant, bc0 == 3, bc1 == 3, bClosed == 2 })

  run broadcastUnregisterDuringRegistrationTest =
    initStartingAfter(0)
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
    initStartingAfter(0)
      .then(partitionRegister0)
      .then(partitionRegister1)
      .then(partitionProcessRegistrations)
      .then(partitionPublishTo1)
      .then(partitionPublishTo0)
      .then(partitionOfferRefused)
      .then(partitionConsume)
      .then(partitionPublishDrop)
      .expect(and { invariant, pq0 == 0, pq1 == 1, pDropped == 1,
                    partitionDrops(-1), not(partitionDrops(0)),
                    partitionDemandThreshold(3) == 2, partitionDemandThreshold(4) == 2 })

  run partitionWaitingElementsAreRoutedTest =
    initStartingAfter(0)
      .then(partitionPublishWaitingFor1)
      .then(partitionPublishWaitingForDrop)
      .then(partitionOfferRefused)
      .then(partitionRegister0)
      .then(partitionRegister1)
      .then(partitionProcessRegistrations)
      .then(partitionConsume)
      .expect(and { invariant, pq0 == 0, pq1 == 0, pDropped == 1, pOutstanding == 0 })

  run partitionWaitsAgainWithoutConsumersTest =
    initStartingAfter(0)
      .then(partitionRegister0)
      .then(partitionProcessRegistrations)
      .then(partitionPublishTo0)
      .then(partitionUnregister0)
      .then(partitionPublishWaitingFor1)
      .then(partitionRegister1)
      .then(partitionProcessRegistrations)
      .expect(and { invariant, pc0 == 4, pq1 == 1, pOutstanding == 1 })

  run partitionWaitingForUnknownStopsTest =
    initStartingAfter(0)
      .then(partitionPublishWaitingFor0)
      .then(partitionPublishWaitingFor1)
      .then(partitionRegister0)
      .then(partitionProcessRegistrations)
      .then(partitionRegister1)
      .expect(and { invariant, pClosed == 4, pc0 == 3, pc1 == 3, pOutstanding == 0 })

  run partitionUnknownConsumerStopsTest =
    initStartingAfter(0)
      .then(partitionRegister0)
      .then(partitionRegister1)
      .then(partitionProcessRegistrations)
      .then(partitionPublishTo1)
      .then(partitionPublishUnknown)
      .then(partitionOfferRefused)
      .expect(and { invariant, pClosed == 4, pc0 == 3, pc1 == 3, pq1 == 0 })

  run partitionStartsAfterTwoConsumersTest =
    initStartingAfter(2)
      .then(partitionOfferRefused)
      .then(partitionRegister0)
      .then(partitionProcessRegistrations)
      .then(partitionOfferRefused)
      .then(partitionRegister1)
      .then(partitionProcessRegistrations)
      .then(partitionPublishTo1)
      .then(partitionUnregister1)
      .then(partitionPublishTo0)
      .expect(and { invariant, pInitialized, pc1 == 4, pq0 == 1 })

  run partitionCountsConsumerThatLeftTest =
    initStartingAfter(2)
      .then(partitionRegister0)
      .then(partitionRegister1)
      .then(partitionUnregister0)
      .then(partitionProcessRegistrations)
      .then(partitionPublishTo1)
      .expect(and { invariant, pInitialized, pc0 == 4, pq1 == 1 })

  run partitionWaitingElementGoesWithItsConsumerTest =
    initStartingAfter(0)
      .then(partitionPublishWaitingFor0)
      .then(partitionPublishWaitingFor1)
      .then(partitionRegister0)
      .then(partitionRegister1)
      .then(partitionUnregister0)
      .then(partitionProcessRegistrations)
      .expect(and { invariant, pc0 == 4, pDropped == 1, pq1 == 1 })

  run partitionUnregisterTest =
    initStartingAfter(0)
      .then(partitionRegister0)
      .then(partitionRegister1)
      .then(partitionProcessRegistrations)
      .then(partitionPublishTo0)
      .then(partitionPublishTo1)
      .then(partitionUnregister0)
      .then(partitionConsume)
      .then(partitionUnregister1)
      .expect(and { invariant, pc0 == 4, pc1 == 4, pq0 == 0, pq1 == 0 })

  run partitionCloseNotifiesConsumersTest =
    initStartingAfter(0)
      .then(partitionRegister0)
      .then(partitionProcessRegistrations)
      .then(partitionPublishTo0)
      .then(partitionUpstreamFail)
      .then(partitionRegister1)
      .expect(and { invariant, pc0 == 5, pc1 == 5, pq0 == 0, pClosed == 2, pOutstanding == 0 })

  run partitionUpstreamFinishTest =
    initStartingAfter(0)
      .then(partitionRegister0)
      .then(partitionProcessRegistrations)
      .then(partitionPublishTo0)
      .then(partitionUpstreamFinish)
      .then(partitionConsume)
      .then(partitionConsumerCompletes)
      .then(partitionRegister1)
      .expect(and { invariant, pc0 == 3, pc1 == 3, pClosed == 3, pOutstanding == 0 })

  run partitionUpstreamFinishWithoutConsumersTest =
    initStartingAfter(0)
      .then(partitionPublishWaitingFor0)
      .then(partitionRegister0)
      .then(partitionUpstreamFinish)
      .expect(and { invariant, pc0 == 3, pClosed == 3, pOutstanding == 0 })

  // A producer that goes while it is waiting or attached does not hold back draining.
  run mergeVanishedProducersTest =
    initStartingAfter(0)
      .then(mergeProducerStart0)
      .then(mergeProducerStart1)
      .then(mergeProducerVanish0)
      .then(mergeProcessRegister)
      .expect(and { invariant, mp0 == 4, mp1 == 2 })
      .then(mergeProducerPush1)
      .then(mergeStartDraining)
      .then(mergeConsumerPull)
      .then(mergeConsumerWaits)
      .then(mergeProducerFinish)
      .then(mergeDrainComplete)
      .expect(and { invariant, mCompleted })

  run mergeVanishedActiveProducerTest =
    initStartingAfter(0)
      .then(mergeProducerStart0)
      .then(mergeProcessRegister)
      .then(mergeProducerPush0)
      .then(mergeStartDraining)
      .then(mergeProducerVanish0)
      .then(mergeConsumerPull)
      .then(mergeDrainComplete)
      .expect(and { invariant, mp0 == 4, mCompleted, mDelivered == 1 })

  run mergeVanishedHubTest =
    initStartingAfter(0)
      .then(mergeProducerStart0)
      .then(mergeProcessRegister)
      .then(mergeProducerPush0)
      .then(mergeProducerStart1)
      .then(mergeHubVanish)
      .expect(and { invariant, mp0 == 3, mp1 == 3, mBuf == 0 })

  run broadcastVanishedConsumerTest =
    initStartingAfter(0)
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
      .then(broadcastConsume1)
      .then(broadcastConsumerVanish0)
      .then(broadcastPublish)
      .expect(and { invariant, bc0 == 4, bHead == 1, bTail == 3 })

  run broadcastVanishedHubTest =
    initStartingAfter(0)
      .then(broadcastRegister0)
      .then(broadcastReleaseLock)
      .then(broadcastInitialize)
      .then(broadcastExitCallback)
      .then(broadcastRegister1)
      .then(broadcastReleaseLock)
      .then(broadcastHubVanish)
      .expect(and { invariant, bc0 == 3, bc1 == 3 })

  run partitionVanishedConsumerTest =
    initStartingAfter(0)
      .then(partitionRegister0)
      .then(partitionRegister1)
      .then(partitionProcessRegistrations)
      .then(partitionPublishTo0)
      .then(partitionPublishTo1)
      .then(partitionConsumerVanish0)
      .then(partitionPublishTo1)
      .expect(and { invariant, pc0 == 4, pq0 == 0, pq1 == 2 })

  run partitionVanishedHubTest =
    initStartingAfter(0)
      .then(partitionRegister0)
      .then(partitionProcessRegistrations)
      .then(partitionPublishTo0)
      .then(partitionUpstreamFinish)
      .then(partitionHubVanish)
      .then(partitionRegister1)
      .expect(and { invariant, pc0 == 3, pc1 == 3, pq0 == 0, pClosed == 3 })

  // --- Negative-control runs ---
  run bugVanishedProducerStaysLiveTest =
    initStartingAfter(0)
      .then(mergeProducerStart0)
      .then(mergeProcessRegister)
      .then(mergeStartDraining)
      .then(bugVanishedProducerStaysLive)
      .expect(not(vanishedPeersAreForgotten) and not(invariant))
      .then(mergeConsumerWaits)

  run bugVanishedConsumerHoldsBroadcastHeadTest =
    initStartingAfter(0)
      .then(broadcastRegister0)
      .then(broadcastReleaseLock)
      .then(broadcastInitialize)
      .then(broadcastExitCallback)
      .then(broadcastRegister1)
      .then(broadcastReleaseLock)
      .then(broadcastInitialize)
      .then(broadcastExitCallback)
      .then(broadcastPublish)
      .then(broadcastConsume1)
      .then(bugVanishedConsumerHoldsBroadcastHead)
      .expect(not(vanishedPeersAreForgotten) and not(invariant))

  run bugVanishedConsumerKeepsPartitionQueueTest =
    initStartingAfter(0)
      .then(partitionRegister0)
      .then(partitionProcessRegistrations)
      .then(partitionPublishTo0)
      .then(bugVanishedConsumerKeepsPartitionQueue)
      .expect(not(vanishedPeersAreForgotten) and not(invariant))

  run bugVanishedMergeHubLeavesProducerTest =
    initStartingAfter(0)
      .then(mergeProducerStart0)
      .then(mergeProcessRegister)
      .then(bugVanishedMergeHubLeavesProducer)
      .expect(not(mergeStopCancelsProducers) and not(invariant))

  run bugVanishedBroadcastHubLeavesConsumerTest =
    initStartingAfter(0)
      .then(broadcastRegister0)
      .then(broadcastReleaseLock)
      .then(broadcastInitialize)
      .then(broadcastExitCallback)
      .then(bugVanishedBroadcastHubLeavesConsumer)
      .expect(not(broadcastClosedNotifiesConsumers) and not(invariant))

  run bugVanishedPartitionHubLeavesConsumerTest =
    initStartingAfter(0)
      .then(partitionRegister0)
      .then(partitionProcessRegistrations)
      .then(bugVanishedPartitionHubLeavesConsumer)
      .expect(not(partitionClosedNotifiesConsumers) and not(invariant))

  run bugAdmitWhileDrainingTest =
    initStartingAfter(0)
      .then(mergeStartDraining)
      .then(bugAdmitWhileDraining)
      .expect(not(mergeNoAdmissionWhileDraining) and not(invariant))

  run bugAdmitAfterProducerSwapWhileDrainingTest =
    initStartingAfter(0)
      .then(mergeProducerStart1)
      .then(mergeProcessRegister)
      .then(mergeStartDraining)
      .then(mergeProducerFinish)
      .then(bugAdmitWhileDraining)
      .expect(not(mergeNoAdmissionWhileDraining) and not(invariant))

  run bugPartitionFinishDropsBufferedTest =
    initStartingAfter(0)
      .then(partitionRegister0)
      .then(partitionProcessRegistrations)
      .then(partitionPublishTo0)
      .then(bugPartitionFinishDropsBuffered)
      .expect(not(partitionElementsAccounted) and not(invariant))

  run bugPartitionCloseSkipsConsumerTest =
    initStartingAfter(0)
      .then(partitionRegister0)
      .then(partitionProcessRegistrations)
      .then(bugPartitionCloseSkipsConsumer)
      .expect(not(partitionClosedNotifiesConsumers) and not(invariant))

  run bugPushWithoutDemandTest =
    initStartingAfter(0)
      .then(mergeProducerStart0)
      .then(mergeProcessRegister)
      .then(3.reps(_ => mergeProducerPush0))
      .then(bugPushWithoutDemand)
      .expect(not(mergeProducerBufferBounded) and not(invariant))

  run bugDemandAfterEveryReadTest =
    initStartingAfter(0)
      .then(mergeProducerStart0)
      .then(mergeProcessRegister)
      .then(3.reps(_ => mergeProducerPush0))
      .then(bugDemandAfterEveryRead)
      .expect(not(mergeDemandAccounted) and not(invariant))
      .then(mergeProducerPush0)

  run bugDemandToOtherProducerTest =
    initStartingAfter(0)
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
    initStartingAfter(0)
      .then(mergeProducerStart0)
      .then(bugStopLeavesQueuedRegister)
      .expect(not(mergeStopCancelsProducers) and not(invariant))

  run bugDrainCompletesWithBufferedTest =
    initStartingAfter(0)
      .then(mergeProducerStart0)
      .then(mergeProcessRegister)
      .then(mergeProducerPush0)
      .then(mergeStartDraining)
      .then(bugDrainCompletesWithBuffered)
      .expect(not(mergeDrainCompletesWhenEmpty) and not(invariant))

  run bugPublishBeyondBufferTest =
    initStartingAfter(0)
      .then(broadcastPublish)
      .then(broadcastPublish)
      .then(bugPublishBeyondBuffer)
      .expect(not(broadcastBufferBounded) and not(invariant))

  run bugHeadPassesSlowConsumerTest =
    initStartingAfter(0)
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
    initStartingAfter(0)
      .then(broadcastRegister0)
      .then(broadcastReleaseLock)
      .then(bugCloseSkipsPendingRegistration)
      .expect(not(broadcastClosedNotifiesConsumers) and not(invariant))

  run bugInitializeUnderLockTest =
    initStartingAfter(0)
      .then(broadcastRegister0)
      .then(bugInitializeUnderLock)
      .expect(not(broadcastNoCallbackUnderLock) and not(invariant))

  run bugPartitionIgnoresBackpressureTest =
    initStartingAfter(0)
      .then(partitionRegister0)
      .then(partitionProcessRegistrations)
      .then(partitionPublishTo0)
      .then(partitionPublishTo0)
      .then(bugPartitionIgnoresBackpressure)
      .expect(not(partitionBufferBounded) and not(invariant))

  run bugRouteToUnregisteredTest =
    initStartingAfter(0)
      .then(partitionRegister0)
      .then(partitionProcessRegistrations)
      .then(partitionUnregister0)
      .then(bugRouteToUnregistered)
      .expect(not(partitionRoutesOnlyToActive) and not(invariant))

  run bugWaitingSkipsPartitionerTest =
    initStartingAfter(0)
      .then(partitionPublishWaitingForDrop)
      .then(partitionRegister0)
      .then(bugWaitingSkipsPartitioner)
      .expect(not(partitionFollowsPartitioner) and not(invariant))

  run bugUnknownConsumerDropsTest =
    initStartingAfter(0)
      .then(partitionRegister0)
      .then(partitionProcessRegistrations)
      .then(bugUnknownConsumerDrops)
      .expect(not(partitionFollowsPartitioner) and not(invariant))

  run bugStartsTooEarlyTest =
    initStartingAfter(2)
      .then(partitionRegister0)
      .then(partitionProcessRegistrations)
      .then(bugStartsTooEarly)
      .expect(not(partitionStartsWithEnoughConsumers) and not(invariant))

  run bugLeaverIsNotCountedTest =
    initStartingAfter(2)
      .then(partitionRegister0)
      .then(partitionRegister1)
      .then(partitionUnregister0)
      .then(bugLeaverIsNotCounted)
      .then(partitionOfferRefused)
      .expect(not(partitionCountsEveryRegistration) and not(invariant))
}

// What Quint Verify checks: the invariant of `hub` in every state that `hub::step` reaches, with fewer
// transitions (`quint run` and the replay use `hub::step` itself).
//   - One hub moves in each execution. An action of one hub neither reads nor writes the state of another
//     one, and no part of the invariant but `vanishedPeersAreForgotten`, a conjunction with one part for each
//     hub, reads more than one hub. So whatever breaks the invariant within n steps of `hub::step` also breaks
//     it within n steps of one hub alone.
//   - Actions that differ in one value are one transition with a free value.
//   - Left out are the actions that change nothing but `lastAction` (mergeProducerPushRefused0,
//     mergeConsumerWaits, partitionOfferRefused, idle) and those whose body another action shares
//     (mergeHubVanish with mergeConsumerCancel, broadcastHubVanish with broadcastHubStop,
//     partitionConsumerVanish0 with partitionUnregister0).
// A new action of `hub::step` belongs here too, unless one of these reasons covers it.
module hub_verify {
  import hub as h

  // The hub that moves: "merge", "broadcast" or "partition".
  var moving: str

  action init: bool = {
    nondet chosen = Set("merge", "broadcast", "partition").oneOf()
    all { moving' = chosen, h::init }
  }

  action mergeStep: bool = any {
    h::mergeProducerStart0,
    h::mergeProducerStart1,
    h::mergeProcessRegister,
    h::mergeProducerPush0,
    h::mergeProducerPush1,
    h::mergeConsumerPull,
    h::mergeProducerFinish,
    h::mergeStartDraining,
    h::mergeDrainComplete,
    h::mergeConsumerCancel,
    h::mergeProducerVanish0,
  }

  action broadcastStep: bool = any {
    h::broadcastRegister0,
    h::broadcastRegister1,
    h::broadcastReleaseLock,
    h::broadcastInitialize,
    h::broadcastExitCallback,
    h::broadcastPublish,
    h::broadcastConsume0,
    h::broadcastConsume1,
    h::broadcastConsumerCancel0,
    h::broadcastConsumerCancel1,
    h::broadcastUpstreamFinish,
    h::broadcastConsumerReachesEnd,
    h::broadcastConsumerVanish0,
    h::broadcastFailOrStop,
  }

  action partitionStep: bool = any {
    h::partitionRegister0,
    h::partitionRegister1,
    h::partitionProcessRegistrations,
    h::partitionPublishWaiting,
    h::partitionPublishToEither,
    h::partitionPublishDrop,
    h::partitionPublishUnknown,
    h::partitionConsume,
    h::partitionUnregister0,
    h::partitionUnregister1,
    h::partitionUpstreamFinish,
    h::partitionConsumerCompletes,
    h::partitionUpstreamFail,
    h::partitionHubVanish,
  }

  action step: bool = all {
    moving' = moving,
    any {
      all { moving == "merge", mergeStep },
      all { moving == "broadcast", broadcastStep },
      all { moving == "partition", partitionStep },
    },
  }

  val invariant = h::invariant
}
