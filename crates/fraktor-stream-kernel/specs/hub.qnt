// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// Clean-room Quint specification of MergeHub / BroadcastHub / PartitionHub
// (Pekko v2.0.0, commit 9fbd2283b1cf701c90a1223bf621942c191db61f).
//
// Sources:
//   - stream/src/main/scala/org/apache/pekko/stream/scaladsl/Hub.scala:227-362  (MergeHub consumer logic)
//   - stream/src/main/scala/org/apache/pekko/stream/scaladsl/Hub.scala:377-430  (MergeHub producer sink)
//   - stream/src/main/scala/org/apache/pekko/stream/scaladsl/Hub.scala:576-871  (BroadcastHub sink logic)
//   - stream/src/main/scala/org/apache/pekko/stream/scaladsl/Hub.scala:879-992  (BroadcastHub consumer source)
//   - stream/src/main/scala/org/apache/pekko/stream/scaladsl/Hub.scala:1296-1480 (PartitionHub sink logic)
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
  var mp0: int
  var mp1: int
  var mBuf: int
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

  // Hub.scala:1296 — PartitionHub demand threshold.
  pure def partitionDemandThreshold(bufferSize: int): int = (bufferSize / 2) + (bufferSize % 2)

  // Hub.scala:1354 — a negative partition index drops the element.
  pure def partitionDrops(index: int): bool = index < 0

  action init: bool = all {
    mp0' = 0, mp1' = 0, mBuf' = 0, mDelivered' = 0,
    mDraining' = false, mStopped' = false, mCompleted' = false,
    mAtDrain0' = false, mAtDrain1' = false,
    bc0' = 0, bc1' = 0, bo0' = 0, bo1' = 0, bHead' = 0, bTail' = 0,
    bUpstreamDone' = false, bClosed' = 0, bLockHeld' = false, bInCallback' = false,
    pc0' = 0, pc1' = 0, pq0' = 0, pq1' = 0, pPend' = 0, pDropped' = 0, pClosed' = 0,
    pOutstanding' = 0,
  }

  action keepMerge: bool = all {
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
    mp0 == 0,
    mp0' = if (mergeGateOpen) 1 else 3,
    mp1' = mp1, mBuf' = mBuf, mDelivered' = mDelivered,
    mDraining' = mDraining, mStopped' = mStopped, mCompleted' = mCompleted,
    mAtDrain0' = mAtDrain0, mAtDrain1' = mAtDrain1,
    keepBroadcast, keepPartition,
  }

  action mergeProducerStart1: bool = all {
    mp1 == 0,
    mp0' = mp0, mp1' = if (mergeGateOpen) 1 else 3,
    mBuf' = mBuf, mDelivered' = mDelivered,
    mDraining' = mDraining, mStopped' = mStopped, mCompleted' = mCompleted,
    mAtDrain0' = mAtDrain0, mAtDrain1' = mAtDrain1,
    keepBroadcast, keepPartition,
  }

  // Hub.scala:282-284 — the consumer processes a queued Register.
  action mergeProcessRegister: bool = all {
    not(mStopped), mp0 == 1 or mp1 == 1,
    mp0' = if (mp0 == 1) 2 else mp0,
    mp1' = if (mp0 == 1) mp1 else 2,
    mBuf' = mBuf, mDelivered' = mDelivered,
    mDraining' = mDraining, mStopped' = mStopped, mCompleted' = mCompleted,
    mAtDrain0' = mAtDrain0, mAtDrain1' = mAtDrain1,
    keepBroadcast, keepPartition,
  }

  // Hub.scala:406-408, :306-310 — an admitted producer keeps enqueueing even
  // when the total buffer is full (its per-producer demand bounds it).
  action mergeProducerPush: bool = all {
    not(mStopped), mp0 == 2 or mp1 == 2, mBuf < BOUND,
    mp0' = mp0, mp1' = mp1, mBuf' = mBuf + 1, mDelivered' = mDelivered,
    mDraining' = mDraining, mStopped' = mStopped, mCompleted' = mCompleted,
    mAtDrain0' = mAtDrain0, mAtDrain1' = mAtDrain1,
    keepBroadcast, keepPartition,
  }

  // Hub.scala:263, :277-280 — onPull polls one element.
  action mergeConsumerPull: bool = all {
    not(mStopped), mBuf > 0, mDelivered < BOUND,
    mp0' = mp0, mp1' = mp1, mBuf' = mBuf - 1, mDelivered' = mDelivered + 1,
    mDraining' = mDraining, mStopped' = mStopped, mCompleted' = mCompleted,
    mAtDrain0' = mAtDrain0, mAtDrain1' = mAtDrain1,
    keepBroadcast, keepPartition,
  }

  // Hub.scala:401-404 — producer postStop enqueues Deregister.
  action mergeProducerFinish: bool = all {
    not(mStopped), mp0 == 2 or mp1 == 2,
    mp0' = if (mp0 == 2) 4 else mp0,
    mp1' = if (mp0 == 2) mp1 else 4,
    mBuf' = mBuf, mDelivered' = mDelivered,
    mDraining' = mDraining, mStopped' = mStopped, mCompleted' = mCompleted,
    mAtDrain0' = mAtDrain0, mAtDrain1' = mAtDrain1,
    keepBroadcast, keepPartition,
  }

  // Hub.scala:184-190, :244-251 — drainAndComplete; the producers live at this
  // point are the only ones that may still finish.
  action mergeStartDraining: bool = all {
    not(mStopped), not(mDraining),
    mp0' = mp0, mp1' = mp1, mBuf' = mBuf, mDelivered' = mDelivered,
    mDraining' = true, mStopped' = mStopped, mCompleted' = mCompleted,
    mAtDrain0' = mergeLiveProducer(mp0), mAtDrain1' = mergeLiveProducer(mp1),
    keepBroadcast, keepPartition,
  }

  // Hub.scala:257-261 — complete once no producer is registered and the queue is empty.
  action mergeDrainComplete: bool = all {
    mDraining, not(mStopped), mBuf == 0,
    mp0 != 1, mp0 != 2, mp1 != 1, mp1 != 2,
    mp0' = mp0, mp1' = mp1, mBuf' = mBuf, mDelivered' = mDelivered,
    mDraining' = mDraining, mStopped' = true, mCompleted' = true,
    mAtDrain0' = mAtDrain0, mAtDrain1' = mAtDrain1,
    keepBroadcast, keepPartition,
  }

  // Hub.scala:346-362 — postStop sends Cancel to queued Register events and
  // closes every registered producer; buffered elements are discarded.
  action mergeConsumerCancel: bool = all {
    not(mStopped),
    mp0' = cancelIfLive(mp0), mp1' = cancelIfLive(mp1), mBuf' = 0, mDelivered' = mDelivered,
    mDraining' = mDraining, mStopped' = true, mCompleted' = mCompleted,
    mAtDrain0' = mAtDrain0, mAtDrain1' = mAtDrain1,
    keepBroadcast, keepPartition,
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
    bc0 == 0, not(bLockHeld), not(bInCallback),
    bc0' = if (bClosed == 0) 1 else 3, bc1' = bc1, bo0' = bo0, bo1' = bo1,
    bHead' = bHead, bTail' = bTail, bUpstreamDone' = bUpstreamDone, bClosed' = bClosed,
    bLockHeld' = (bClosed == 0), bInCallback' = bInCallback,
    keepMerge, keepPartition,
  }

  action broadcastRegister1: bool = all {
    bc1 == 0, not(bLockHeld), not(bInCallback),
    bc0' = bc0, bc1' = if (bClosed == 0) 1 else 3, bo0' = bo0, bo1' = bo1,
    bHead' = bHead, bTail' = bTail, bUpstreamDone' = bUpstreamDone, bClosed' = bClosed,
    bLockHeld' = (bClosed == 0), bInCallback' = bInCallback,
    keepMerge, keepPartition,
  }

  action broadcastReleaseLock: bool = all {
    bLockHeld,
    bc0' = bc0, bc1' = bc1, bo0' = bo0, bo1' = bo1,
    bHead' = bHead, bTail' = bTail, bUpstreamDone' = bUpstreamDone, bClosed' = bClosed,
    bLockHeld' = false, bInCallback' = bInCallback,
    keepMerge, keepPartition,
  }

  // Hub.scala:655-674, :980-984 — RegistrationPending starts the consumer at head
  // and invokes its Initialize callback outside the lock.
  action broadcastInitialize: bool = all {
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
    bInCallback,
    bc0' = bc0, bc1' = bc1, bo0' = bo0, bo1' = bo1,
    bHead' = bHead, bTail' = bTail, bUpstreamDone' = bUpstreamDone, bClosed' = bClosed,
    bLockHeld' = bLockHeld, bInCallback' = false,
    keepMerge, keepPartition,
  }

  // Hub.scala:623-626, :710, :854-861 — publish while the buffer is not full.
  action broadcastPublish: bool = all {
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
    bc0 == 2, bo0 < bTail,
    bc0' = bc0, bc1' = bc1, bo0' = bo0 + 1, bo1' = bo1,
    bHead' = minActive(2, bo0 + 1, bc1, bo1, bHead),
    bTail' = bTail, bUpstreamDone' = bUpstreamDone, bClosed' = bClosed,
    bLockHeld' = bLockHeld, bInCallback' = bInCallback,
    keepMerge, keepPartition,
  }

  action broadcastConsume1: bool = all {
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
    bc0 == 2,
    bc0' = 4, bc1' = bc1, bo0' = bo0, bo1' = bo1,
    bHead' = minActive(4, bo0, bc1, bo1, bo0),
    bTail' = bTail, bUpstreamDone' = bUpstreamDone, bClosed' = bClosed,
    bLockHeld' = bLockHeld, bInCallback' = bInCallback,
    keepMerge, keepPartition,
  }

  action broadcastConsumerCancel1: bool = all {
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
    bClosed == 0, not(bUpstreamDone),
    bc0' = bc0, bc1' = bc1, bo0' = bo0, bo1' = bo1,
    bHead' = bHead, bTail' = bTail, bUpstreamDone' = true, bClosed' = bClosed,
    bLockHeld' = bLockHeld, bInCallback' = bInCallback,
    keepMerge, keepPartition,
  }

  action broadcastConsumerReachesEnd: bool = all {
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
    bClosed == 0, not(bLockHeld), not(bInCallback),
    broadcastClose(2),
  }

  action broadcastHubStop: bool = all {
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
    partitionCanPublish, pc0 != 1, pc1 != 1,
    pc0' = pc0, pc1' = pc1, pq0' = pq0, pq1' = pq1,
    pPend' = pPend + 1, pDropped' = pDropped, pClosed' = pClosed,
    pOutstanding' = pOutstanding + 1,
    keepMerge, keepBroadcast,
  }

  action partitionPublishTo0: bool = all {
    partitionCanPublish, pc0 == 1,
    pc0' = pc0, pc1' = pc1, pq0' = pq0 + 1, pq1' = pq1,
    pPend' = pPend, pDropped' = pDropped, pClosed' = pClosed,
    pOutstanding' = pOutstanding + 1,
    keepMerge, keepBroadcast,
  }

  action partitionPublishTo1: bool = all {
    partitionCanPublish, pc1 == 1,
    pc0' = pc0, pc1' = pc1, pq0' = pq0, pq1' = pq1 + 1,
    pPend' = pPend, pDropped' = pDropped, pClosed' = pClosed,
    pOutstanding' = pOutstanding + 1,
    keepMerge, keepBroadcast,
  }

  // Hub.scala:1353-1357 — a negative partition index drops the element.
  action partitionPublishDrop: bool = all {
    partitionCanPublish, pc0 == 1 or pc1 == 1, pDropped < BOUND,
    pc0' = pc0, pc1' = pc1, pq0' = pq0, pq1' = pq1,
    pPend' = pPend, pDropped' = pDropped + 1, pClosed' = pClosed,
    pOutstanding' = pOutstanding,
    keepMerge, keepBroadcast,
  }

  action partitionConsume: bool = all {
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
    pc0 == 1,
    pc0' = 2, pc1' = pc1, pq0' = 0, pq1' = pq1,
    pPend' = pPend, pDropped' = pDropped,
    pClosed' = if (pClosed == 1 and pc1 != 1) 3 else pClosed,
    pOutstanding' = pOutstanding - pq0,
    keepMerge, keepBroadcast,
  }

  action partitionUnregister1: bool = all {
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
    pClosed == 0,
    pc0' = partitionCompleteIfLive(pc0), pc1' = partitionCompleteIfLive(pc1),
    pq0' = 0, pq1' = 0, pPend' = 0, pDropped' = pDropped,
    pClosed' = 2, pOutstanding' = 0,
    keepMerge, keepBroadcast,
  }

  action idle: bool = all { keepMerge, keepBroadcast, keepPartition }

  // MergeHub, BroadcastHub, and PartitionHub share no state or invariant terms; stepping all three
  // independently as flat scalars in one symbolic transition explores a strict superset of
  // interleaved 6-step states without 36-way transition disjunctions or record-spread overhead.
  action step: bool = {
    nondet mOp = 0.to(9).oneOf()
    nondet bOp = 0.to(14).oneOf()
    nondet pOp = 0.to(12).oneOf()
    val m0 = mOp == 0 and mp0 == 0
    val m1 = mOp == 1 and mp1 == 0
    val m2 = mOp == 2 and not(mStopped) and (mp0 == 1 or mp1 == 1)
    val m3 = mOp == 3 and not(mStopped) and (mp0 == 2 or mp1 == 2) and mBuf < BOUND
    val m4 = mOp == 4 and not(mStopped) and mBuf > 0 and mDelivered < BOUND
    val m5 = mOp == 5 and not(mStopped) and (mp0 == 2 or mp1 == 2)
    val m6 = mOp == 6 and not(mStopped) and not(mDraining)
    val m7 = mOp == 7 and mDraining and not(mStopped) and mBuf == 0 and
             mp0 != 1 and mp0 != 2 and mp1 != 1 and mp1 != 2
    val m8 = mOp == 8 and not(mStopped)
    val unlocked = not(bLockHeld) and not(bInCallback)
    val b0 = bOp == 0 and bc0 == 0 and unlocked
    val b1 = bOp == 1 and bc1 == 0 and unlocked
    val b2 = bOp == 2 and bLockHeld
    val b3 = bOp == 3 and bClosed == 0 and unlocked and (bc0 == 1 or bc1 == 1)
    val b4 = bOp == 4 and bInCallback
    val b5 = bOp == 5 and bClosed == 0 and not(bUpstreamDone) and
             bTail - bHead < BROADCAST_BUF and bTail < BOUND
    val b6 = bOp == 6 and bc0 == 2 and bo0 < bTail
    val b7 = bOp == 7 and bc1 == 2 and bo1 < bTail
    val b8 = bOp == 8 and bc0 == 2
    val b9 = bOp == 9 and bc1 == 2
    val b10 = bOp == 10 and bClosed == 0 and not(bUpstreamDone)
    val b11 = bOp == 11 and bUpstreamDone and
              ((bc0 == 2 and bo0 == bTail) or (bc1 == 2 and bo1 == bTail))
    val b11_0 = b11 and bc0 == 2 and bo0 == bTail
    val b12 = bOp == 12 and bClosed == 0 and unlocked
    val b13 = bOp == 13 and bClosed == 0 and unlocked
    val bClose = b12 or b13
    val p0 = pOp == 0 and pc0 == 0 and pClosed != 1
    val p1 = pOp == 1 and pc1 == 0 and pClosed != 1
    val p2 = pOp == 2 and partitionCanPublish and pc0 != 1 and pc1 != 1
    val p3 = pOp == 3 and partitionCanPublish and pc0 == 1
    val p4 = pOp == 4 and partitionCanPublish and pc1 == 1
    val p5 = pOp == 5 and partitionCanPublish and (pc0 == 1 or pc1 == 1) and pDropped < BOUND
    val p6 = pOp == 6 and (pq0 > 0 or pq1 > 0)
    val p7 = pOp == 7 and pc0 == 1
    val p8 = pOp == 8 and pc1 == 1
    val p9 = pOp == 9 and pClosed == 0
    val p10 = pOp == 10 and pClosed == 1 and ((pc0 == 1 and pq0 == 0) or (pc1 == 1 and pq1 == 0))
    val p10_0 = p10 and pc0 == 1 and pq0 == 0
    val p11 = pOp == 11 and pClosed == 0
    all {
      mp0' = if (m0) (if (mergeGateOpen) 1 else 3)
             else if (m2 and mp0 == 1) 2
             else if (m5 and mp0 == 2) 4
             else if (m8) cancelIfLive(mp0)
             else mp0,
      mp1' = if (m1) (if (mergeGateOpen) 1 else 3)
             else if (m2 and mp0 != 1) 2
             else if (m5 and mp0 != 2) 4
             else if (m8) cancelIfLive(mp1)
             else mp1,
      mBuf' = if (m3) mBuf + 1 else if (m4) mBuf - 1 else if (m8) 0 else mBuf,
      mDelivered' = if (m4) mDelivered + 1 else mDelivered,
      mDraining' = (mDraining or m6),
      mStopped' = (mStopped or m7 or m8),
      mCompleted' = (mCompleted or m7),
      mAtDrain0' = if (m6) mergeLiveProducer(mp0) else mAtDrain0,
      mAtDrain1' = if (m6) mergeLiveProducer(mp1) else mAtDrain1,
      bc0' = if (b0) (if (bClosed == 0) 1 else 3)
             else if (b3 and bc0 == 1) 2
             else if (b8) 4
             else if (b11_0) 3
             else if (bClose) completeIfLive(bc0)
             else bc0,
      bc1' = if (b1) (if (bClosed == 0) 1 else 3)
             else if (b3 and bc0 != 1) 2
             else if (b9) 4
             else if (b11 and not(b11_0)) 3
             else if (bClose) completeIfLive(bc1)
             else bc1,
      bo0' = if (b3 and bc0 == 1) bHead else if (b6) bo0 + 1 else bo0,
      bo1' = if (b3 and bc0 != 1) bHead else if (b7) bo1 + 1 else bo1,
      bHead' = if (b6) minActive(2, bo0 + 1, bc1, bo1, bHead)
               else if (b7) minActive(bc0, bo0, 2, bo1 + 1, bHead)
               else if (b8) minActive(4, bo0, bc1, bo1, bo0)
               else if (b9) minActive(bc0, bo0, 4, bo1, bo1)
               else bHead,
      bTail' = if (b5) bTail + 1 else bTail,
      bUpstreamDone' = (bUpstreamDone or b10),
      bClosed' = if (b12) 2 else if (b13) 1 else bClosed,
      bLockHeld' = if (b2 or bClose) false else if (b0 or b1) (bClosed == 0) else bLockHeld,
      bInCallback' = if (b4) false else if (b3) true else bInCallback,
      pc0' = if (p0) (if (pClosed == 0) 1 else 3)
             else if (p7) 2
             else if (p10_0) 3
             else if (p11) partitionCompleteIfLive(pc0)
             else pc0,
      pc1' = if (p1) (if (pClosed == 0) 1 else 3)
             else if (p8) 2
             else if (p10 and not(p10_0)) 3
             else if (p11) partitionCompleteIfLive(pc1)
             else pc1,
      pq0' = if (p0 and pClosed == 0) pq0 + pPend
             else if (p3) pq0 + 1
             else if (p6 and pq0 > 0) pq0 - 1
             else if (p7 or p11) 0
             else pq0,
      pq1' = if (p1 and pClosed == 0) pq1 + pPend
             else if (p4) pq1 + 1
             else if (p6 and pq0 == 0) pq1 - 1
             else if (p8 or p11) 0
             else pq1,
      pPend' = if ((p0 or p1) and pClosed == 0) 0
               else if (p2) pPend + 1
               else if ((p9 and pc0 != 1 and pc1 != 1) or p11) 0
               else pPend,
      pDropped' = if (p5) pDropped + 1 else pDropped,
      pClosed' = if (p7 and pClosed == 1 and pc1 != 1) 3
                 else if (p8 and pClosed == 1 and pc0 != 1) 3
                 else if (p9) (if (pc0 != 1 and pc1 != 1) 3 else 1)
                 else if (p10_0 and pc1 != 1) 3
                 else if (p10 and not(p10_0) and pc0 != 1) 3
                 else if (p11) 2
                 else pClosed,
      pOutstanding' = if (p2 or p3 or p4) pOutstanding + 1
                      else if (p6) pOutstanding - 1
                      else if (p7) pOutstanding - pq0
                      else if (p8) pOutstanding - pq1
                      else if (p9 and pc0 != 1 and pc1 != 1) pOutstanding - pPend
                      else if (p11) 0
                      else pOutstanding,
    }
  }

  // --- Invariants ---
  val mergeNoAdmissionWhileDraining = mDraining implies and {
    mergeLiveProducer(mp0) implies mAtDrain0,
    mergeLiveProducer(mp1) implies mAtDrain1,
  }
  val mergeStopCancelsProducers =
    mStopped implies (mp0 != 1 and mp0 != 2 and mp1 != 1 and mp1 != 2)
  val mergeDrainCompletesWhenEmpty = mCompleted implies (mDraining and mBuf == 0)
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
    mp0 == 0, mDraining, not(mStopped),
    mp0' = 1, mp1' = mp1, mBuf' = mBuf, mDelivered' = mDelivered,
    mDraining' = mDraining, mStopped' = mStopped, mCompleted' = mCompleted,
    mAtDrain0' = mAtDrain0, mAtDrain1' = mAtDrain1,
    keepBroadcast, keepPartition,
  }

  // postStop closes active producers but leaves a queued Register waiting.
  action bugStopLeavesQueuedRegister: bool = all {
    not(mStopped), mp0 == 1,
    mp0' = mp0, mp1' = cancelIfLive(mp1), mBuf' = 0, mDelivered' = mDelivered,
    mDraining' = mDraining, mStopped' = true, mCompleted' = mCompleted,
    mAtDrain0' = mAtDrain0, mAtDrain1' = mAtDrain1,
    keepBroadcast, keepPartition,
  }

  // Draining completes while elements are still buffered.
  action bugDrainCompletesWithBuffered: bool = all {
    mDraining, not(mStopped), mBuf > 0,
    mp0' = cancelIfLive(mp0), mp1' = cancelIfLive(mp1), mBuf' = mBuf, mDelivered' = mDelivered,
    mDraining' = mDraining, mStopped' = true, mCompleted' = true,
    mAtDrain0' = mAtDrain0, mAtDrain1' = mAtDrain1,
    keepBroadcast, keepPartition,
  }

  // Publishes although the slowest consumer has not freed a slot.
  action bugPublishBeyondBuffer: bool = all {
    bClosed == 0, bTail - bHead >= BROADCAST_BUF,
    bc0' = bc0, bc1' = bc1, bo0' = bo0, bo1' = bo1,
    bHead' = bHead, bTail' = bTail + 1, bUpstreamDone' = bUpstreamDone, bClosed' = bClosed,
    bLockHeld' = bLockHeld, bInCallback' = bInCallback,
    keepMerge, keepPartition,
  }

  // Head jumps to the fastest consumer and skips elements of the slower one.
  action bugHeadPassesSlowConsumer: bool = all {
    bc0 == 2, bc1 == 2, bo0 < bTail,
    bc0' = bc0, bc1' = bc1, bo0' = bo0 + 1, bo1' = bo1,
    bHead' = bo0 + 1, bTail' = bTail, bUpstreamDone' = bUpstreamDone, bClosed' = bClosed,
    bLockHeld' = bLockHeld, bInCallback' = bInCallback,
    keepMerge, keepPartition,
  }

  // Closing the hub forgets a pending registration.
  action bugCloseSkipsPendingRegistration: bool = all {
    bClosed == 0, bc0 == 1,
    bc0' = bc0, bc1' = completeIfLive(bc1), bo0' = bo0, bo1' = bo1,
    bHead' = bHead, bTail' = bTail, bUpstreamDone' = bUpstreamDone, bClosed' = 1,
    bLockHeld' = false, bInCallback' = bInCallback,
    keepMerge, keepPartition,
  }

  // Initialize is invoked while the registration lock is held.
  action bugInitializeUnderLock: bool = all {
    bClosed == 0, bLockHeld, bc0 == 1,
    bc0' = 2, bc1' = bc1, bo0' = bHead, bo1' = bo1,
    bHead' = bHead, bTail' = bTail, bUpstreamDone' = bUpstreamDone, bClosed' = bClosed,
    bLockHeld' = bLockHeld, bInCallback' = true,
    keepMerge, keepPartition,
  }

  // Publishes although the partition buffer is full.
  action bugPartitionIgnoresBackpressure: bool = all {
    partitionTotal >= PARTITION_BUF, pc0 == 1,
    pc0' = pc0, pc1' = pc1, pq0' = pq0 + 1, pq1' = pq1,
    pPend' = pPend, pDropped' = pDropped, pClosed' = pClosed, pOutstanding' = pOutstanding,
    keepMerge, keepBroadcast,
  }

  // Routes an element to a consumer that has unregistered.
  action bugRouteToUnregistered: bool = all {
    pc0 == 2,
    pc0' = pc0, pc1' = pc1, pq0' = pq0 + 1, pq1' = pq1,
    pPend' = pPend, pDropped' = pDropped, pClosed' = pClosed, pOutstanding' = pOutstanding,
    keepMerge, keepBroadcast,
  }

  // Closing the PartitionHub forgets a registered consumer.
  action bugPartitionCloseSkipsConsumer: bool = all {
    pClosed == 0, pc0 == 1,
    pc0' = pc0, pc1' = partitionCompleteIfLive(pc1), pq0' = 0, pq1' = 0,
    pPend' = 0, pDropped' = pDropped, pClosed' = 2, pOutstanding' = 0,
    keepMerge, keepBroadcast,
  }

  // Normal upstream finish throws away elements the consumers have not read.
  action bugPartitionFinishDropsBuffered: bool = all {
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
      .then(mergeProducerPush)
      .then(mergeConsumerPull)
      .then(mergeProducerFinish)
      .expect(and { invariant, mp0 == 4, mp1 == 2, mDelivered == 1 })

  run mergeAdmissionAndDrainingTest =
    init
      .then(mergeProducerStart0)
      .then(mergeProcessRegister)
      .then(mergeProducerPush)
      .then(mergeProducerPush)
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
      .then(mergeProducerPush)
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

  run bugStopLeavesQueuedRegisterTest =
    init
      .then(mergeProducerStart0)
      .then(bugStopLeavesQueuedRegister)
      .expect(not(mergeStopCancelsProducers) and not(invariant))

  run bugDrainCompletesWithBufferedTest =
    init
      .then(mergeProducerStart0)
      .then(mergeProcessRegister)
      .then(mergeProducerPush)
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
