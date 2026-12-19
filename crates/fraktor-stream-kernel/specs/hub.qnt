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
  type State = {
    mp0: int, mp1: int,
    mBuf: int, mDelivered: int,
    mDraining: bool, mStopped: bool, mCompleted: bool,
    mAtDrain0: bool, mAtDrain1: bool,
    bc0: int, bc1: int, bo0: int, bo1: int,
    bHead: int, bTail: int,
    bUpstreamDone: bool, bClosed: int,
    bLockHeld: bool, bInCallback: bool,
    pc0: int, pc1: int, pq0: int, pq1: int, pPend: int, pDropped: int, pClosed: int,
    pOutstanding: int,
  }

  var st: State

  pure val initial: State = {
    mp0: 0, mp1: 0, mBuf: 0, mDelivered: 0,
    mDraining: false, mStopped: false, mCompleted: false, mAtDrain0: false, mAtDrain1: false,
    bc0: 0, bc1: 0, bo0: 0, bo1: 0, bHead: 0, bTail: 0,
    bUpstreamDone: false, bClosed: 0, bLockHeld: false, bInCallback: false,
    pc0: 0, pc1: 0, pq0: 0, pq1: 0, pPend: 0, pDropped: 0, pClosed: 0,
    pOutstanding: 0,
  }

  // Hub.scala:303 — MergeHub total buffer check (0 disables the limit).
  pure def mergeBufferFull(maxTotalBufferSize: int, buffered: int): bool =
    maxTotalBufferSize > 0 and buffered >= maxTotalBufferSize

  // Hub.scala:1296 — PartitionHub demand threshold.
  pure def partitionDemandThreshold(bufferSize: int): int = (bufferSize / 2) + (bufferSize % 2)

  // Hub.scala:1354 — a negative partition index drops the element.
  pure def partitionDrops(index: int): bool = index < 0

  action init: bool = st' = initial

  // ===== MergeHub =====
  def mergeGateOpen(s: State): bool =
    not(s.mDraining) and not(s.mStopped) and not(mergeBufferFull(MERGE_MAX_TOTAL, s.mBuf))

  // Hub.scala:384-398 — preStart enqueues Register only when not draining, not
  // shutting down and the total buffer is not full; otherwise completeStage.
  action mergeProducerStart0: bool = all {
    st.mp0 == 0,
    st' = { ...st, mp0: if (mergeGateOpen(st)) 1 else 3 },
  }

  action mergeProducerStart1: bool = all {
    st.mp1 == 0,
    st' = { ...st, mp1: if (mergeGateOpen(st)) 1 else 3 },
  }

  // Hub.scala:282-284 — the consumer processes a queued Register.
  action mergeProcessRegister: bool = all {
    not(st.mStopped),
    st.mp0 == 1 or st.mp1 == 1,
    st' = if (st.mp0 == 1) { ...st, mp0: 2 } else { ...st, mp1: 2 },
  }

  // Hub.scala:406-408, :306-310 — an admitted producer keeps enqueueing even
  // when the total buffer is full (its per-producer demand bounds it).
  action mergeProducerPush: bool = all {
    not(st.mStopped),
    st.mp0 == 2 or st.mp1 == 2,
    st.mBuf < BOUND,
    st' = { ...st, mBuf: st.mBuf + 1 },
  }

  // Hub.scala:263, :277-280 — onPull polls one element.
  action mergeConsumerPull: bool = all {
    not(st.mStopped), st.mBuf > 0, st.mDelivered < BOUND,
    st' = { ...st, mBuf: st.mBuf - 1, mDelivered: st.mDelivered + 1 },
  }

  // Hub.scala:401-404 — producer postStop enqueues Deregister.
  action mergeProducerFinish: bool = all {
    not(st.mStopped),
    st.mp0 == 2 or st.mp1 == 2,
    st' = if (st.mp0 == 2) { ...st, mp0: 4 } else { ...st, mp1: 4 },
  }

  pure def mergeLiveProducer(p: int): bool = p == 1 or p == 2

  // Hub.scala:184-190, :244-251 — drainAndComplete; the producers live at this
  // point are the only ones that may still finish.
  action mergeStartDraining: bool = all {
    not(st.mStopped), not(st.mDraining),
    st' = { ...st, mDraining: true,
            mAtDrain0: mergeLiveProducer(st.mp0), mAtDrain1: mergeLiveProducer(st.mp1) },
  }

  // Hub.scala:257-261 — complete once no producer is registered and the queue is empty.
  action mergeDrainComplete: bool = all {
    st.mDraining, not(st.mStopped), st.mBuf == 0,
    st.mp0 != 1, st.mp0 != 2, st.mp1 != 1, st.mp1 != 2,
    st' = { ...st, mCompleted: true, mStopped: true },
  }

  pure def cancelIfLive(p: int): int = if (p == 1 or p == 2) 3 else p

  // Hub.scala:346-362 — postStop sends Cancel to queued Register events and
  // closes every registered producer; buffered elements are discarded.
  action mergeConsumerCancel: bool = all {
    not(st.mStopped),
    st' = { ...st, mStopped: true, mBuf: 0,
            mp0: cancelIfLive(st.mp0), mp1: cancelIfLive(st.mp1) },
  }

  // ===== BroadcastHub =====
  pure def minActive(c0: int, o0: int, c1: int, o1: int, dflt: int): int =
    if (c0 == 2 and c1 == 2) (if (o0 <= o1) o0 else o1)
    else if (c0 == 2) o0
    else if (c1 == 2) o1
    else dflt

  // Hub.scala:917-927 — register CASes the consumer into Open.registrations
  // (under the lock); a closed hub completes or fails the consumer at once.
  action broadcastRegister0: bool = all {
    st.bc0 == 0, not(st.bLockHeld), not(st.bInCallback),
    st' = if (st.bClosed == 0) { ...st, bc0: 1, bLockHeld: true } else { ...st, bc0: 3 },
  }

  action broadcastRegister1: bool = all {
    st.bc1 == 0, not(st.bLockHeld), not(st.bInCallback),
    st' = if (st.bClosed == 0) { ...st, bc1: 1, bLockHeld: true } else { ...st, bc1: 3 },
  }

  action broadcastReleaseLock: bool = all {
    st.bLockHeld,
    st' = { ...st, bLockHeld: false },
  }

  // Hub.scala:655-674, :980-984 — RegistrationPending starts the consumer at head
  // and invokes its Initialize callback outside the lock.
  action broadcastInitialize: bool = all {
    st.bClosed == 0, not(st.bLockHeld), not(st.bInCallback),
    st.bc0 == 1 or st.bc1 == 1,
    st' = if (st.bc0 == 1) { ...st, bc0: 2, bo0: st.bHead, bInCallback: true }
          else { ...st, bc1: 2, bo1: st.bHead, bInCallback: true },
  }

  action broadcastExitCallback: bool = all {
    st.bInCallback,
    st' = { ...st, bInCallback: false },
  }

  // Hub.scala:623-626, :710, :854-861 — publish while the buffer is not full.
  action broadcastPublish: bool = all {
    st.bClosed == 0, not(st.bUpstreamDone),
    st.bTail - st.bHead < BROADCAST_BUF, st.bTail < BOUND,
    st' = { ...st, bTail: st.bTail + 1 },
  }

  // Hub.scala:940-961, :636-643, :756-768 — a consumer reads its offset; head
  // advances to the slowest active consumer.
  action broadcastConsume0: bool = all {
    st.bc0 == 2, st.bo0 < st.bTail,
    st' = { ...st, bo0: st.bo0 + 1,
            bHead: minActive(2, st.bo0 + 1, st.bc1, st.bo1, st.bHead) },
  }

  action broadcastConsume1: bool = all {
    st.bc1 == 2, st.bo1 < st.bTail,
    st' = { ...st, bo1: st.bo1 + 1,
            bHead: minActive(st.bc0, st.bo0, 2, st.bo1 + 1, st.bHead) },
  }

  // Hub.scala:965-973, :676-688 — a cancelled consumer unregisters; with no
  // active consumer left the head moves to the leaving consumer's offset.
  action broadcastConsumerCancel0: bool = all {
    st.bc0 == 2,
    st' = { ...st, bc0: 4, bHead: minActive(4, st.bo0, st.bc1, st.bo1, st.bo0) },
  }

  action broadcastConsumerCancel1: bool = all {
    st.bc1 == 2,
    st' = { ...st, bc1: 4, bHead: minActive(st.bc0, st.bo0, 4, st.bo1, st.bo1) },
  }

  // Hub.scala:621, :801-811, :949-950 — upstream finish appends Completed; a
  // consumer completes when it reaches it.
  action broadcastUpstreamFinish: bool = all {
    st.bClosed == 0, not(st.bUpstreamDone),
    st' = { ...st, bUpstreamDone: true },
  }

  action broadcastConsumerReachesEnd: bool = all {
    st.bUpstreamDone,
    (st.bc0 == 2 and st.bo0 == st.bTail) or (st.bc1 == 2 and st.bo1 == st.bTail),
    st' = if (st.bc0 == 2 and st.bo0 == st.bTail) { ...st, bc0: 3 } else { ...st, bc1: 3 },
  }

  pure def completeIfLive(c: int): int = if (c == 1 or c == 2) 3 else c

  // Hub.scala:712-723, :813-852 — failure or stop closes the state and sends
  // HubCompleted to pending registrations and registered consumers.
  action broadcastClose(kind: int): bool =
    st' = { ...st, bClosed: kind, bLockHeld: false,
            bc0: completeIfLive(st.bc0), bc1: completeIfLive(st.bc1) }

  action broadcastUpstreamFail: bool = all {
    st.bClosed == 0, not(st.bLockHeld), not(st.bInCallback),
    broadcastClose(2),
  }

  action broadcastHubStop: bool = all {
    st.bClosed == 0, not(st.bLockHeld), not(st.bInCallback),
    broadcastClose(1),
  }

  // ===== PartitionHub =====
  def partitionTotal(s: State): int = s.pq0 + s.pq1 + s.pPend

  // Hub.scala:1403-1418 — a registered consumer receives the pending elements;
  // a hub that has stopped completes or fails it at once (closed state).
  action partitionRegister0: bool = all {
    st.pc0 == 0, st.pClosed != 1,
    st' = if (st.pClosed == 0) { ...st, pc0: 1, pq0: st.pq0 + st.pPend, pPend: 0 } else { ...st, pc0: 3 },
  }

  action partitionRegister1: bool = all {
    st.pc1 == 0, st.pClosed != 1,
    st' = if (st.pClosed == 0) { ...st, pc1: 1, pq1: st.pq1 + st.pPend, pPend: 0 } else { ...st, pc1: 3 },
  }

  def partitionCanPublish(s: State): bool =
    s.pClosed == 0 and partitionTotal(s) < PARTITION_BUF

  // Hub.scala:1339-1359, :1344-1346 — publish while not full; with no consumer
  // the element waits in pending.
  action partitionPublishPending: bool = all {
    partitionCanPublish(st), st.pc0 != 1, st.pc1 != 1,
    st' = { ...st, pPend: st.pPend + 1, pOutstanding: st.pOutstanding + 1 },
  }

  action partitionPublishTo0: bool = all {
    partitionCanPublish(st), st.pc0 == 1,
    st' = { ...st, pq0: st.pq0 + 1, pOutstanding: st.pOutstanding + 1 },
  }

  action partitionPublishTo1: bool = all {
    partitionCanPublish(st), st.pc1 == 1,
    st' = { ...st, pq1: st.pq1 + 1, pOutstanding: st.pOutstanding + 1 },
  }

  // Hub.scala:1353-1357 — a negative partition index drops the element.
  action partitionPublishDrop: bool = all {
    partitionCanPublish(st), st.pc0 == 1 or st.pc1 == 1, st.pDropped < BOUND,
    st' = { ...st, pDropped: st.pDropped + 1 },
  }

  action partitionConsume: bool = all {
    st.pq0 > 0 or st.pq1 > 0,
    st' = if (st.pq0 > 0) { ...st, pq0: st.pq0 - 1, pOutstanding: st.pOutstanding - 1 }
          else { ...st, pq1: st.pq1 - 1, pOutstanding: st.pOutstanding - 1 },
  }

  pure def partitionStopIfDrained(s: State): State =
    if (s.pClosed == 1 and s.pc0 != 1 and s.pc1 != 1) { ...s, pClosed: 3 } else s

  // Hub.scala:1422-1429 — unregister removes the consumer's queue; with upstream
  // closed and no consumer left the hub completes.
  action partitionUnregister0: bool = all {
    st.pc0 == 1,
    st' = partitionStopIfDrained({ ...st, pc0: 2, pq0: 0, pOutstanding: st.pOutstanding - st.pq0 }),
  }

  action partitionUnregister1: bool = all {
    st.pc1 == 1,
    st' = partitionStopIfDrained({ ...st, pc1: 2, pq1: 0, pOutstanding: st.pOutstanding - st.pq1 }),
  }

  pure def partitionCompleteIfLive(c: int): int = if (c == 1) 3 else c

  // Hub.scala:1370-1381 — upstream finish completes at once without consumers;
  // otherwise it queues Completed behind each consumer's elements.
  action partitionUpstreamFinish: bool = all {
    st.pClosed == 0,
    st' = if (st.pc0 != 1 and st.pc1 != 1)
            { ...st, pClosed: 3, pPend: 0, pOutstanding: st.pOutstanding - st.pPend }
          else { ...st, pClosed: 1 },
  }

  // Hub.scala:1378-1381, :1537-1550 — a consumer that has read its queue reaches
  // Completed and completes.
  action partitionConsumerCompletes: bool = all {
    st.pClosed == 1,
    (st.pc0 == 1 and st.pq0 == 0) or (st.pc1 == 1 and st.pq1 == 0),
    st' = partitionStopIfDrained(
            if (st.pc0 == 1 and st.pq0 == 0) { ...st, pc0: 3 } else { ...st, pc1: 3 }),
  }

  // Hub.scala:1433-1475 — failure sends HubCompleted(Some(ex)) to every consumer,
  // which fails at once and skips its buffered elements.
  action partitionUpstreamFail: bool = all {
    st.pClosed == 0,
    st' = { ...st, pClosed: 2, pPend: 0, pq0: 0, pq1: 0,
            pOutstanding: 0,
            pc0: partitionCompleteIfLive(st.pc0), pc1: partitionCompleteIfLive(st.pc1) },
  }

  action idle: bool = st' = st

  action step: bool = any {
    mergeProducerStart0,
    mergeProducerStart1,
    mergeProcessRegister,
    mergeProducerPush,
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
  val mergeNoAdmissionWhileDraining = st.mDraining implies and {
    mergeLiveProducer(st.mp0) implies st.mAtDrain0,
    mergeLiveProducer(st.mp1) implies st.mAtDrain1,
  }
  val mergeStopCancelsProducers =
    st.mStopped implies (st.mp0 != 1 and st.mp0 != 2 and st.mp1 != 1 and st.mp1 != 2)
  val mergeDrainCompletesWhenEmpty = st.mCompleted implies (st.mDraining and st.mBuf == 0)
  val broadcastBufferBounded = st.bHead <= st.bTail and st.bTail - st.bHead <= BROADCAST_BUF
  val broadcastNoGap = and {
    st.bc0 == 2 implies (st.bHead <= st.bo0 and st.bo0 <= st.bTail),
    st.bc1 == 2 implies (st.bHead <= st.bo1 and st.bo1 <= st.bTail),
  }
  val broadcastClosedNotifiesConsumers =
    st.bClosed != 0 implies (st.bc0 != 1 and st.bc0 != 2 and st.bc1 != 1 and st.bc1 != 2)
  val broadcastNoCallbackUnderLock = not(st.bLockHeld and st.bInCallback)
  val partitionBufferBounded = st.pq0 + st.pq1 + st.pPend <= PARTITION_BUF
  val partitionRoutesOnlyToActive = (st.pq0 > 0 implies st.pc0 == 1) and (st.pq1 > 0 implies st.pc1 == 1)
  val partitionClosedNotifiesConsumers = (st.pClosed == 2 or st.pClosed == 3) implies (st.pc0 != 1 and st.pc1 != 1)
  // Elements published and not yet consumed, dropped by index or discarded
  // (unregister, failure) are exactly the ones still queued or pending.
  val partitionElementsAccounted = st.pOutstanding == st.pq0 + st.pq1 + st.pPend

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
    st.mp0 == 0, st.mDraining, not(st.mStopped),
    st' = { ...st, mp0: 1 },
  }

  // postStop closes active producers but leaves a queued Register waiting.
  action bugStopLeavesQueuedRegister: bool = all {
    not(st.mStopped), st.mp0 == 1,
    st' = { ...st, mStopped: true, mBuf: 0, mp1: cancelIfLive(st.mp1) },
  }

  // Draining completes while elements are still buffered.
  action bugDrainCompletesWithBuffered: bool = all {
    st.mDraining, not(st.mStopped), st.mBuf > 0,
    st' = { ...st, mCompleted: true, mStopped: true,
            mp0: cancelIfLive(st.mp0), mp1: cancelIfLive(st.mp1) },
  }

  // Publishes although the slowest consumer has not freed a slot.
  action bugPublishBeyondBuffer: bool = all {
    st.bClosed == 0, st.bTail - st.bHead >= BROADCAST_BUF,
    st' = { ...st, bTail: st.bTail + 1 },
  }

  // Head jumps to the fastest consumer and skips elements of the slower one.
  action bugHeadPassesSlowConsumer: bool = all {
    st.bc0 == 2, st.bc1 == 2, st.bo0 < st.bTail,
    st' = { ...st, bo0: st.bo0 + 1, bHead: st.bo0 + 1 },
  }

  // Closing the hub forgets a pending registration.
  action bugCloseSkipsPendingRegistration: bool = all {
    st.bClosed == 0, st.bc0 == 1,
    st' = { ...st, bClosed: 1, bLockHeld: false, bc1: completeIfLive(st.bc1) },
  }

  // Initialize is invoked while the registration lock is held.
  action bugInitializeUnderLock: bool = all {
    st.bClosed == 0, st.bLockHeld, st.bc0 == 1,
    st' = { ...st, bc0: 2, bo0: st.bHead, bInCallback: true },
  }

  // Publishes although the partition buffer is full.
  action bugPartitionIgnoresBackpressure: bool = all {
    partitionTotal(st) >= PARTITION_BUF, st.pc0 == 1,
    st' = { ...st, pq0: st.pq0 + 1 },
  }

  // Routes an element to a consumer that has unregistered.
  action bugRouteToUnregistered: bool = all {
    st.pc0 == 2,
    st' = { ...st, pq0: st.pq0 + 1 },
  }

  // Closing the PartitionHub forgets a registered consumer.
  action bugPartitionCloseSkipsConsumer: bool = all {
    st.pClosed == 0, st.pc0 == 1,
    st' = { ...st, pClosed: 2, pc1: partitionCompleteIfLive(st.pc1),
            pq0: 0, pq1: 0, pPend: 0, pOutstanding: 0 },
  }

  // Normal upstream finish throws away elements the consumers have not read.
  action bugPartitionFinishDropsBuffered: bool = all {
    st.pClosed == 0, st.pc0 == 1, st.pq0 > 0,
    st' = { ...st, pClosed: 1, pq0: 0 },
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
      .expect(and { invariant, st.mp0 == 4, st.mp1 == 2, st.mDelivered == 1 })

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
      .expect(and { invariant, st.mp1 == 3, st.mp0 == 4, st.mCompleted, st.mDelivered == 2,
                    mergeBufferFull(2, 2), not(mergeBufferFull(0, 5)), not(mergeBufferFull(2, 1)) })

  run mergeConsumerCancelTest =
    init
      .then(mergeProducerStart0)
      .then(mergeProcessRegister)
      .then(mergeProducerStart1)
      .then(mergeProducerPush)
      .then(mergeConsumerCancel)
      .expect(and { invariant, st.mp0 == 3, st.mp1 == 3, st.mBuf == 0 })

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
      .expect(and { invariant, st.bHead == 1, st.bTail == 3, st.bo0 == 2, st.bo1 == 1 })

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
      .expect(and { invariant, st.bc0 == 3, st.bc1 == 3, st.bClosed == 1 })

  run broadcastFailureNotifiesPendingTest =
    init
      .then(broadcastRegister0)
      .then(broadcastReleaseLock)
      .then(broadcastInitialize)
      .then(broadcastExitCallback)
      .then(broadcastRegister1)
      .then(broadcastReleaseLock)
      .then(broadcastUpstreamFail)
      .expect(and { invariant, st.bc0 == 3, st.bc1 == 3, st.bClosed == 2 })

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
      .expect(and { invariant, st.bc0 == 4, st.bc1 == 2, st.bo1 == st.bHead })

  run partitionRoutingTest =
    init
      .then(partitionPublishPending)
      .then(partitionRegister0)
      .then(partitionRegister1)
      .then(partitionPublishTo1)
      .then(partitionConsume)
      .then(partitionPublishDrop)
      .expect(and { invariant, st.pq0 == 0, st.pq1 == 1, st.pDropped == 1,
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
      .expect(and { invariant, st.pc0 == 2, st.pc1 == 2, st.pq0 == 0, st.pq1 == 0 })

  run partitionCloseNotifiesConsumersTest =
    init
      .then(partitionRegister0)
      .then(partitionPublishTo0)
      .then(partitionUpstreamFail)
      .then(partitionRegister1)
      .expect(and { invariant, st.pc0 == 3, st.pc1 == 3, st.pq0 == 0, st.pClosed == 2, st.pOutstanding == 0 })

  run partitionUpstreamFinishTest =
    init
      .then(partitionRegister0)
      .then(partitionPublishTo0)
      .then(partitionUpstreamFinish)
      .then(partitionConsume)
      .then(partitionConsumerCompletes)
      .then(partitionRegister1)
      .expect(and { invariant, st.pc0 == 3, st.pc1 == 3, st.pClosed == 3,
                    st.pOutstanding == 0 })

  run partitionUpstreamFinishWithoutConsumersTest =
    init
      .then(partitionUpstreamFinish)
      .expect(and { invariant, st.pClosed == 3 })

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
