// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// Clean-room Quint specification of FixedSizeBuffer selection & modulo rebase,
// ResizableMultiReaderRingBuffer multi-cursor tracking & doubling, and
// FanoutPublisherBridgeStage subscriber lifecycle & subscription timeout
// (Pekko v2.0.0, commit 9fbd2283b1cf701c90a1223bf621942c191db61f).
//
// Sources:
//   - stream/src/main/scala/org/apache/pekko/stream/impl/Buffers.scala:41-150
//   - stream/src/main/scala/org/apache/pekko/stream/impl/ResizableMultiReaderRingBuffer.scala:30-185
//   - stream/src/main/scala/org/apache/pekko/stream/impl/FanoutPublisherBridgeStage.scala:45-246
//   - stream/src/main/scala/org/apache/pekko/stream/impl/SubscriberManagement.scala:114-155,205-279
//
// Model bounds:
//   - Buffer selection inputs: selSize in {0, 16, 256}, selMaxFixed = 128, selKind in {-1=Rejected, 0=FixedSize, 1=Bounded}
//   - Ring buffer: initial cap = 2, maxCap = 4, writeIx/readIx in 0..8, 2 cursors (c1, c2)
//   - Fanout subscribers: 0..2, timeoutEvent: 0 = None, 1 = CancelFired, 2 = WarnFired
//   - Out of scope: arbitrary large buffer sizes (power-of-two arithmetic proved in Lean 4).
module fanout_ring_buffer {
  // Actions consumed by the subscriber failure replay. Other operations keep their own projections.
  type Signal = Init | Subscribe | Push | RejectNext | Receive | Other
  var lastAction: Signal

  // Buffer selection inputs and chosen kind (0 = FixedSizeBuffer, 1 = BoundedBuffer, -1 = Rejected)
  var selSize: int
  var selMaxFixed: int
  var selKind: int
  var selRejected: bool

  // Ring buffer state + ghost counters for exact count/offset preservation across growth & rebase
  var cap: int
  var maxCap: int
  var writeIx: int
  var readIx: int
  var c1Active: bool
  var c1Pos: int
  var c2Active: bool
  var c2Pos: int
  var expectedUsed: int
  var expectedC1Rem: int
  var expectedC2Rem: int
  var fullWriteChecked: bool
  var fullWriteAccepted: bool

  // FanoutPublisherBridgeStage state
  // upstreamState:  0 = Active, 1 = Completed, 2 = Failed
  // stageState:     0 = Running, 1 = Completed, 2 = Failed
  // lateSubOutcome: 0 = None, 1 = Completed, 2 = Failed
  // timeoutEvent:   0 = None, 1 = CancelFired, 2 = WarnFired
  var upstreamState: int
  var subCount: int
  var everSubscribed: bool
  var stageState: int
  var lateSubOutcome: int
  var timeoutEvent: int
  var duringSubscribeDeliveries: int

  pure def minActiveCursor(a1: bool, p1: int, a2: bool, p2: int, w: int): int =
    if (a1 and a2) (if (p1 <= p2) p1 else p2)
    else if (a1) p1
    else if (a2) p2
    else w

  action init: bool = all {
    selSize' = 16,
    selMaxFixed' = 128,
    selKind' = 0,
    selRejected' = false,
    cap' = 2,
    maxCap' = 4,
    writeIx' = 0,
    readIx' = 0,
    c1Active' = true,
    c1Pos' = 0,
    c2Active' = false,
    c2Pos' = 0,
    expectedUsed' = 0,
    expectedC1Rem' = 0,
    expectedC2Rem' = 0,
    fullWriteChecked' = false,
    fullWriteAccepted' = false,
    upstreamState' = 0,
    subCount' = 0,
    everSubscribed' = false,
    stageState' = 0,
    lateSubOutcome' = 0,
    timeoutEvent' = 0,
    lastAction' = Init,
    duringSubscribeDeliveries' = 0,
  }

  // Buffers.scala:42-51,67-70 — select BoundedBuffer (1) when size >= 128 and size >= maxFixed.
  action selectBufferKind: bool = all {
    selSize' = 256,
    selMaxFixed' = 128,
    selKind' = 1,
    selRejected' = false,
    cap' = cap,
    maxCap' = maxCap,
    writeIx' = writeIx,
    readIx' = readIx,
    c1Active' = c1Active,
    c1Pos' = c1Pos,
    c2Active' = c2Active,
    c2Pos' = c2Pos,
    expectedUsed' = expectedUsed,
    expectedC1Rem' = expectedC1Rem,
    expectedC2Rem' = expectedC2Rem,
    fullWriteChecked' = fullWriteChecked,
    fullWriteAccepted' = fullWriteAccepted,
    upstreamState' = upstreamState,
    subCount' = subCount,
    everSubscribed' = everSubscribed,
    stageState' = stageState,
    lateSubOutcome' = lateSubOutcome,
    timeoutEvent' = timeoutEvent,
    lastAction' = Other,
    duringSubscribeDeliveries' = duringSubscribeDeliveries,
  }

  // Buffers.scala:67-70 — Buffer(0, maxFixed) rejects size < 1.
  action selectZeroSizeBuffer: bool = all {
    selSize' = 0,
    selMaxFixed' = 128,
    selKind' = -1,
    selRejected' = true,
    cap' = cap,
    maxCap' = maxCap,
    writeIx' = writeIx,
    readIx' = readIx,
    c1Active' = c1Active,
    c1Pos' = c1Pos,
    c2Active' = c2Active,
    c2Pos' = c2Pos,
    expectedUsed' = expectedUsed,
    expectedC1Rem' = expectedC1Rem,
    expectedC2Rem' = expectedC2Rem,
    fullWriteChecked' = fullWriteChecked,
    fullWriteAccepted' = fullWriteAccepted,
    upstreamState' = upstreamState,
    subCount' = subCount,
    everSubscribed' = everSubscribed,
    stageState' = stageState,
    lateSubOutcome' = lateSubOutcome,
    timeoutEvent' = timeoutEvent,
    lastAction' = Other,
    duringSubscribeDeliveries' = duringSubscribeDeliveries,
  }

  // ResizableMultiReaderRingBuffer.scala:98-125 — write element; double & rebase when full and cap < maxCap.
  action bufWrite: bool = all {
    upstreamState == 0,
    stageState == 0,
    writeIx < 8,
    writeIx - readIx < maxCap,
    val isFull = (writeIx - readIx) == cap
    val nextCap = if (isFull and cap < maxCap) cap * 2 else cap
    val shift = if (isFull and cap < maxCap) readIx else 0
    val nextRead = readIx - shift
    val nextWrite = (writeIx - shift) + 1
    val nextC1 = if (c1Active) c1Pos - shift else 0
    val nextC2 = if (c2Active) c2Pos - shift else 0
    all {
      selSize' = selSize,
      selMaxFixed' = selMaxFixed,
      selKind' = selKind,
      selRejected' = selRejected,
      cap' = nextCap,
      maxCap' = maxCap,
      writeIx' = nextWrite,
      readIx' = nextRead,
      c1Active' = c1Active,
      c1Pos' = nextC1,
      c2Active' = c2Active,
      c2Pos' = nextC2,
      expectedUsed' = expectedUsed + 1,
      expectedC1Rem' = if (c1Active) expectedC1Rem + 1 else 0,
      expectedC2Rem' = if (c2Active) expectedC2Rem + 1 else 0,
      fullWriteChecked' = false,
      fullWriteAccepted' = false,
      upstreamState' = upstreamState,
      subCount' = subCount,
      everSubscribed' = everSubscribed,
      stageState' = stageState,
      lateSubOutcome' = lateSubOutcome,
      timeoutEvent' = timeoutEvent,
      lastAction' = Push,
      duringSubscribeDeliveries' = duringSubscribeDeliveries,
    }
  }

  // ResizableMultiReaderRingBuffer.scala:98-125 — write when size == maxCap returns false without modifying buffer.
  action bufWriteRejectedFull: bool = all {
    writeIx - readIx == maxCap,
    selSize' = selSize,
    selMaxFixed' = selMaxFixed,
    selKind' = selKind,
    selRejected' = selRejected,
    cap' = cap,
    maxCap' = maxCap,
    writeIx' = writeIx,
    readIx' = readIx,
    c1Active' = c1Active,
    c1Pos' = c1Pos,
    c2Active' = c2Active,
    c2Pos' = c2Pos,
    expectedUsed' = expectedUsed,
    expectedC1Rem' = expectedC1Rem,
    expectedC2Rem' = expectedC2Rem,
    fullWriteChecked' = true,
    fullWriteAccepted' = false,
    upstreamState' = upstreamState,
    subCount' = subCount,
    everSubscribed' = everSubscribed,
    stageState' = stageState,
    lateSubOutcome' = lateSubOutcome,
    timeoutEvent' = timeoutEvent,
    lastAction' = Other,
    duringSubscribeDeliveries' = duringSubscribeDeliveries,
  }

  // ResizableMultiReaderRingBuffer.scala:89-92 — register second cursor starting at readIx.
  action bufAddSecondCursor: bool = all {
    not(everSubscribed),
    upstreamState == 0,
    stageState == 0,
    not(c2Active),
    selSize' = selSize,
    selMaxFixed' = selMaxFixed,
    selKind' = selKind,
    selRejected' = selRejected,
    cap' = cap,
    maxCap' = maxCap,
    writeIx' = writeIx,
    readIx' = readIx,
    c1Active' = c1Active,
    c1Pos' = c1Pos,
    c2Active' = true,
    c2Pos' = readIx,
    expectedUsed' = expectedUsed,
    expectedC1Rem' = expectedC1Rem,
    expectedC2Rem' = writeIx - readIx,
    fullWriteChecked' = fullWriteChecked,
    fullWriteAccepted' = fullWriteAccepted,
    upstreamState' = upstreamState,
    subCount' = subCount,
    everSubscribed' = everSubscribed,
    stageState' = stageState,
    lateSubOutcome' = lateSubOutcome,
    timeoutEvent' = timeoutEvent,
    lastAction' = Other,
    duringSubscribeDeliveries' = duringSubscribeDeliveries,
  }

  // ResizableMultiReaderRingBuffer.scala — advance cursor 1 and update readIx to oldest active cursor.
  action bufReadCursor1: bool = all {
    stageState == 0,
    c1Active,
    c1Pos < writeIx,
    val nextC1 = c1Pos + 1
    // A completed upstream delivers this subscriber's terminal signal in the same drain.
    val terminal = upstreamState == 1 and subCount > 0 and nextC1 == writeIx
    val nextRead = minActiveCursor(not(terminal), nextC1, c2Active, c2Pos, writeIx)
    all {
      selSize' = selSize,
      selMaxFixed' = selMaxFixed,
      selKind' = selKind,
      selRejected' = selRejected,
      cap' = cap,
      maxCap' = maxCap,
      writeIx' = writeIx,
      readIx' = nextRead,
      c1Active' = not(terminal),
      c1Pos' = if (terminal) 0 else nextC1,
      c2Active' = c2Active,
      c2Pos' = c2Pos,
      expectedUsed' = writeIx - nextRead,
      expectedC1Rem' = expectedC1Rem - 1,
      expectedC2Rem' = expectedC2Rem,
      fullWriteChecked' = false,
      fullWriteAccepted' = false,
      upstreamState' = upstreamState,
      subCount' = if (terminal) subCount - 1 else subCount,
      everSubscribed' = everSubscribed,
      stageState' = if (terminal and subCount == 1) 1 else stageState,
      lateSubOutcome' = lateSubOutcome,
      timeoutEvent' = timeoutEvent,
      lastAction' = Receive,
      duringSubscribeDeliveries' = duringSubscribeDeliveries,
    }
  }

  // ResizableMultiReaderRingBuffer.scala — advance cursor 2 and update readIx to oldest active cursor.
  action bufReadCursor2: bool = all {
    stageState == 0,
    c2Active,
    c2Pos < writeIx,
    val nextC2 = c2Pos + 1
    // A completed upstream delivers this subscriber's terminal signal in the same drain.
    val terminal = upstreamState == 1 and subCount > 0 and nextC2 == writeIx
    val nextRead = minActiveCursor(c1Active, c1Pos, not(terminal), nextC2, writeIx)
    all {
      selSize' = selSize,
      selMaxFixed' = selMaxFixed,
      selKind' = selKind,
      selRejected' = selRejected,
      cap' = cap,
      maxCap' = maxCap,
      writeIx' = writeIx,
      readIx' = nextRead,
      c1Active' = c1Active,
      c1Pos' = c1Pos,
      c2Active' = not(terminal),
      c2Pos' = if (terminal) 0 else nextC2,
      expectedUsed' = writeIx - nextRead,
      expectedC1Rem' = expectedC1Rem,
      expectedC2Rem' = expectedC2Rem - 1,
      fullWriteChecked' = false,
      fullWriteAccepted' = false,
      upstreamState' = upstreamState,
      subCount' = if (terminal) subCount - 1 else subCount,
      everSubscribed' = everSubscribed,
      stageState' = if (terminal and subCount == 1) 1 else stageState,
      lateSubOutcome' = lateSubOutcome,
      timeoutEvent' = timeoutEvent,
      lastAction' = Other,
      duringSubscribeDeliveries' = duringSubscribeDeliveries,
    }
  }

  // ResizableMultiReaderRingBuffer.scala — standalone ring-buffer cursor removal (outside fanout subscriber lifecycle).
  action bufRemoveCursor1: bool = all {
    not(everSubscribed),
    c1Active,
    c2Active,
    val nextRead = minActiveCursor(false, 0, true, c2Pos, writeIx)
    all {
      selSize' = selSize,
      selMaxFixed' = selMaxFixed,
      selKind' = selKind,
      selRejected' = selRejected,
      cap' = cap,
      maxCap' = maxCap,
      writeIx' = writeIx,
      readIx' = nextRead,
      c1Active' = false,
      c1Pos' = 0,
      c2Active' = c2Active,
      c2Pos' = c2Pos,
      expectedUsed' = writeIx - nextRead,
      expectedC1Rem' = 0,
      expectedC2Rem' = expectedC2Rem,
      fullWriteChecked' = false,
      fullWriteAccepted' = false,
      upstreamState' = upstreamState,
      subCount' = subCount,
      everSubscribed' = everSubscribed,
      stageState' = stageState,
      lateSubOutcome' = lateSubOutcome,
      timeoutEvent' = timeoutEvent,
      lastAction' = Other,
      duringSubscribeDeliveries' = duringSubscribeDeliveries,
    }
  }

  // Buffers.scala:129-143 — ModuloFixedSizeBuffer rebase shifts readIx and writeIx equally preserving used count.
  action bufModuloRebase: bool = all {
    readIx > 0,
    val shift = readIx
    all {
      selSize' = selSize,
      selMaxFixed' = selMaxFixed,
      selKind' = selKind,
      selRejected' = selRejected,
      cap' = cap,
      maxCap' = maxCap,
      writeIx' = writeIx - shift,
      readIx' = 0,
      c1Active' = c1Active,
      c1Pos' = if (c1Active) c1Pos - shift else 0,
      c2Active' = c2Active,
      c2Pos' = if (c2Active) c2Pos - shift else 0,
      expectedUsed' = expectedUsed,
      expectedC1Rem' = expectedC1Rem,
      expectedC2Rem' = expectedC2Rem,
      fullWriteChecked' = fullWriteChecked,
      fullWriteAccepted' = fullWriteAccepted,
      upstreamState' = upstreamState,
      subCount' = subCount,
      everSubscribed' = everSubscribed,
      stageState' = stageState,
      lateSubOutcome' = lateSubOutcome,
      timeoutEvent' = timeoutEvent,
      lastAction' = Other,
      duringSubscribeDeliveries' = duringSubscribeDeliveries,
    }
  }

  // SubscriberManagement.scala:235-247 — start accepted subscribers at the oldest buffered element.
  action fanoutSubscribe: bool = all {
    subCount < 2,
    val canRegister = stageState == 0 and (upstreamState == 0 or (upstreamState == 1 and writeIx > readIx))
    val initFirstCursor = canRegister and (subCount == 0 or not(c1Active))
    val initSecondCursor = canRegister and not(initFirstCursor)
    val keepSecondCursor = c2Active and not(canRegister and subCount == 0)
    all {
      selSize' = selSize,
      selMaxFixed' = selMaxFixed,
      selKind' = selKind,
      selRejected' = selRejected,
      cap' = cap,
      maxCap' = maxCap,
      writeIx' = writeIx,
      readIx' = readIx,
      c1Active' = (initFirstCursor or c1Active),
      c1Pos' = if (initFirstCursor) readIx else c1Pos,
      c2Active' = (initSecondCursor or keepSecondCursor),
      c2Pos' = if (initSecondCursor) readIx else if (keepSecondCursor) c2Pos else 0,
      expectedUsed' = expectedUsed,
      expectedC1Rem' = if (initFirstCursor) writeIx - readIx else expectedC1Rem,
      expectedC2Rem' = if (initSecondCursor) writeIx - readIx else if (keepSecondCursor) expectedC2Rem else 0,
      fullWriteChecked' = fullWriteChecked,
      fullWriteAccepted' = fullWriteAccepted,
      upstreamState' = upstreamState,
      subCount' = if (canRegister) subCount + 1 else subCount,
      everSubscribed' = (everSubscribed or canRegister),
      stageState' = stageState,
      lateSubOutcome' = if (canRegister) lateSubOutcome else if (stageState != 0) stageState else upstreamState,
      timeoutEvent' = timeoutEvent,
      lastAction' = Subscribe,
      duringSubscribeDeliveries' = duringSubscribeDeliveries,
    }
  }

  // A request made from onSubscribe is serviced after that callback returns.
  action fanoutSubscribeWithDemand: bool = subscribeWithDemand(0)

  action subscribeWithDemand(deliveriesDuringSubscribe: int): bool = all {
    not(everSubscribed),
    upstreamState == 0,
    stageState == 0,
    c1Active and not(c2Active),
    writeIx == readIx + 1,
    selSize' = selSize,
    selMaxFixed' = selMaxFixed,
    selKind' = selKind,
    selRejected' = selRejected,
    cap' = cap,
    maxCap' = maxCap,
    writeIx' = writeIx,
    readIx' = writeIx,
    c1Active' = true,
    c1Pos' = writeIx,
    c2Active' = false,
    c2Pos' = c2Pos,
    expectedUsed' = 0,
    expectedC1Rem' = 0,
    expectedC2Rem' = 0,
    fullWriteChecked' = fullWriteChecked,
    fullWriteAccepted' = fullWriteAccepted,
    upstreamState' = upstreamState,
    subCount' = 1,
    everSubscribed' = true,
    stageState' = stageState,
    lateSubOutcome' = lateSubOutcome,
    timeoutEvent' = timeoutEvent,
    lastAction' = Other,
    duringSubscribeDeliveries' = deliveriesDuringSubscribe,
  }

  // FanoutPublisherBridgeStage.scala:78-81 — cancel the highest active cursor slot.
  action fanoutCancelSub: bool = removeSubscriber(Other)

  // SubscriberManagement.scala:134-142,262-279. A buffered delivery rejected by onNext
  // unregisters that cursor. The last departure also cancels the active upstream.
  action fanoutRejectNext: bool = all {
    upstreamState == 0,
    if (c2Active) c2Pos < writeIx else c1Pos < writeIx,
    removeSubscriber(RejectNext),
  }

  action removeSubscriber(signal: Signal): bool = all {
    stageState == 0,
    subCount > 0,
    val nextSub = subCount - 1
    val nextStage = if (nextSub == 0) 1 else 0
    val nextC1Active = c1Active and c2Active
    val nextRead = minActiveCursor(nextC1Active, c1Pos, false, 0, writeIx)
    all {
      selSize' = selSize,
      selMaxFixed' = selMaxFixed,
      selKind' = selKind,
      selRejected' = selRejected,
      cap' = cap,
      maxCap' = maxCap,
      writeIx' = writeIx,
      readIx' = nextRead,
      c1Active' = nextC1Active,
      c1Pos' = if (nextC1Active) c1Pos else 0,
      c2Active' = false,
      c2Pos' = 0,
      expectedUsed' = writeIx - nextRead,
      expectedC1Rem' = if (nextC1Active) expectedC1Rem else 0,
      expectedC2Rem' = 0,
      fullWriteChecked' = fullWriteChecked,
      fullWriteAccepted' = fullWriteAccepted,
      upstreamState' = upstreamState,
      subCount' = nextSub,
      everSubscribed' = everSubscribed,
      stageState' = nextStage,
      lateSubOutcome' = lateSubOutcome,
      timeoutEvent' = timeoutEvent,
      lastAction' = signal,
      duringSubscribeDeliveries' = duringSubscribeDeliveries,
    }
  }

  // SubscriberManagement.scala:205-221 — on upstream complete, keep stage running while unread elements remain for active subscribers.
  action fanoutUpstreamComplete: bool = all {
    upstreamState == 0,
    stageState == 0,
    val nextC1Active = subCount > 0 and c1Active and c1Pos < writeIx
    val nextC2Active = subCount > 0 and c2Active and c2Pos < writeIx
    val nextRead = if (subCount == 0) readIx else minActiveCursor(nextC1Active, c1Pos, nextC2Active, c2Pos, writeIx)
    all {
      selSize' = selSize,
      selMaxFixed' = selMaxFixed,
      selKind' = selKind,
      selRejected' = selRejected,
      cap' = cap,
      maxCap' = maxCap,
      writeIx' = writeIx,
      readIx' = nextRead,
      c1Active' = nextC1Active,
      c1Pos' = if (nextC1Active) c1Pos else 0,
      c2Active' = nextC2Active,
      c2Pos' = if (nextC2Active) c2Pos else 0,
      expectedUsed' = writeIx - nextRead,
      expectedC1Rem' = if (nextC1Active) expectedC1Rem else 0,
      expectedC2Rem' = if (nextC2Active) expectedC2Rem else 0,
      fullWriteChecked' = fullWriteChecked,
      fullWriteAccepted' = fullWriteAccepted,
      upstreamState' = 1,
      subCount' = (if (nextC1Active) 1 else 0) + (if (nextC2Active) 1 else 0),
      everSubscribed' = everSubscribed,
      stageState' = if (nextRead < writeIx) 0 else 1,
      lateSubOutcome' = lateSubOutcome,
      timeoutEvent' = timeoutEvent,
      lastAction' = Other,
      duringSubscribeDeliveries' = duringSubscribeDeliveries,
    }
  }

  // SubscriberManagement.scala:205-221 — complete stage once all unread elements are drained after upstream complete.
  action fanoutCompleteAfterDrain: bool = all {
    upstreamState == 1,
    stageState == 0,
    writeIx == readIx,
    selSize' = selSize,
    selMaxFixed' = selMaxFixed,
    selKind' = selKind,
    selRejected' = selRejected,
    cap' = cap,
    maxCap' = maxCap,
    writeIx' = writeIx,
    readIx' = readIx,
    c1Active' = c1Active,
    c1Pos' = c1Pos,
    c2Active' = c2Active,
    c2Pos' = c2Pos,
    expectedUsed' = expectedUsed,
    expectedC1Rem' = expectedC1Rem,
    expectedC2Rem' = expectedC2Rem,
    fullWriteChecked' = fullWriteChecked,
    fullWriteAccepted' = fullWriteAccepted,
    upstreamState' = upstreamState,
    subCount' = 0,
    everSubscribed' = everSubscribed,
    stageState' = 1,
    lateSubOutcome' = lateSubOutcome,
    timeoutEvent' = timeoutEvent,
    lastAction' = Other,
    duringSubscribeDeliveries' = duringSubscribeDeliveries,
  }

  // FanoutPublisherBridgeStage.scala:123-127 — upstream failure transitions stage to Failed.
  action fanoutUpstreamFail: bool = all {
    upstreamState == 0,
    stageState == 0,
    selSize' = selSize,
    selMaxFixed' = selMaxFixed,
    selKind' = selKind,
    selRejected' = selRejected,
    cap' = cap,
    maxCap' = maxCap,
    writeIx' = writeIx,
    readIx' = readIx,
    c1Active' = c1Active,
    c1Pos' = c1Pos,
    c2Active' = c2Active,
    c2Pos' = c2Pos,
    expectedUsed' = expectedUsed,
    expectedC1Rem' = expectedC1Rem,
    expectedC2Rem' = expectedC2Rem,
    fullWriteChecked' = fullWriteChecked,
    fullWriteAccepted' = fullWriteAccepted,
    upstreamState' = 2,
    subCount' = 0,
    everSubscribed' = everSubscribed,
    stageState' = 2,
    lateSubOutcome' = lateSubOutcome,
    timeoutEvent' = timeoutEvent,
    lastAction' = Other,
    duringSubscribeDeliveries' = duringSubscribeDeliveries,
  }

  // FanoutPublisherBridgeStage.scala:92-113 — CancelTermination fails stage when never subscribed.
  action fanoutTimeoutCancel: bool = all {
    stageState == 0,
    not(everSubscribed),
    selSize' = selSize,
    selMaxFixed' = selMaxFixed,
    selKind' = selKind,
    selRejected' = selRejected,
    cap' = cap,
    maxCap' = maxCap,
    writeIx' = writeIx,
    readIx' = readIx,
    c1Active' = c1Active,
    c1Pos' = c1Pos,
    c2Active' = c2Active,
    c2Pos' = c2Pos,
    expectedUsed' = expectedUsed,
    expectedC1Rem' = expectedC1Rem,
    expectedC2Rem' = expectedC2Rem,
    fullWriteChecked' = fullWriteChecked,
    fullWriteAccepted' = fullWriteAccepted,
    upstreamState' = 2,
    subCount' = 0,
    everSubscribed' = everSubscribed,
    stageState' = 2,
    lateSubOutcome' = lateSubOutcome,
    timeoutEvent' = 1,
    lastAction' = Other,
    duringSubscribeDeliveries' = duringSubscribeDeliveries,
  }

  // FanoutPublisherBridgeStage.scala:92-113 — WarnTermination logs warning and keeps stage Running.
  action fanoutTimeoutWarn: bool = all {
    stageState == 0,
    not(everSubscribed),
    selSize' = selSize,
    selMaxFixed' = selMaxFixed,
    selKind' = selKind,
    selRejected' = selRejected,
    cap' = cap,
    maxCap' = maxCap,
    writeIx' = writeIx,
    readIx' = readIx,
    c1Active' = c1Active,
    c1Pos' = c1Pos,
    c2Active' = c2Active,
    c2Pos' = c2Pos,
    expectedUsed' = expectedUsed,
    expectedC1Rem' = expectedC1Rem,
    expectedC2Rem' = expectedC2Rem,
    fullWriteChecked' = fullWriteChecked,
    fullWriteAccepted' = fullWriteAccepted,
    upstreamState' = upstreamState,
    subCount' = subCount,
    everSubscribed' = everSubscribed,
    stageState' = 0,
    lateSubOutcome' = lateSubOutcome,
    timeoutEvent' = 2,
    lastAction' = Other,
    duringSubscribeDeliveries' = duringSubscribeDeliveries,
  }

  action idle: bool = idleAs(Other)

  action idleAs(signal: Signal): bool = all {
    selSize' = selSize,
    selMaxFixed' = selMaxFixed,
    selKind' = selKind,
    selRejected' = selRejected,
    cap' = cap,
    maxCap' = maxCap,
    writeIx' = writeIx,
    readIx' = readIx,
    c1Active' = c1Active,
    c1Pos' = c1Pos,
    c2Active' = c2Active,
    c2Pos' = c2Pos,
    expectedUsed' = expectedUsed,
    expectedC1Rem' = expectedC1Rem,
    expectedC2Rem' = expectedC2Rem,
    fullWriteChecked' = fullWriteChecked,
    fullWriteAccepted' = fullWriteAccepted,
    upstreamState' = upstreamState,
    subCount' = subCount,
    everSubscribed' = everSubscribed,
    stageState' = stageState,
    lateSubOutcome' = lateSubOutcome,
    timeoutEvent' = timeoutEvent,
    lastAction' = signal,
    duringSubscribeDeliveries' = duringSubscribeDeliveries,
  }

  action step: bool = any {
    selectBufferKind,
    selectZeroSizeBuffer,
    bufWrite,
    bufWriteRejectedFull,
    bufAddSecondCursor,
    bufReadCursor1,
    bufReadCursor2,
    bufRemoveCursor1,
    bufModuloRebase,
    fanoutSubscribe,
    fanoutSubscribeWithDemand,
    fanoutCancelSub,
    fanoutRejectNext,
    fanoutUpstreamComplete,
    fanoutCompleteAfterDrain,
    fanoutUpstreamFail,
    fanoutTimeoutCancel,
    fanoutTimeoutWarn,
    idle,
  }

  // EARS-SFB-001: size == 0 is rejected; positive inputs match FixedSize vs Bounded selection.
  val bufferSelectionMatchesPekko: bool =
    (selSize == 0 implies selRejected) and
    (selSize > 0 implies (
      not(selRejected) and
      ((selSize < 128 or selSize < selMaxFixed) implies selKind == 0) and
      ((selSize >= 128 and selSize >= selMaxFixed) implies selKind == 1)
    ))

  // EARS-SFB-003, EARS-SFB-004: bounded size, cursor order, and full-buffer write rejection.
  val ringSizeWithinMaxAndCursorOrder: bool =
    0 <= writeIx - readIx and writeIx - readIx <= maxCap and
    (c1Active implies (readIx <= c1Pos and c1Pos <= writeIx)) and
    (c2Active implies (readIx <= c2Pos and c2Pos <= writeIx)) and
    (fullWriteChecked implies not(fullWriteAccepted))

  // EARS-SFB-002, EARS-SFB-004: used count and per-cursor remaining counts preserved across growth & rebase.
  val ringGrowthPreservesCount: bool =
    (writeIx - readIx == expectedUsed) and
    (c1Active implies (writeIx - c1Pos == expectedC1Rem)) and
    (c2Active implies (writeIx - c2Pos == expectedC2Rem))

  // EARS-SFB-005
  val partialCancelKeepsRemainingAlive: bool =
    (upstreamState == 0 and subCount > 0) implies stageState == 0

  val activeSubscribersHaveCursors: bool =
    (everSubscribed and stageState == 0) implies
      subCount == (if (c1Active) 1 else 0) + (if (c2Active) 1 else 0)

  // EARS-SFB-005
  val lateSubscriberReceivesTerminalSignal: bool =
    (stageState != 0 and lateSubOutcome != 0) implies (lateSubOutcome == stageState)

  // EARS-SFB-006: actual timeoutEvent vs stageState relationship.
  val timeoutModeSemantics: bool =
    (timeoutEvent == 1 implies stageState == 2) and
    ((timeoutEvent == 2 and upstreamState == 0 and not(everSubscribed)) implies stageState == 0)

  val callbacksAreSerialized: bool = duringSubscribeDeliveries == 0

  // SubscriberManagement.scala:134-142,262-279. The highest numbered reader failed.
  val rejectedReaderRemoved = lastAction == RejectNext implies
    (not(c2Active) and (subCount == 0 implies stageState == 1))
  val survivingReaderAdvances = (lastAction == Receive and c1Active) implies c1Pos > 0

  val invariant = and {
    rejectedReaderRemoved,
    survivingReaderAdvances,
    callbacksAreSerialized,
    bufferSelectionMatchesPekko,
    ringSizeWithinMaxAndCursorOrder,
    ringGrowthPreservesCount,
    partialCancelKeepsRemainingAlive,
    activeSubscribersHaveCursors,
    lateSubscriberReceivesTerminalSignal,
    timeoutModeSemantics,
  }

  // --- Witness runs ---

  action initWarnPublisher = init

  run ringBufferGrowCursorAndRebaseTest =
    init
      .then(selectBufferKind)
      .then(bufWrite)
      .then(bufReadCursor1)
      .then(bufWrite)
      .then(bufAddSecondCursor)
      .expect(invariant and c2Pos == readIx and readIx == 1)
      .then(bufReadCursor1)
      .then(bufWrite)
      .then(bufWrite)
      .expect(invariant and cap == 4 and readIx == 0 and c1Pos == 1)
      .then(bufRemoveCursor1)
      .then(bufReadCursor2)
      .expect(invariant and readIx == c2Pos)

  run ringBufferRejectsWriteWhenFullTest =
    init
      .then(selectZeroSizeBuffer)
      .expect(invariant and selRejected)
      .then(bufWrite)
      .then(bufWrite)
      .then(bufWrite)
      .then(bufWrite)
      .then(bufWriteRejectedFull)
      .expect(invariant and fullWriteChecked and not(fullWriteAccepted))

  run fanoutRejectedDeliveryKeepsPeerTest = init
    .then(fanoutSubscribe).then(fanoutSubscribe).then(bufWrite).then(fanoutRejectNext)
    .expect(invariant and subCount == 1 and expectedUsed == 1 and stageState == 0)
    .then(bufReadCursor1).then(bufWrite).then(bufReadCursor1)
    .expect(invariant and c1Pos == 2 and expectedUsed == 0)

  run fanoutLastReaderRejectsTest = init
    .then(fanoutSubscribe).then(bufWrite).then(fanoutRejectNext)
    .expect(invariant and subCount == 0 and expectedUsed == 0 and stageState == 1)

  run bugRejectedReaderKeptTest = init
    .then(fanoutSubscribe).then(fanoutSubscribe).then(bufWrite).then(idleAs(RejectNext))
    .expect(not(rejectedReaderRemoved))

  run bugSurvivorStalledTest = init
    .then(fanoutSubscribe).then(fanoutSubscribe).then(bufWrite).then(fanoutRejectNext)
    .then(idleAs(Receive)).expect(not(survivingReaderAdvances))

  run fanoutPartialCancelAndLateSubscriberTest =
    init
      .then(fanoutSubscribe)
      .then(fanoutSubscribe)
      .then(fanoutCancelSub)
      .expect(invariant and subCount == 1 and not(c2Active) and stageState == 0)
      .then(bufWrite)
      .then(fanoutUpstreamComplete)
      .expect(invariant and stageState == 0)
      .then(bufReadCursor1)
      .then(fanoutSubscribe)
      .expect(invariant and stageState == 1 and lateSubOutcome == 1)

  run fanoutBothCursorsDrainAndLateSubWhileNonEmptyTest =
    init
      .then(fanoutSubscribe)
      .then(bufWrite)
      .then(fanoutUpstreamComplete)
      .then(fanoutSubscribe)
      .expect(invariant and subCount == 2 and c2Active and c2Pos == readIx and stageState == 0 and lateSubOutcome == 0)
      .then(bufReadCursor1)
      .expect(invariant and subCount == 1 and stageState == 0)
      .then(bufReadCursor2)
      .expect(invariant and stageState == 1 and writeIx == readIx)

  run fanoutLateSubscriberReusesFirstCursorTest =
    init
      .then(fanoutSubscribe)
      .then(fanoutSubscribe)
      .then(bufWrite)
      .then(fanoutUpstreamComplete)
      .then(bufReadCursor1)
      .expect(invariant and not(c1Active) and c2Active and subCount == 1)
      .then(fanoutSubscribe)
      .expect(invariant and c1Active and c1Pos == readIx and subCount == 2)
      .then(bufReadCursor2)
      .then(bufReadCursor1)
      .expect(invariant and subCount == 0 and stageState == 1 and writeIx == readIx)

  run fanoutLateSubscriberReusesSecondCursorTest =
    init
      .then(fanoutSubscribe)
      .then(fanoutSubscribe)
      .then(bufWrite)
      .then(fanoutUpstreamComplete)
      .then(bufReadCursor2)
      .expect(invariant and c1Active and not(c2Active) and subCount == 1)
      .then(fanoutSubscribe)
      .expect(invariant and c2Active and c2Pos == readIx and subCount == 2)
      .then(bufReadCursor1)
      .then(bufReadCursor2)
      .expect(invariant and subCount == 0 and stageState == 1 and writeIx == readIx)

  run fanoutUpstreamCompletionReleasesCaughtUpCursorTest =
    init
      .then(fanoutSubscribe)
      .then(fanoutSubscribe)
      .then(bufWrite)
      .then(bufReadCursor1)
      .expect(invariant and c1Active and subCount == 2)
      .then(fanoutUpstreamComplete)
      .expect(invariant and not(c1Active) and c2Active and subCount == 1)
      .then(fanoutSubscribe)
      .then(bufReadCursor2)
      .then(bufReadCursor1)
      .expect(invariant and subCount == 0 and stageState == 1 and writeIx == readIx)

  run fanoutLastSubscriberCancelShutsDownTest =
    init
      .then(fanoutSubscribe)
      .then(fanoutCancelSub)
      .then(fanoutSubscribe)
      .expect(invariant and subCount == 0 and stageState == 1 and lateSubOutcome == 1)

  run fanoutTimeoutWarnTest =
    initWarnPublisher
      .then(fanoutTimeoutWarn)
      .expect(invariant and stageState == 0 and timeoutEvent == 2)
      .then(fanoutSubscribe)
      .expect(invariant and subCount == 1 and lateSubOutcome == 0)

  run fanoutTimeoutCancelTest =
    init
      .then(fanoutTimeoutCancel)
      .then(fanoutSubscribe)
      .expect(invariant and stageState == 2 and lateSubOutcome == 2)

  run fanoutUpstreamFailLateSubscriberTest =
    init
      .then(fanoutSubscribe)
      .then(fanoutUpstreamFail)
      .then(fanoutSubscribe)
      .expect(invariant and stageState == 2 and lateSubOutcome == 2)

  run fanoutRequestFromOnSubscribeTest =
    init
      .then(bufWrite)
      .then(fanoutSubscribeWithDemand)
      .expect(invariant and subCount == 1 and expectedUsed == 0)

  // --- Negative control runs (mutants) ---

  run bugFanoutDeliveryDuringSubscribeTest =
    init
      .then(bufWrite)
      .then(subscribeWithDemand(1))
      .expect(not(callbacksAreSerialized))

  // EARS-SFB-001: selecting FixedSizeBuffer (0) for size=256 >= maxFixed=128 breaks bufferSelectionMatchesPekko.
  run bugBufferSelectionWrongKindTest =
    init
      .then(all {
        selSize' = 256,
        selMaxFixed' = 128,
        selKind' = 0,
        selRejected' = false,
        cap' = cap,
        maxCap' = maxCap,
        writeIx' = writeIx,
        readIx' = readIx,
        c1Active' = c1Active,
        c1Pos' = c1Pos,
        c2Active' = c2Active,
        c2Pos' = c2Pos,
        expectedUsed' = expectedUsed,
        expectedC1Rem' = expectedC1Rem,
        expectedC2Rem' = expectedC2Rem,
        fullWriteChecked' = fullWriteChecked,
        fullWriteAccepted' = fullWriteAccepted,
        upstreamState' = upstreamState,
        subCount' = subCount,
        everSubscribed' = everSubscribed,
        stageState' = stageState,
        lateSubOutcome' = lateSubOutcome,
        timeoutEvent' = timeoutEvent,
        lastAction' = Other,
        duringSubscribeDeliveries' = duringSubscribeDeliveries,
      })
      .expect(not(bufferSelectionMatchesPekko))

  // EARS-SFB-001: accepting size == 0 instead of rejecting breaks bufferSelectionMatchesPekko.
  run bugZeroSizeBufferAcceptedTest =
    init
      .then(all {
        selSize' = 0,
        selMaxFixed' = 128,
        selKind' = 0,
        selRejected' = false,
        cap' = cap,
        maxCap' = maxCap,
        writeIx' = writeIx,
        readIx' = readIx,
        c1Active' = c1Active,
        c1Pos' = c1Pos,
        c2Active' = c2Active,
        c2Pos' = c2Pos,
        expectedUsed' = expectedUsed,
        expectedC1Rem' = expectedC1Rem,
        expectedC2Rem' = expectedC2Rem,
        fullWriteChecked' = fullWriteChecked,
        fullWriteAccepted' = fullWriteAccepted,
        upstreamState' = upstreamState,
        subCount' = subCount,
        everSubscribed' = everSubscribed,
        stageState' = stageState,
        lateSubOutcome' = lateSubOutcome,
        timeoutEvent' = timeoutEvent,
        lastAction' = Other,
        duringSubscribeDeliveries' = duringSubscribeDeliveries,
      })
      .expect(not(bufferSelectionMatchesPekko))

  // EARS-SFB-003: writing past maxCap breaks ringSizeWithinMaxAndCursorOrder.
  run bugRingWriteOverflowsMaxCapTest =
    init
      .then(bufWrite)
      .then(bufWrite)
      .then(bufWrite)
      .then(bufWrite)
      .then(all {
        selSize' = selSize,
        selMaxFixed' = selMaxFixed,
        selKind' = selKind,
        selRejected' = selRejected,
        cap' = cap,
        maxCap' = maxCap,
        writeIx' = writeIx + 1,
        readIx' = readIx,
        c1Active' = c1Active,
        c1Pos' = c1Pos,
        c2Active' = c2Active,
        c2Pos' = c2Pos,
        expectedUsed' = expectedUsed + 1,
        expectedC1Rem' = expectedC1Rem + 1,
        expectedC2Rem' = expectedC2Rem,
        fullWriteChecked' = fullWriteChecked,
        fullWriteAccepted' = fullWriteAccepted,
        upstreamState' = upstreamState,
        subCount' = subCount,
        everSubscribed' = everSubscribed,
        stageState' = stageState,
        lateSubOutcome' = lateSubOutcome,
        timeoutEvent' = timeoutEvent,
        lastAction' = Other,
        duringSubscribeDeliveries' = duringSubscribeDeliveries,
      })
      .expect(not(ringSizeWithinMaxAndCursorOrder))

  // EARS-SFB-004: reporting write success when buffer is already at maxCap breaks ringSizeWithinMaxAndCursorOrder.
  run bugFullWriteReportsSuccessTest =
    init
      .then(bufWrite)
      .then(bufWrite)
      .then(bufWrite)
      .then(bufWrite)
      .then(all {
        selSize' = selSize,
        selMaxFixed' = selMaxFixed,
        selKind' = selKind,
        selRejected' = selRejected,
        cap' = cap,
        maxCap' = maxCap,
        writeIx' = writeIx,
        readIx' = readIx,
        c1Active' = c1Active,
        c1Pos' = c1Pos,
        c2Active' = c2Active,
        c2Pos' = c2Pos,
        expectedUsed' = expectedUsed,
        expectedC1Rem' = expectedC1Rem,
        expectedC2Rem' = expectedC2Rem,
        fullWriteChecked' = true,
        fullWriteAccepted' = true,
        upstreamState' = upstreamState,
        subCount' = subCount,
        everSubscribed' = everSubscribed,
        stageState' = stageState,
        lateSubOutcome' = lateSubOutcome,
        timeoutEvent' = timeoutEvent,
        lastAction' = Other,
        duringSubscribeDeliveries' = duringSubscribeDeliveries,
      })
      .expect(not(ringSizeWithinMaxAndCursorOrder))

  // EARS-SFB-002, EARS-SFB-004: rebase losing 1 unread element breaks ringGrowthPreservesCount.
  run bugRebaseDropsCursorOffsetTest =
    init
      .then(bufWrite)
      .then(bufWrite)
      .then(bufReadCursor1)
      .then(all {
        selSize' = selSize,
        selMaxFixed' = selMaxFixed,
        selKind' = selKind,
        selRejected' = selRejected,
        cap' = cap,
        maxCap' = maxCap,
        writeIx' = 0,
        readIx' = 0,
        c1Active' = c1Active,
        c1Pos' = 0,
        c2Active' = c2Active,
        c2Pos' = 0,
        expectedUsed' = expectedUsed,
        expectedC1Rem' = expectedC1Rem,
        expectedC2Rem' = expectedC2Rem,
        fullWriteChecked' = fullWriteChecked,
        fullWriteAccepted' = fullWriteAccepted,
        upstreamState' = upstreamState,
        subCount' = subCount,
        everSubscribed' = everSubscribed,
        stageState' = stageState,
        lateSubOutcome' = lateSubOutcome,
        timeoutEvent' = timeoutEvent,
        lastAction' = Other,
        duringSubscribeDeliveries' = duringSubscribeDeliveries,
      })
      .expect(not(ringGrowthPreservesCount))

  // EARS-SFB-005: cancelling one subscriber killing remaining subscribers breaks partialCancelKeepsRemainingAlive.
  run bugCancelOneKillsAllSubscribersTest =
    init
      .then(fanoutSubscribe)
      .then(fanoutSubscribe)
      .then(all {
        selSize' = selSize,
        selMaxFixed' = selMaxFixed,
        selKind' = selKind,
        selRejected' = selRejected,
        cap' = cap,
        maxCap' = maxCap,
        writeIx' = writeIx,
        readIx' = readIx,
        c1Active' = c1Active,
        c1Pos' = c1Pos,
        c2Active' = c2Active,
        c2Pos' = c2Pos,
        expectedUsed' = expectedUsed,
        expectedC1Rem' = expectedC1Rem,
        expectedC2Rem' = expectedC2Rem,
        fullWriteChecked' = fullWriteChecked,
        fullWriteAccepted' = fullWriteAccepted,
        upstreamState' = 0,
        subCount' = 1,
        everSubscribed' = true,
        stageState' = 1,
        lateSubOutcome' = lateSubOutcome,
        timeoutEvent' = timeoutEvent,
        lastAction' = Other,
        duringSubscribeDeliveries' = duringSubscribeDeliveries,
      })
      .expect(not(partialCancelKeepsRemainingAlive))

  // EARS-SFB-005: late subscriber receiving Completed instead of Failed breaks lateSubscriberReceivesTerminalSignal.
  run bugLateSubscriberWrongTerminalSignalTest =
    init
      .then(fanoutUpstreamFail)
      .then(all {
        selSize' = selSize,
        selMaxFixed' = selMaxFixed,
        selKind' = selKind,
        selRejected' = selRejected,
        cap' = cap,
        maxCap' = maxCap,
        writeIx' = writeIx,
        readIx' = readIx,
        c1Active' = c1Active,
        c1Pos' = c1Pos,
        c2Active' = c2Active,
        c2Pos' = c2Pos,
        expectedUsed' = expectedUsed,
        expectedC1Rem' = expectedC1Rem,
        expectedC2Rem' = expectedC2Rem,
        fullWriteChecked' = fullWriteChecked,
        fullWriteAccepted' = fullWriteAccepted,
        upstreamState' = 2,
        subCount' = 0,
        everSubscribed' = true,
        stageState' = 2,
        lateSubOutcome' = 1,
        timeoutEvent' = timeoutEvent,
        lastAction' = Other,
        duringSubscribeDeliveries' = duringSubscribeDeliveries,
      })
      .expect(not(lateSubscriberReceivesTerminalSignal))

  // EARS-SFB-006: WarnTermination failing stage breaks timeoutModeSemantics without helper bug flags.
  run bugWarnTimeoutFailsStageTest =
    init
      .then(all {
        selSize' = selSize,
        selMaxFixed' = selMaxFixed,
        selKind' = selKind,
        selRejected' = selRejected,
        cap' = cap,
        maxCap' = maxCap,
        writeIx' = writeIx,
        readIx' = readIx,
        c1Active' = c1Active,
        c1Pos' = c1Pos,
        c2Active' = c2Active,
        c2Pos' = c2Pos,
        expectedUsed' = expectedUsed,
        expectedC1Rem' = expectedC1Rem,
        expectedC2Rem' = expectedC2Rem,
        fullWriteChecked' = fullWriteChecked,
        fullWriteAccepted' = fullWriteAccepted,
        upstreamState' = 0,
        subCount' = 0,
        everSubscribed' = false,
        stageState' = 2,
        lateSubOutcome' = lateSubOutcome,
        timeoutEvent' = 2,
        lastAction' = Other,
        duringSubscribeDeliveries' = duringSubscribeDeliveries,
      })
      .expect(not(timeoutModeSemantics))
}
