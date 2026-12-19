// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
module remote_flush_and_large_stream {
  // phase tracks flush::flush_on_shutdown::FlushShutdownState.
  // Pekko v2.0.0 Artery FlushOnShutdown (FlushOnShutdown.scala:43-101) and
  // LargeMessagesStream (streamId = 3, ArteryTransport.scala:1035-1037) (#443).
  var phase: str
  var enqueued: int
  var delivered: int
  var remainingAcks: int
  var flushSent: int
  var maxOrdinaryFrame: int
  var maxLargeFrame: int
  var lastStreamId: int
  var lastPayload: int
  var lastAccepted: bool
  var ordinaryQueued: int
  var largeQueued: int

  action keepRouter: bool = all {
    maxOrdinaryFrame' = maxOrdinaryFrame, maxLargeFrame' = maxLargeFrame,
    lastStreamId' = lastStreamId, lastPayload' = lastPayload, lastAccepted' = lastAccepted,
    ordinaryQueued' = ordinaryQueued, largeQueued' = largeQueued,
  }

  action keepFlush: bool = all {
    phase' = phase, enqueued' = enqueued, delivered' = delivered,
    remainingAcks' = remainingAcks, flushSent' = flushSent,
    maxOrdinaryFrame' = maxOrdinaryFrame, maxLargeFrame' = maxLargeFrame,
  }

  action initWith(maxOrd: int, maxLarge: int): bool = all {
    phase' = "idle", enqueued' = 0, delivered' = 0, remainingAcks' = 0, flushSent' = 0,
    maxOrdinaryFrame' = maxOrd, maxLargeFrame' = maxLarge,
    lastStreamId' = 0, lastPayload' = 0, lastAccepted' = true, ordinaryQueued' = 0, largeQueued' = 0,
  }

  action init: bool = initWith(262144, 2097152)
  action enqueuePreShutdown: bool = all {
    phase == "idle", enqueued < 4, keepRouter,
    phase' = phase, enqueued' = enqueued + 1, delivered' = delivered, remainingAcks' = remainingAcks, flushSent' = flushSent,
  }
  action initiateShutdown(expectedAcks: int): bool = {
    val startFlush = phase == "idle"
    val nextPhase = if (not(startFlush)) phase else if (expectedAcks <= 0) "completed" else "flushing"
    val nextRem = if (not(startFlush)) remainingAcks else if (expectedAcks <= 0) 0 else expectedAcks
    val nextSent = if (startFlush and expectedAcks > 0) flushSent + 1 else flushSent
    all { keepRouter, phase' = nextPhase, enqueued' = enqueued, delivered' = delivered, remainingAcks' = nextRem, flushSent' = nextSent }
  }
  action receiveFlushAck: bool = all {
    phase == "flushing", remainingAcks > 0, keepRouter,
    val nextRem = remainingAcks - 1
    val done = nextRem == 0
    all {
      phase' = if (done) "completed" else "flushing", enqueued' = enqueued,
      delivered' = if (done) enqueued else delivered,
      remainingAcks' = nextRem, flushSent' = flushSent,
    }
  }
  action receiveUnexpectedAck: bool = all {
    phase == "flushing", keepRouter,
    phase' = phase, enqueued' = enqueued, delivered' = delivered, remainingAcks' = remainingAcks, flushSent' = flushSent,
  }
  action flushTimeout: bool = all {
    phase == "flushing", keepRouter,
    phase' = "timed_out", enqueued' = enqueued, delivered' = delivered, remainingAcks' = remainingAcks, flushSent' = flushSent,
  }
  action sendOrdinary(payloadLen: int): bool = {
    val ok = payloadLen <= maxOrdinaryFrame
    all { keepFlush, lastStreamId' = 2, lastPayload' = payloadLen, lastAccepted' = ok, ordinaryQueued' = if (ok) ordinaryQueued + 1 else ordinaryQueued, largeQueued' = largeQueued }
  }
  action sendLarge(payloadLen: int): bool = {
    val ok = payloadLen <= maxLargeFrame
    all { keepFlush, lastStreamId' = 3, lastPayload' = payloadLen, lastAccepted' = ok, ordinaryQueued' = ordinaryQueued, largeQueued' = if (ok) largeQueued + 1 else largeQueued }
  }
  action drainOrdinary: bool = all {
    ordinaryQueued > 0, keepFlush, lastStreamId' = lastStreamId, lastPayload' = lastPayload, lastAccepted' = lastAccepted, ordinaryQueued' = ordinaryQueued - 1, largeQueued' = largeQueued,
  }
  action drainLarge: bool = all {
    largeQueued > 0, keepFlush, lastStreamId' = lastStreamId, lastPayload' = lastPayload, lastAccepted' = lastAccepted, ordinaryQueued' = ordinaryQueued, largeQueued' = largeQueued - 1,
  }

  action step: bool = {
    nondet acks = Set(1, 2).oneOf()
    nondet payload = Set(64, 524288, 2000000, 3000000).oneOf()
    any {
      enqueuePreShutdown, initiateShutdown(acks), receiveFlushAck, receiveUnexpectedAck, flushTimeout,
      all { ordinaryQueued < 3, sendOrdinary(payload) }, all { largeQueued < 2, sendLarge(payload) },
      drainOrdinary, drainLarge,
    }
  }

  val flushSentAtMostOnce: bool = flushSent <= 1
  val completedDrainsAll: bool = (phase == "completed" and flushSent == 1) implies (remainingAcks == 0 and delivered == enqueued)
  val ordinaryRespectsBudget: bool = (lastStreamId == 2 and lastAccepted) implies (lastPayload <= maxOrdinaryFrame)
  val largeRespectsBudget: bool = (lastStreamId == 3 and lastAccepted) implies (lastPayload <= maxLargeFrame)
  val invariant: bool = and {
    flushSentAtMostOnce, completedDrainsAll, ordinaryRespectsBudget, largeRespectsBudget,
    remainingAcks >= 0, ordinaryQueued >= 0, largeQueued >= 0,
  }

  run flushDedupAndDrainTest =
    initWith(262144, 2097152).then(enqueuePreShutdown).then(enqueuePreShutdown).then(enqueuePreShutdown)
      .then(initiateShutdown(1)).then(initiateShutdown(1)).then(receiveUnexpectedAck).then(receiveFlushAck)

  run flushTimeoutPathTest =
    initWith(262144, 2097152).then(enqueuePreShutdown).then(initiateShutdown(2)).then(receiveFlushAck).then(flushTimeout)

  run largeStreamBudgetAndIsolationTest =
    initWith(262144, 2097152).then(sendLarge(2000000)).then(sendOrdinary(2000000))
      .then(sendOrdinary(64)).then(sendOrdinary(64)).then(drainOrdinary).then(drainOrdinary).then(drainLarge)

  run verifyAssertionsTest =
    flushDedupAndDrainTest.expect(phase == "completed" and flushSent == 1 and delivered == 3 and remainingAcks == 0)
}
