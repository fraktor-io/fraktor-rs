// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface

// Edge session contract seen from the edge device: lifecycle, buffer-aware credit flow control,
// reconnect receive-window accounting, the bounded offline queue, frame deduplication, and the
// reconnect deadline of `EdgeClientBridge` talking to `EdgeGatewayProxy` under
// `EdgeProfile::constrained`.
//
// This protocol is original to fraktor-rs. Apache Pekko v2.0.0 has no edge module, so there is no
// upstream case to cite.
//
// State-to-production mapping:
// - `state`         -> `EdgeClientBridge::state()`
// - `credits`       -> `EdgeClientBridge::credits().available()`, and the gateway's ledger
//                      `EdgeGatewayProxy::inbound_window().available()`, which must be equal
// - `queued`        -> `EdgeClientBridge::queued_messages()`
// - `delivered`     -> messages drained from `EdgeGatewayProxy::drain_delivered()`
// - `lastDelivered` -> number of the newest drained message after a full flush (numbered from 1)
// - `dropped`       -> messages lost with `EdgeTellOutcome::{QueuedAfterEviction, Dropped}`
// - `refused`       -> `EdgeLinkError::Backpressure` results of `EdgeClientBridge::tell`
// - `undelivered`   -> messages returned by `EdgeClientBridge::drain_queued()`
// - `pongs`         -> `EdgeClientBridge::pong_count()`
// - `armedMs`       -> delay between `EdgeClockPort::now_millis` and the last `EdgeTimerPort::arm`
// - `policy`        -> `EdgeOfflinePolicy` given to `EdgeClientBridge::new`
// - `buffered`, `bufferedLast`, `queueLast`, `told`, `lost`, `backoffMs`, `hasDataFrame`, `mutant`
//   are bookkeeping of the model
//
// Action-to-production mapping:
// - `connect`          -> `EdgeClientBridge::connect`
// - `openLink`         -> `EdgeClientBridge::on_link_opened`
// - `handshakeAccept`  -> `EdgeGatewayProxy::on_inbound(Handshake)`, `EdgeClientBridge::on_inbound(HandshakeAck)`
// - `handshakeReject`  -> `EdgeGatewayProxy::reject_handshake`, `EdgeClientBridge::on_inbound(HandshakeReject)`
// - `ping`             -> `EdgeClientBridge::send_ping` and the gateway's `Pong`
// - `tellSome`         -> `n` calls of `EdgeClientBridge::tell`, each received into gateway buffer before the next
// - `drainDelivered`   -> `EdgeGatewayProxy::drain_delivered()`
// - `loseInFlight`     -> `EdgeClientBridge::tell` whose frame is lost with the link
// - `grantSome`        -> `EdgeGatewayProxy::grant_credits(n)`, `EdgeClientBridge::on_inbound(CreditGrant)`
// - `redeliverData`    -> `EdgeGatewayProxy::on_inbound` with a `Data` frame it has already accepted
// - `closeLink`        -> `EdgeClientBridge::on_link_closed`, `EdgeGatewayProxy::on_peer_disconnected`
// - `deadlineElapsed`  -> `EdgeClientBridge::on_deadline` at the armed deadline
// - `earlyDeadline`    -> `EdgeClientBridge::on_deadline` before the armed deadline
// - `stopBridge`       -> `EdgeClientBridge::drain_queued`
//
// Model bounds and exclusions:
// - One client, one gateway, `EdgeProfile::constrained` constants.
// - Frame byte limits, malformed payloads, link I/O errors, a full link send queue, and sequence
//   wrap-around are out of the model. `edge_client_bridge_test.rs` and the Lean theorems on
//   `EdgeSequence` and `EdgeCreditBudget` cover them.
module edge_session {
  pure val CAPACITY = 8
  pure val OFFLINE_CAPACITY = 8
  pure val CONNECT_TIMEOUT_MS = 10000
  pure val MIN_BACKOFF_MS = 500
  pure val MAX_BACKOFF_MS = 30000

  // Rule that this walk breaks, or "none". Only the `init` actions below choose it.
  var mutant: str
  var policy: str
  var state: str
  var credits: int
  var queued: int
  var queueLast: int
  var told: int
  var buffered: int
  var bufferedLast: int
  var delivered: int
  var lastDelivered: int
  var dropped: int
  var refused: int
  var lost: int
  var undelivered: int
  var hasDataFrame: bool
  var pongs: int
  var backoffMs: int
  var armedMs: int
  var lastOutcome: str

  pure def min(a: int, b: int): int = if (a < b) a else b
  pure def max(a: int, b: int): int = if (a > b) a else b

  action keepSetup = all {
    mutant' = mutant,
    policy' = policy,
  }

  action keepMessages = all {
    queued' = queued,
    queueLast' = queueLast,
    told' = told,
    buffered' = buffered,
    bufferedLast' = bufferedLast,
    delivered' = delivered,
    lastDelivered' = lastDelivered,
    dropped' = dropped,
    refused' = refused,
    lost' = lost,
    undelivered' = undelivered,
  }

  action keepTimer = all {
    backoffMs' = backoffMs,
    armedMs' = armedMs,
  }

  action initAs(name: str): bool = {
    nondet chosen = Set("dropNewest", "dropOldest").oneOf()
    initWith(chosen, name)
  }

  action init = initAs("none")

  // Each of these starts a walk that breaks one rule. The negative controls of the replay test show
  // that the implementation disagrees with it.
  action initKeepsCreditsOnClose = initAs("keepsCreditsOnClose")
  action initGrantsPastCapacity = initAs("grantsPastCapacity")
  action initGrantsPastBufferRoom = initAs("grantsPastBufferRoom")
  action initIgnoresBufferedOnReconnect = initAs("ignoresBufferedOnReconnect")
  action initSendsWithoutCredit = initAs("sendsWithoutCredit")
  action initQueuesPastCapacity = initAs("queuesPastCapacity")
  action initEvictsTheNewMessage = initAs("evictsTheNewMessage")
  action initKeepsTheFlushedQueue = initAs("keepsTheFlushedQueue")
  action initDeliversADuplicate = initAs("deliversADuplicate")
  action initNeverCapsTheBackoff = initAs("neverCapsTheBackoff")
  action initForgetsUndeliveredMessages = initAs("forgetsUndeliveredMessages")

  action initWith(chosen: str, name: str): bool = all {
    mutant' = name,
    policy' = chosen,
    state' = "disconnected",
    credits' = 0,
    queued' = 0,
    queueLast' = 0,
    told' = 0,
    buffered' = 0,
    bufferedLast' = 0,
    delivered' = 0,
    lastDelivered' = 0,
    dropped' = 0,
    refused' = 0,
    lost' = 0,
    undelivered' = 0,
    hasDataFrame' = false,
    pongs' = 0,
    backoffMs' = MIN_BACKOFF_MS,
    armedMs' = 0,
    lastOutcome' = "ok",
  }

  action connect = all {
    state == "disconnected",
    state' = "connecting",
    credits' = credits,
    backoffMs' = MIN_BACKOFF_MS,
    armedMs' = CONNECT_TIMEOUT_MS,
    lastOutcome' = "ok",
    keepMessages,
    keepSetup,
    hasDataFrame' = hasDataFrame,
    pongs' = pongs,
  }

  action openLink = all {
    state == "connecting",
    state' = "handshaking",
    credits' = credits,
    lastOutcome' = "ok",
    keepMessages,
    keepTimer,
    keepSetup,
    hasDataFrame' = hasDataFrame,
    pongs' = pongs,
  }

  // The gateway shrinks the offered window by undrained buffered messages, and the client flushes
  // as many queued messages as the offered window allows.
  action handshakeAccept = {
    val offered = if (mutant == "ignoresBufferedOnReconnect") CAPACITY
                  else max(0, CAPACITY - buffered)
    val flushed = min(queued, offered)
    all {
      state == "handshaking",
      state' = "active",
      credits' = offered - flushed,
      queued' = if (mutant == "keepsTheFlushedQueue") queued else queued - flushed,
      queueLast' = queueLast,
      told' = told,
      buffered' = buffered + flushed,
      bufferedLast' = if (flushed > 0 and flushed == queued) queueLast
                      else if (flushed > 0) 0
                      else bufferedLast,
      delivered' = delivered,
      lastDelivered' = lastDelivered,
      dropped' = dropped,
      refused' = refused,
      lost' = lost,
      undelivered' = undelivered,
      hasDataFrame' = (flushed > 0),
      backoffMs' = MIN_BACKOFF_MS,
      armedMs' = armedMs,
      lastOutcome' = "ok",
      keepSetup,
      pongs' = pongs,
    }
  }

  action handshakeReject = all {
    state == "handshaking",
    state' = "disconnected",
    credits' = 0,
    lastOutcome' = "rejected",
    keepMessages,
    keepTimer,
    keepSetup,
    hasDataFrame' = hasDataFrame,
    pongs' = pongs,
  }

  action ping = all {
    state == "active",
    state' = state,
    credits' = credits,
    pongs' = pongs + 1,
    lastOutcome' = "ok",
    keepMessages,
    keepTimer,
    keepSetup,
    hasDataFrame' = hasDataFrame,
  }

  action tellActive(n: int): bool = {
    val sent = if (mutant == "sendsWithoutCredit") n
               else if (queued > 0) 0
               else min(n, credits)
    all {
      state == "active",
      credits' = credits - sent,
      queued' = queued,
      queueLast' = queueLast,
      buffered' = buffered + sent,
      bufferedLast' = if (sent > 0) told + sent else bufferedLast,
      delivered' = delivered,
      lastDelivered' = lastDelivered,
      dropped' = dropped,
      refused' = refused + n - sent,
      hasDataFrame' = (hasDataFrame or sent > 0),
      lastOutcome' = if (sent == n) "ok" else "backpressure",
    }
  }

  action tellOffline(n: int): bool = {
    val kept = if (mutant == "queuesPastCapacity") n else min(n, OFFLINE_CAPACITY - queued)
    all {
      state != "active",
      credits' = credits,
      queued' = queued + kept,
      queueLast' = if (policy == "dropOldest" and mutant != "evictsTheNewMessage") told + n
                   else if (kept > 0) told + kept
                   else queueLast,
      buffered' = buffered,
      bufferedLast' = bufferedLast,
      delivered' = delivered,
      lastDelivered' = lastDelivered,
      dropped' = dropped + n - kept,
      refused' = refused,
      hasDataFrame' = hasDataFrame,
      lastOutcome' = if (kept == n) "queued" else "dropped",
    }
  }

  action tell(n: int): bool = all {
    if (state == "active") tellActive(n) else tellOffline(n),
    told' = told + n,
    lost' = lost,
    undelivered' = undelivered,
    state' = state,
    keepTimer,
    keepSetup,
    pongs' = pongs,
  }

  action tellSome = {
    nondet n = Set(1, 4, 8).oneOf()
    tell(n)
  }

  action drainDelivered = all {
    buffered > 0,
    state' = state,
    credits' = credits,
    queued' = queued,
    queueLast' = queueLast,
    told' = told,
    buffered' = 0,
    bufferedLast' = 0,
    delivered' = delivered + buffered,
    lastDelivered' = if (bufferedLast > lastDelivered) bufferedLast else lastDelivered,
    dropped' = dropped,
    refused' = refused,
    lost' = lost,
    undelivered' = undelivered,
    hasDataFrame' = hasDataFrame,
    pongs' = pongs,
    lastOutcome' = "drained",
    keepTimer,
    keepSetup,
  }

  // Delivery is at most once: frames handed to a link that then closes are not retransmitted.
  action loseInFlight = all {
    state == "active",
    queued == 0,
    credits > 0,
    state' = "reconnecting",
    credits' = 0,
    queued' = queued,
    queueLast' = queueLast,
    told' = told + 1,
    buffered' = buffered,
    bufferedLast' = bufferedLast,
    delivered' = delivered,
    lastDelivered' = lastDelivered,
    dropped' = dropped,
    refused' = refused,
    lost' = lost + 1,
    undelivered' = undelivered,
    hasDataFrame' = false,
    backoffMs' = min(backoffMs * 2, MAX_BACKOFF_MS),
    armedMs' = backoffMs,
    lastOutcome' = "closed",
    keepSetup,
    pongs' = pongs,
  }

  // Buffer-aware credit admission: the gateway withholds grants while undrained messages fill the
  // buffer, and any admitted credits immediately flush queued offline messages in order.
  action grant(n: int): bool = {
    val headroom = max(0, CAPACITY - credits)
    val room = max(0, headroom - buffered)
    val admitted = if (mutant == "grantsPastCapacity") n
                   else if (mutant == "grantsPastBufferRoom") min(n, headroom)
                   else min(n, room)
    val flushed = if (admitted > 0) max(0, min(queued, credits + admitted)) else 0
    all {
      state == "active",
      state' = state,
      credits' = credits + admitted - flushed,
      queued' = queued - flushed,
      queueLast' = queueLast,
      told' = told,
      buffered' = buffered + flushed,
      bufferedLast' = if (flushed > 0 and flushed == queued) queueLast
                      else if (flushed > 0) 0
                      else bufferedLast,
      delivered' = delivered,
      lastDelivered' = lastDelivered,
      dropped' = dropped,
      refused' = refused,
      lost' = lost,
      undelivered' = undelivered,
      hasDataFrame' = (hasDataFrame or flushed > 0),
      lastOutcome' = "ok",
      keepTimer,
      keepSetup,
      pongs' = pongs,
    }
  }

  action grantSome = {
    nondet n = Set(2, 8).oneOf()
    grant(n)
  }

  action redeliverData = all {
    state == "active",
    hasDataFrame,
    state' = state,
    credits' = credits,
    queued' = queued,
    queueLast' = queueLast,
    told' = told,
    buffered' = if (mutant == "deliversADuplicate") buffered + 1 else buffered,
    bufferedLast' = bufferedLast,
    delivered' = delivered,
    lastDelivered' = lastDelivered,
    dropped' = dropped,
    refused' = refused,
    lost' = lost,
    undelivered' = undelivered,
    lastOutcome' = "duplicate",
    keepTimer,
    keepSetup,
    hasDataFrame' = hasDataFrame,
    pongs' = pongs,
  }

  action closeLink = all {
    state.in(Set("connecting", "handshaking", "active")),
    state' = "reconnecting",
    credits' = if (mutant == "keepsCreditsOnClose") credits else 0,
    hasDataFrame' = false,
    backoffMs' = min(backoffMs * 2, MAX_BACKOFF_MS),
    armedMs' = backoffMs,
    lastOutcome' = "closed",
    keepMessages,
    keepSetup,
    pongs' = pongs,
  }

  // The one armed deadline means "retry now" while reconnecting and "give this attempt up" while
  // connecting or handshaking. It means nothing in the two settled states.
  action deadlineElapsed = all {
    state' = if (state == "reconnecting") "connecting"
             else if (state.in(Set("connecting", "handshaking"))) "reconnecting"
             else state,
    backoffMs' = if (not(state.in(Set("connecting", "handshaking")))) backoffMs
                 else if (mutant == "neverCapsTheBackoff") backoffMs * 2
                 else min(backoffMs * 2, MAX_BACKOFF_MS),
    armedMs' = if (state == "reconnecting") CONNECT_TIMEOUT_MS
               else if (state.in(Set("connecting", "handshaking"))) backoffMs
               else armedMs,
    credits' = credits,
    lastOutcome' = "deadline",
    keepMessages,
    keepSetup,
    hasDataFrame' = hasDataFrame,
    pongs' = pongs,
  }

  action earlyDeadline = all {
    state.in(Set("connecting", "handshaking", "reconnecting")),
    state' = state,
    credits' = credits,
    lastOutcome' = "early",
    keepMessages,
    keepTimer,
    keepSetup,
    hasDataFrame' = hasDataFrame,
    pongs' = pongs,
  }

  action stopBridge = all {
    queued > 0,
    state' = state,
    credits' = credits,
    queued' = 0,
    queueLast' = queueLast,
    undelivered' = if (mutant == "forgetsUndeliveredMessages") undelivered else undelivered + queued,
    told' = told,
    buffered' = buffered,
    bufferedLast' = bufferedLast,
    delivered' = delivered,
    lastDelivered' = lastDelivered,
    dropped' = dropped,
    refused' = refused,
    lost' = lost,
    lastOutcome' = "stopped",
    keepTimer,
    keepSetup,
    hasDataFrame' = hasDataFrame,
    pongs' = pongs,
  }

  action step = any {
    connect,
    openLink,
    handshakeAccept,
    handshakeReject,
    ping,
    tellSome,
    drainDelivered,
    loseInFlight,
    grantSome,
    redeliverData,
    closeLink,
    deadlineElapsed,
    earlyDeadline,
    stopBridge,
  }

  val creditsBounded = 0 <= credits and credits <= CAPACITY
  val bufferedBounded = 0 <= buffered and buffered <= CAPACITY
  val windowRespectsBuffer = credits + buffered <= CAPACITY
  val inactiveHasNoCredits = (state != "active") implies (credits == 0)
  val offlineQueueBounded = 0 <= queued and queued <= OFFLINE_CAPACITY
  val activeQueueWaitsOnlyWithoutCredits = (state == "active" and queued > 0) implies (credits == 0)
  val everyMessageAccountedOnce = told == delivered + buffered + queued + dropped + refused + lost + undelivered
  val deadlineBounded = 0 <= armedMs and armedMs <= MAX_BACKOFF_MS
  val invariant = all {
    creditsBounded,
    bufferedBounded,
    windowRespectsBuffer,
    inactiveHasNoCredits,
    offlineQueueBounded,
    activeQueueWaitsOnlyWithoutCredits,
    everyMessageAccountedOnce,
    deadlineBounded,
  }

  run fullLifecycleTest = initWith("dropNewest", "none")
    .then(connect)
    .then(openLink)
    .then(handshakeAccept)
    .then(ping)
    .then(tell(1))
    .then(redeliverData)
    .then(grant(8))
    .expect(credits == CAPACITY - 1 and buffered == 1)
    .then(drainDelivered)
    .expect(delivered == 1 and buffered == 0)
    .then(grant(8))
    .expect(credits == CAPACITY)
    .then(closeLink)
    .then(deadlineElapsed)
    .then(openLink)
    .then(handshakeAccept)
    .expect(state == "active" and delivered == 1 and credits == CAPACITY)

  run reconnectWithUndrainedBufferTest = initWith("dropNewest", "none")
    .then(connect)
    .then(openLink)
    .then(handshakeAccept)
    .then(tell(4))
    .expect(buffered == 4 and credits == 4)
    .then(grant(8))
    .expect(credits == 4)
    .then(closeLink)
    .then(deadlineElapsed)
    .then(openLink)
    .then(handshakeAccept)
    .expect(state == "active" and buffered == 4 and credits == 4)
    .then(drainDelivered)
    .then(grant(8))
    .expect(delivered == 4 and buffered == 0 and credits == CAPACITY)

  run backpressureAndGrantTest = initWith("dropNewest", "none")
    .then(connect)
    .then(openLink)
    .then(handshakeAccept)
    .then(tell(8))
    .then(tell(1))
    .expect(lastOutcome == "backpressure" and refused == 1)
    .then(grant(2))
    .expect(credits == 0)
    .then(drainDelivered)
    .then(grant(2))
    .then(tell(1))
    .then(drainDelivered)
    .expect(credits == 1 and delivered == 9)

  run offlineQueueKeepsOldestTest = initWith("dropNewest", "none")
    .then(tell(8))
    .then(tell(4))
    .then(connect)
    .then(openLink)
    .then(handshakeAccept)
    .then(drainDelivered)
    .expect(delivered == 8 and lastDelivered == 8 and dropped == 4)

  run offlineQueueKeepsNewestTest = initWith("dropOldest", "none")
    .then(tell(8))
    .then(tell(4))
    .then(connect)
    .then(openLink)
    .then(handshakeAccept)
    .then(drainDelivered)
    .expect(delivered == 8 and lastDelivered == 12 and dropped == 4)

  run backoffDoublesTest = initWith("dropNewest", "none")
    .then(connect)
    .then(closeLink)
    .expect(armedMs == MIN_BACKOFF_MS)
    .then(earlyDeadline)
    .then(deadlineElapsed)
    .then(deadlineElapsed)
    .expect(state == "reconnecting" and armedMs == 2 * MIN_BACKOFF_MS)

  run stoppedBridgeReturnsItsQueueTest = initWith("dropNewest", "none")
    .then(tell(4))
    .then(stopBridge)
    .then(connect)
    .then(openLink)
    .then(handshakeAccept)
    .expect(buffered == 0 and delivered == 0 and undelivered == 4)

  run rejectedAndLostTest = initWith("dropNewest", "none")
    .then(connect)
    .then(openLink)
    .then(handshakeReject)
    .then(connect)
    .then(openLink)
    .then(handshakeAccept)
    .then(loseInFlight)
    .expect(state == "reconnecting" and lost == 1 and delivered == 0)
}
