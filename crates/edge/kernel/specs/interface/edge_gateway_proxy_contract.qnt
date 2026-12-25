// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface

// Edge session contract seen from the cluster: an actor tells messages to `EdgeGatewayProxy`,
// which stands for the actors of one edge node and forwards them over the node's single link to
// `EdgeClientBridge`, under `EdgeProfile::constrained`.
//
// This protocol is original to fraktor-rs. Apache Pekko v2.0.0 has no edge module, so there is no
// upstream case to cite.
//
// State-to-production mapping:
// - `state`         -> `EdgeGatewayProxy::state()`
// - `credits`       -> `EdgeGatewayProxy::credits().available()`, and the edge node's ledger
//                      `EdgeClientBridge::inbound_window().available()`, which must be equal
// - `queued`        -> `EdgeGatewayProxy::queued_messages()`
// - `received`      -> messages drained from `EdgeClientBridge::drain_received()`
// - `lastReceived`  -> number of the newest received message (messages are numbered from 1)
// - `lastTarget`    -> `EdgeMessage::target()` of that message, or 0 before the first one
// - `dropped`       -> messages lost with `EdgeTellOutcome::{QueuedAfterEviction, Dropped}`
// - `deadLettered`  -> messages returned by `EdgeGatewayProxy::drain_queued()`
// - `policy`        -> `EdgeOfflinePolicy` given to `EdgeGatewayProxy::new`
// - `told`, `lost`, `queue`, `hasDataFrame`, `quiet`, `mutant` are bookkeeping of the model. `queue`
//   holds the waiting messages from slot 0, oldest first. `quiet` holds while the handshake is the newest frame the gateway accepted.
//
// Action-to-production mapping:
// - `attach`              -> handshake of the same `EdgeClientBridge` over a new link
// - `attachRebooted`      -> handshake of a new `EdgeClientBridge`, whose sequence numbers restart
// - `rejectEdge`          -> `EdgeGatewayProxy::reject_handshake`
// - `tellSome`            -> `n` calls of `EdgeGatewayProxy::tell`, each delivered before the next
// - `loseInFlight`        -> one `EdgeGatewayProxy::tell` whose frame is lost with the link
// - `grantSome`           -> `EdgeClientBridge::grant_credits(n)`, `EdgeGatewayProxy::on_inbound(CreditGrant)`
// - `redeliverHandshake`  -> `EdgeGatewayProxy::on_inbound` with the `Handshake` it has accepted
// - `redeliverData`       -> `EdgeClientBridge::on_inbound` with a `Data` frame it has accepted
// - `detach`              -> `EdgeGatewayProxy::on_peer_disconnected`, `EdgeClientBridge::on_link_closed`
// - `stopProxy`           -> `EdgeGatewayProxy::drain_queued`
//
// A full queue: `tell` never refuses a message and never ends the session. The queue loses the new
// message (`dropNewest`) or the oldest one (`dropOldest`), and the outcome names it, so that the host
// can send it to dead letters. `everyMessageAccountedOnce` forbids any other loss: a told message is
// received, waiting, reported as dropped, lost with a closed link, or returned by `drain_queued`.
//
// Model bounds and exclusions:
// - One edge node with two actors, one gateway proxy, `EdgeProfile::constrained` constants.
// - The edge device drains all received messages before the next action, so reconnections always
//   offer a full receive window of `CAPACITY`; undrained-buffer receive-window accounting is
//   modeled in `edge_session.qnt`.
// - Frame byte limits, malformed payloads, link I/O errors, a full link send queue, and sequence
//   wrap-around are out of the model. `edge_gateway_proxy_test.rs` and the Lean theorems on
//   `EdgeSequence` cover them.
module edge_gateway_proxy {
  pure val CAPACITY = 8
  pure val OFFLINE_CAPACITY = 8

  type Message = { number: int, target: int }

  // A map over fixed slots, because a list makes the symbolic check several times slower.
  type Slots = int -> Message
  pure val SLOTS = 0.to(OFFLINE_CAPACITY - 1)
  pure val EMPTY: Message = { number: 0, target: 0 }

  // Rule that this walk breaks, or "none". Only the `init` actions below choose it.
  var mutant: str
  var policy: str
  var state: str
  var credits: int
  var queued: int
  var queue: Slots
  var told: int
  var received: int
  var lastReceived: int
  var lastTarget: int
  var dropped: int
  var lost: int
  var deadLettered: int
  var hasDataFrame: bool
  var quiet: bool
  var lastOutcome: str

  pure def min(a: int, b: int): int = if (a < b) a else b
  pure def max(a: int, b: int): int = if (a > b) a else b

  action keepSetup = all {
    mutant' = mutant,
    policy' = policy,
  }

  pure def at(waiting: Slots, slot: int): Message = if (SLOTS.contains(slot)) waiting.get(slot) else EMPTY

  // Removes the `gone` oldest of `held` messages.
  pure def withoutOldest(waiting: Slots, held: int, gone: int): Slots =
    SLOTS.mapBy(slot => if (slot + gone < held) at(waiting, slot + gone) else EMPTY)

  // Appends the messages `first` to `first + count - 1` to `held` messages, then removes the `gone`
  // oldest. Messages past the last slot are the newest, and are lost.
  pure def enqueueAll(waiting: Slots, held: int, first: int, count: int, target: int, gone: int): Slots =
    SLOTS.mapBy(slot => {
      val place = slot + gone
      if (place < held) at(waiting, place)
      else if (place < held + count) { number: first + place - held, target: target }
      else EMPTY
    })

  action clearQueue = all {
    queue' = SLOTS.mapBy(_ => EMPTY),
    queued' = 0,
  }

  action keepQueue = all {
    queue' = queue,
    queued' = queued,
  }

  // The edge device receives the `count` oldest waiting messages.
  action receiveQueued(count: int): bool = all {
    received' = received + count,
    lastReceived' = if (count > 0) at(queue, count - 1).number else lastReceived,
    lastTarget' =
      if (count > 0 and mutant != "deliversToTheWrongActor") at(queue, count - 1).target else lastTarget,
  }

  action keepReceived = all {
    received' = received,
    lastReceived' = lastReceived,
    lastTarget' = lastTarget,
  }

  action keepLosses = all {
    dropped' = dropped,
    lost' = lost,
    deadLettered' = deadLettered,
  }

  action initAs(name: str): bool = {
    nondet chosen = Set("dropNewest", "dropOldest").oneOf()
    initWith(chosen, name)
  }

  action init = initAs("none")

  // Each of these starts a walk that breaks one rule. The negative controls of the replay test show
  // that the implementation disagrees with it.
  action initSendsWithoutCredit = initAs("sendsWithoutCredit")
  action initForgetsItsQueueOnReject = initAs("forgetsItsQueueOnReject")
  action initDeliversToTheWrongActor = initAs("deliversToTheWrongActor")
  action initGrantsAgainOnARepeatedHandshake = initAs("grantsAgainOnARepeatedHandshake")
  action initLosesDeadLetters = initAs("losesDeadLetters")
  action initKeepsCreditsOnDetach = initAs("keepsCreditsOnDetach")
  action initReportsALostMessageAsDropped = initAs("reportsALostMessageAsDropped")
  action initQueuesPastCapacity = initAs("queuesPastCapacity")
  action initKeepsTheFlushedQueue = initAs("keepsTheFlushedQueue")
  action initDropsWithoutCredit = initAs("dropsWithoutCredit")
  action initLeavesTheQueueOnGrant = initAs("leavesTheQueueOnGrant")

  action initWith(chosen: str, name: str): bool = all {
    mutant' = name,
    policy' = chosen,
    state' = "disconnected",
    credits' = 0,
    clearQueue,
    told' = 0,
    received' = 0,
    lastReceived' = 0,
    lastTarget' = 0,
    dropped' = 0,
    lost' = 0,
    deadLettered' = 0,
    hasDataFrame' = false,
    quiet' = false,
    lastOutcome' = "ok",
  }

  // Because the edge device drains before each action, it offers the full `CAPACITY` window (which
  // equals `OFFLINE_CAPACITY`), so the whole offline queue is flushed in order on attach.
  action accept(outcome: str): bool = all {
    state != "active",
    state' = "active",
    credits' = CAPACITY - queued,
    if (mutant == "keepsTheFlushedQueue") keepQueue else clearQueue,
    receiveQueued(queued),
    hasDataFrame' = (queued > 0),
    quiet' = true,
    lastOutcome' = outcome,
    keepLosses,
    keepSetup,
    told' = told,
  }

  action attach = accept("attached")

  action attachRebooted = accept("rebooted")

  action rejectEdge = all {
    state != "active",
    state' = "disconnected",
    credits' = 0,
    lastOutcome' = "rejected",
    if (mutant == "forgetsItsQueueOnReject") clearQueue else keepQueue,
    keepReceived,
    keepLosses,
    keepSetup,
    told' = told,
    hasDataFrame' = false,
    quiet' = false,
  }

  // Messages wait behind older ones and while no credit is left. The offline policy selects those
  // that a full queue loses.
  action tell(n: int, target: int): bool = {
    val sent = if (state != "active") 0 else if (mutant == "sendsWithoutCredit") n else min(n, max(0, credits))
    val kept = if (state == "active" and mutant == "dropsWithoutCredit") 0 else n - sent
    val capacity = if (mutant == "queuesPastCapacity") 2 * OFFLINE_CAPACITY else OFFLINE_CAPACITY
    val overflow = max(0, queued + kept - capacity)
    all {
      told' = told + n,
      credits' = credits - sent,
      queue' = enqueueAll(queue, queued, told + sent + 1, kept, target, if (policy == "dropOldest") overflow else 0),
      queued' = queued + kept - overflow,
      dropped' = dropped + overflow + n - sent - kept,
      received' = received + sent,
      lastReceived' = if (sent > 0) told + sent else lastReceived,
      lastTarget' = if (sent > 0) target else lastTarget,
      hasDataFrame' = (hasDataFrame or sent > 0),
      lastOutcome' = if (sent == n) "ok" else if (overflow > 0 or kept == 0) "dropped" else "queued",
      lost' = lost,
      deadLettered' = deadLettered,
      state' = state,
      quiet' = quiet,
      keepSetup,
    }
  }

  action tellSome = {
    nondet n = Set(1, 4, 8).oneOf()
    nondet target = Set(1, 2).oneOf()
    tell(n, target)
  }

  // Delivery is at most once: frames handed to a link that then closes are not retransmitted.
  action loseInFlight = all {
    state == "active",
    credits > 0,
    state' = "reconnecting",
    credits' = 0,
    told' = told + 1,
    lost' = if (mutant == "reportsALostMessageAsDropped") lost else lost + 1,
    dropped' = if (mutant == "reportsALostMessageAsDropped") dropped + 1 else dropped,
    deadLettered' = deadLettered,
    hasDataFrame' = false,
    quiet' = false,
    lastOutcome' = "closed",
    keepQueue,
    keepReceived,
    keepSetup,
  }

  // New credit first goes to the messages that wait.
  action grant(n: int): bool = {
    val granted = min(credits + n, CAPACITY)
    val flushed = if (mutant == "leavesTheQueueOnGrant") 0 else min(queued, max(0, granted))
    all {
      state == "active",
      state' = state,
      credits' = granted - flushed,
      quiet' = (quiet and credits == CAPACITY),
      lastOutcome' = "ok",
      queue' = withoutOldest(queue, queued, flushed),
      queued' = queued - flushed,
      receiveQueued(flushed),
      keepLosses,
      keepSetup,
      told' = told,
      hasDataFrame' = (hasDataFrame or flushed > 0),
    }
  }

  action grantSome = {
    nondet n = Set(2, 8).oneOf()
    grant(n)
  }

  // The gateway repeats its acknowledgement until another frame arrives. The repetition grants
  // nothing.
  action redeliverHandshake = all {
    state == "active",
    state' = state,
    credits' = if (mutant == "grantsAgainOnARepeatedHandshake") CAPACITY else credits,
    lastOutcome' = if (quiet) "acknowledged" else "malformed",
    keepQueue,
    keepReceived,
    keepLosses,
    keepSetup,
    told' = told,
    hasDataFrame' = hasDataFrame,
    quiet' = quiet,
  }

  action redeliverData = all {
    state == "active",
    hasDataFrame,
    state' = state,
    credits' = credits,
    received' = received,
    lastOutcome' = "duplicate",
    lastReceived' = lastReceived,
    lastTarget' = lastTarget,
    keepQueue,
    keepLosses,
    keepSetup,
    told' = told,
    hasDataFrame' = hasDataFrame,
    quiet' = quiet,
  }

  action detach = all {
    state == "active",
    state' = "reconnecting",
    credits' = if (mutant == "keepsCreditsOnDetach") credits else 0,
    lastOutcome' = "closed",
    keepQueue,
    keepReceived,
    keepLosses,
    keepSetup,
    told' = told,
    hasDataFrame' = false,
    quiet' = false,
  }

  action stopProxy = all {
    state' = state,
    credits' = credits,
    clearQueue,
    deadLettered' = if (mutant == "losesDeadLetters") deadLettered else deadLettered + queued,
    dropped' = dropped,
    lost' = lost,
    lastOutcome' = "stopped",
    keepReceived,
    keepSetup,
    told' = told,
    hasDataFrame' = hasDataFrame,
    quiet' = quiet,
  }

  action step = any {
    attach,
    attachRebooted,
    rejectEdge,
    tellSome,
    loseInFlight,
    grantSome,
    redeliverHandshake,
    redeliverData,
    detach,
    stopProxy,
  }

  val creditsBounded = 0 <= credits and credits <= CAPACITY
  val inactiveHasNoCredits = (state != "active") implies (credits == 0)
  val offlineQueueBounded = 0 <= queued and queued <= OFFLINE_CAPACITY
  val activeQueueWaitsOnlyWithoutCredits = (state == "active" and queued > 0) implies (credits == 0)
  val everyMessageAccountedOnce = told == received + queued + dropped + lost + deadLettered
  val receivedMessageHasTarget = (received > 0) iff (lastTarget != 0)
  val invariant = all {
    creditsBounded,
    inactiveHasNoCredits,
    offlineQueueBounded,
    activeQueueWaitsOnlyWithoutCredits,
    everyMessageAccountedOnce,
    receivedMessageHasTarget,
  }

  run offlineTellReachesItsTargetTest = initWith("dropNewest", "none")
    .then(tell(1, 1))
    .then(tell(1, 2))
    .then(attach)
    .then(redeliverHandshake)
    .expect(received == 2 and lastTarget == 2 and lastOutcome == "acknowledged")

  run messagesWaitForCreditTest = initWith("dropNewest", "none")
    .then(attach)
    .then(tell(8, 1))
    .then(tell(4, 2))
    .expect(lastOutcome == "queued" and lastTarget == 1 and queued == 4)
    .then(grant(2))
    .then(redeliverHandshake)
    .expect(lastOutcome == "malformed" and credits == 0 and queued == 2 and lastReceived == 10)
    .then(detach)
    .then(tell(1, 1))
    .then(attach)
    .then(redeliverData)
    .expect(credits == 5 and queued == 0 and received == 13 and lastTarget == 1)

  run fullQueueOfActiveSessionFollowsThePolicyTest = initWith("dropOldest", "none")
    .then(attach)
    .then(tell(8, 1))
    .then(tell(8, 1))
    .then(tell(4, 2))
    .expect(lastOutcome == "dropped" and dropped == 4)
    .then(grant(2))
    .expect(lastReceived == 14 and queued == 6)

  run rebootedEdgeIsAcceptedTest = initWith("dropOldest", "none")
    .then(attach)
    .then(loseInFlight)
    .then(tell(8, 1))
    .then(tell(4, 2))
    .then(attachRebooted)
    .expect(received == 8 and lastReceived == 13 and lost == 1 and dropped == 4)

  run stoppedProxyReturnsItsQueueTest = initWith("dropNewest", "none")
    .then(rejectEdge)
    .then(tell(4, 1))
    .then(stopProxy)
    .then(attach)
    .then(detach)
    .expect(received == 0 and deadLettered == 4)
}
