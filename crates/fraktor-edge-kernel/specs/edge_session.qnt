// SPDX-License-Identifier: Apache-2.0
// spec-kind: protocol

// Sans-IO edge session lifecycle and bounded credit flow-control contract
// for `EdgeClientBridge` and `EdgeGatewayProxy` under `EdgeProfile::constrained`.
//
// State-to-production mapping:
// - `state` -> `EdgeClientBridge::state()` / `EdgeSessionState`
// - `credits` -> `EdgeClientBridge::credits().available()` (`EdgeCreditBudget`)
// - `delivered` -> cumulative payloads drained from `EdgeGatewayProxy::drain_delivered()`
// - `pongs` -> `EdgeClientBridge::pong_count()`
// - `lastOutcome` -> observed result of the most recent bridge/proxy transition
//
// Action-to-production mapping:
// - `connect` -> `EdgeClientBridge::connect`
// - `openLink` -> `EdgeClientBridge::on_link_opened`
// - `handshakeAccept` -> `EdgeGatewayProxy::on_inbound(Handshake)` + `EdgeClientBridge::on_inbound(HandshakeAck)`
// - `handshakeReject` -> `EdgeGatewayProxy::reject_handshake` + `EdgeClientBridge::on_inbound(HandshakeReject)`
// - `ping` -> `EdgeClientBridge::send_ping` + `EdgeGatewayProxy::on_inbound(Ping)` + `EdgeClientBridge::on_inbound(Pong)`
// - `sendData` -> `EdgeClientBridge::send_data` + `EdgeGatewayProxy::on_inbound(Data)`
// - `sendBurst(n)` -> `n` consecutive `EdgeClientBridge::send_data` + `EdgeGatewayProxy::on_inbound(Data)` calls
// - `grantCredits(n)` -> `EdgeGatewayProxy::grant_credits(n)` + `EdgeClientBridge::on_inbound(CreditGrant)`
// - `closeLink` -> `EdgeClientBridge::on_link_closed` + `EdgeGatewayProxy::on_peer_disconnected`
// - `backoffElapsed` -> `EdgeClientBridge::on_backoff_elapsed`
//
// Model bounds and exclusions:
// - Parameterized for `EdgeProfile::constrained` (`CAPACITY = 8`, `INITIAL_GRANT = 8`).
// - Frame byte limits, malformed-frame decoding, sequence deduplication, and link I/O failures
//   are out of model scope and verified by unit/integration tests in `edge_walking_skeleton_test.rs`.
module edge_session {
  pure val CAPACITY = 8
  pure val INITIAL_GRANT = 8

  var state: str
  var credits: int
  var delivered: int
  var pongs: int
  var lastOutcome: str

  action init = all {
    state' = "disconnected",
    credits' = 0,
    delivered' = 0,
    pongs' = 0,
    lastOutcome' = "ok",
  }

  action connect = all {
    state == "disconnected",
    state' = "connecting",
    credits' = credits,
    delivered' = delivered,
    pongs' = pongs,
    lastOutcome' = "ok",
  }

  action openLink = all {
    state == "connecting",
    state' = "handshaking",
    credits' = credits,
    delivered' = delivered,
    pongs' = pongs,
    lastOutcome' = "ok",
  }

  action handshakeAccept = all {
    state == "handshaking",
    state' = "active",
    credits' = INITIAL_GRANT,
    delivered' = delivered,
    pongs' = pongs,
    lastOutcome' = "ok",
  }

  action handshakeReject = all {
    state == "handshaking",
    state' = "disconnected",
    credits' = 0,
    delivered' = delivered,
    pongs' = pongs,
    lastOutcome' = "rejected",
  }

  action ping = all {
    state == "active",
    state' = state,
    credits' = credits,
    delivered' = delivered,
    pongs' = pongs + 1,
    lastOutcome' = "ok",
  }

  action sendData = all {
    state == "active",
    state' = state,
    pongs' = pongs,
    if (credits > 0) all {
      credits' = credits - 1,
      delivered' = delivered + 1,
      lastOutcome' = "ok",
    } else all {
      credits' = credits,
      delivered' = delivered,
      lastOutcome' = "backpressure",
    },
  }

  action sendBurst(n: int): bool = all {
    state == "active",
    n > 0,
    credits >= n,
    state' = state,
    credits' = credits - n,
    delivered' = delivered + n,
    pongs' = pongs,
    lastOutcome' = "ok",
  }

  action grantCredits(n: int): bool = all {
    state == "active",
    n > 0,
    state' = state,
    credits' = if (credits + n > CAPACITY) CAPACITY else credits + n,
    delivered' = delivered,
    pongs' = pongs,
    lastOutcome' = "ok",
  }

  action closeLink = all {
    state.in(Set("connecting", "handshaking", "active")),
    state' = "reconnecting",
    credits' = 0,
    delivered' = delivered,
    pongs' = pongs,
    lastOutcome' = "closed",
  }

  action backoffElapsed = all {
    state == "reconnecting",
    state' = "connecting",
    credits' = credits,
    delivered' = delivered,
    pongs' = pongs,
    lastOutcome' = "ok",
  }

  action step = any {
    connect,
    openLink,
    handshakeAccept,
    handshakeReject,
    ping,
    sendData,
    sendBurst(4),
    grantCredits(2),
    grantCredits(8),
    closeLink,
    backoffElapsed,
  }

  val validState = state.in(Set(
    "disconnected", "connecting", "handshaking", "active", "reconnecting"
  ))
  val creditsBounded = credits >= 0 and credits <= CAPACITY
  val inactiveHasNoCredits = (state != "active") implies (credits == 0)
  val nonNegativeCounters = delivered >= 0 and pongs >= 0
  val validOutcome = lastOutcome.in(Set("ok", "backpressure", "closed", "rejected"))
  val invariant = validState and creditsBounded and inactiveHasNoCredits and nonNegativeCounters and validOutcome

  run fullLifecycleTest = init
    .then(connect)
    .then(openLink)
    .then(handshakeAccept)
    .then(ping)
    .then(sendData)
    .then(grantCredits(8))
    .then(closeLink)
    .then(backoffElapsed)
    .then(openLink)
    .then(handshakeAccept)

  run backpressureAndGrantTest = init
    .then(connect)
    .then(openLink)
    .then(handshakeAccept)
    .then(sendBurst(4))
    .then(sendBurst(4))
    .then(sendData)
    .then(grantCredits(2))
    .then(sendData)

  run handshakeRejectTest = init
    .then(connect)
    .then(openLink)
    .then(handshakeReject)
    .then(connect)

  run connectTest = init
    .then(connect)
}
