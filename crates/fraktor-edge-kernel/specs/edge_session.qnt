// SPDX-License-Identifier: Apache-2.0
// spec-kind: protocol

// Sans-IO edge session lifecycle and bounded credit flow-control contract
// for `EdgeClientBridge` and `EdgeGatewayProxy` under `EdgeProfile::constrained`.
module edge_session {
  pure val CAPACITY = 8
  pure val INITIAL_GRANT = 2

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
    .then(sendData)
    .then(sendData)
    .then(sendData)
    .then(grantCredits(2))
    .then(sendData)

  run handshakeRejectTest = init
    .then(connect)
    .then(openLink)
    .then(handshakeReject)
    .then(connect)
}
