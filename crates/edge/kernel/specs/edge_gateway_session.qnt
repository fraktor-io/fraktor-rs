// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface

// Contract of `EdgeGatewaySession`: what a gateway does with one device's connection when the send
// queue or the credit runs out, when the device breaks the protocol, and when the connection ends,
// under `EdgeProfile::constrained`.
//
// This protocol is original to fraktor-rs. Apache Pekko v2.0.0 has no edge module, so there is no
// upstream case to cite.
//
// State-to-production mapping:
// - `state`        -> `EdgeGatewaySession::state()`
// - `connected`    -> `EdgeGatewaySession::is_connected()`, unless the connection has died
// - `credits`      -> `EdgeGatewaySession::credits().available()`
// - `queued`       -> `EdgeGatewaySession::queued_messages()`
// - `received`, `lastReceived`, `pongs` -> `Data` and `Pong` frames that the transport takes from the
//                     send queue of the link. Messages are numbered from 1
// - `delivered`    -> messages returned by `EdgeGatewaySession::exchange` and `close`
// - `dropped`      -> `EdgeTellOutcome::{QueuedAfterEviction, Dropped}` results of `tell`
// - `deadLettered` -> messages returned by `EdgeGatewaySession::stop`
// - `link`, `gateway`, `told`, `unread`, `mutant` are bookkeeping of the model.
//   `gateway.line` holds the numbers of the messages that are not yet written, oldest first: the
//   `sending` ones in the send queue, then the `held` ones that wait. The send queue also holds
//   `controls` control frames. `ahead` counts the messages before each of them, and `isPong` tells
//   the `Pong` frames from the others.
//
// Action-to-production mapping:
// - `connect`              -> `open` with a link whose first frame is a `Handshake`, then `exchange`
// - `openWithoutHandshake` -> `open` with a link whose first frame is a `Data` frame, then `exchange`
// - `tellSome`             -> `n` calls of `tell`
// - `tellOnAFailedLink`    -> `tell` while the link answers a frame with `IoFailure`
// - `pingSome`, `deviceTell`, `grantSome`, `repeatFrame`, `breakUnexpected`, `breakOversized` ->
//                             frames from the device, then `exchange`
// - `writeOne`, `writeAll` -> the transport takes frames, and wakes the host for an `exchange`
//                             once the queue is empty
// - `linkDies`             -> the transport ends, but the host has not been told yet
// - `closeLink`            -> `close`, once the host has been told
// - `stop`                 -> `stop`
//
// Model bounds and exclusions:
// - The device may grant credit for messages it has not received, which fills the message slots.
// - The link has separate slots for messages and for control frames, and refuses a frame with
//   `Backpressure` when they are taken or when the transport has ended.
// - Sockets, tasks, and the mailbox of a host are out of the model.
// - Handshakes and offline tells in detail are in `edge_gateway_proxy.qnt`.
module edge_gateway_session {
  pure val CAPACITY = 8
  pure val OFFLINE_CAPACITY = 8
  pure val MESSAGE_SLOTS = 8
  pure val CONTROL_SLOTS = 8
  // Enough for a full send queue and a full waiting queue.
  pure val SLOTS = 1.to(16)
  pure val EMPTY = SLOTS.mapBy(_ => 0)
  pure val NO_PONG = SLOTS.mapBy(_ => false)

  // Fixed slots, because a list makes the symbolic check several times slower.
  type Slots = int -> int

  type Gateway = {
    active: bool,
    credits: int,
    window: int,
    line: Slots,
    sending: int,
    held: int,
    controls: int,
    ahead: Slots,
    isPong: int -> bool,
    dropped: int,
    lost: int,
  }

  // Rule that this walk breaks, or "none". Only the `init` actions below choose it.
  var mutant: str
  var policy: str
  var link: str
  var gateway: Gateway
  var told: int
  var unread: int
  var state: str
  var connected: bool
  var credits: int
  var queued: int
  var received: int
  var lastReceived: int
  var pongs: int
  var delivered: int
  var dropped: int
  var deadLettered: int

  pure def min(a: int, b: int): int = if (a < b) a else b
  pure def max(a: int, b: int): int = if (a > b) a else b
  pure def at(slots: Slots, slot: int): int = if (SLOTS.contains(slot)) slots.get(slot) else 0
  pure def framesIn(g: Gateway): int = g.sending + g.controls

  pure def freeForMessages(g: Gateway, rule: str): int =
    if (rule == "sharesSlots") max(0, MESSAGE_SLOTS - framesIn(g))
    else if (rule == "sendsWithoutSlot") CAPACITY
    else MESSAGE_SLOTS - g.sending

  // Waiting messages take credit and slots, oldest first.
  //
  // Apalache copies the argument of a `def` to each place that uses it. A helper that takes the
  // result of another one therefore names it with a `val` first, or the check never ends.
  pure def flush(before: Gateway, open: bool, rule: str): Gateway = {
    val g = before
    val count = if (open) min(g.held, min(g.credits, freeForMessages(g, rule))) else 0
    { ...g, credits: g.credits - count, sending: g.sending + count, held: g.held - count }
  }

  // Control frames beyond the free slots are lost.
  pure def sendControls(before: Gateway, n: int, pong: bool): Gateway = {
    val g = before
    val count = min(n, CONTROL_SLOTS - g.controls)
    pure def isNew(slot: int): bool = slot > g.controls and slot <= g.controls + count
    {
      ...g,
      controls: g.controls + count,
      ahead: SLOTS.mapBy(slot => if (isNew(slot)) g.sending else g.ahead.get(slot)),
      isPong: SLOTS.mapBy(slot => if (isNew(slot)) pong else g.isPong.get(slot)),
    }
  }

  // The device gets its receive window back when a control frame fits.
  pure def restoreWindow(before: Gateway): Gateway = {
    val g = before
    if (g.active and g.window < CAPACITY and g.controls < CONTROL_SLOTS)
      { ...sendControls(g, 1, false), window: CAPACITY }
    else g
  }

  // End of each `exchange`.
  pure def settle(g: Gateway, rule: str): Gateway = restoreWindow(flush(g, true, rule))

  // The messages after `told` take credit and slots, if no older one waits. The queue keeps the
  // rest, or drops what it has no room for.
  pure def tellAll(before: Gateway, told: int, n: int, open: bool, oldestGoes: bool, rule: str): Gateway = {
    val g = before
    val sent = if (open and g.held == 0) min(n, min(g.credits, freeForMessages(g, rule))) else 0
    val capacity = if (rule == "queuesPastCapacity") 2 * OFFLINE_CAPACITY else OFFLINE_CAPACITY
    val refuses = g.active and rule == (if (g.credits > sent) "dropsWithoutSlot" else "dropsWithoutCredit")
    val excess = if (refuses) n - sent else max(0, g.held + n - sent - capacity)
    val gone = if (oldestGoes and not(refuses)) excess else 0
    {
      ...g,
      credits: g.credits - sent,
      line: withMessages(g, told, n - excess + gone, gone, sent, rule),
      sending: g.sending + sent,
      held: g.held + n - sent - excess,
      dropped: g.dropped + excess,
    }
  }

  // The line without the `gone` oldest messages that wait, and with the `count` messages after
  // `told`, of which `sent` are sent at once.
  pure def withMessages(g: Gateway, told: int, count: int, gone: int, sent: int, rule: str): Slots = {
    val kept = g.sending + g.held - gone
    val first = g.sending + sent
    SLOTS.mapBy(slot =>
      if (rule == "putsTheNewestFirst" and slot > first) {
        if (slot <= g.sending + count) told + count + first + 1 - slot else at(g.line, slot - count)
      } else if (slot <= kept) at(g.line, if (slot <= g.sending) slot else slot + gone)
      else if (slot <= kept + count) told + slot - kept
      else 0
    )
  }

  // The queue outlives the connection. Frames that the transport has not taken do not.
  pure def end(before: Gateway, rule: str): Gateway = {
    val g = before
    {
      ...loseFrames(g),
      active: false,
      credits: if (rule == "keepsCreditsOnClose") g.credits else 0,
      window: 0,
      held: if (rule == "forgetsTheQueue") 0 else g.held,
    }
  }

  pure def loseFrames(g: Gateway): Gateway = {
    ...g,
    line: SLOTS.mapBy(slot => at(g.line, slot + g.sending)),
    sending: 0,
    controls: 0,
    lost: g.lost + g.sending,
  }

  // The transport wakes the host once the send queue is empty.
  def afterWrite(written: Gateway): Gateway = {
    val rest = written
    if (framesIn(rest) > 0) rest
    else if (mutant == "forgetsToWakeUp") restoreWindow(rest)
    else settle(rest, mutant)
  }

  action become(result: Gateway, nextLink: str): bool = {
    val after = result
    all {
      gateway' = after,
      link' = nextLink,
      connected' = (nextLink == "open"),
      credits' = after.credits,
      queued' = after.held,
      dropped' = after.dropped,
      state' = if (after.active) "active" else if (gateway.active) "reconnecting" else state,
      mutant' = mutant,
      policy' = policy,
    }
  }

  action keepDevice = all {
    received' = received,
    lastReceived' = lastReceived,
    pongs' = pongs,
  }

  action keepRest = all {
    told' = told,
    unread' = unread,
    delivered' = delivered,
    deadLettered' = deadLettered,
  }

  action initWith(chosen: str, name: str): bool = all {
    mutant' = name,
    policy' = chosen,
    link' = "none",
    gateway' = {
      active: false,
      credits: 0,
      window: 0,
      line: EMPTY,
      sending: 0,
      held: 0,
      controls: 0,
      ahead: EMPTY,
      isPong: NO_PONG,
      dropped: 0,
      lost: 0,
    },
    told' = 0,
    unread' = 0,
    state' = "disconnected",
    connected' = false,
    credits' = 0,
    queued' = 0,
    received' = 0,
    lastReceived' = 0,
    pongs' = 0,
    delivered' = 0,
    dropped' = 0,
    deadLettered' = 0,
  }

  action initAs(name: str): bool = {
    nondet chosen = Set("dropNewest", "dropOldest").oneOf()
    initWith(chosen, name)
  }

  action init = initAs("none")

  // Each of these starts a walk that breaks one rule. The negative controls of the replay test show
  // that the implementation disagrees with it.
  action initSharesSlots = initAs("sharesSlots")
  action initDropsWithoutSlot = initAs("dropsWithoutSlot")
  action initDropsWithoutCredit = initAs("dropsWithoutCredit")
  action initEndsOnAFullQueue = initAs("endsOnAFullQueue")
  action initEndsOnARepeatedFrame = initAs("endsOnARepeatedFrame")
  action initSurvivesABrokenProtocol = initAs("survivesABrokenProtocol")
  action initForgetsTheQueue = initAs("forgetsTheQueue")
  action initLosesUnreadFrames = initAs("losesUnreadFrames")
  action initSendsWithoutSlot = initAs("sendsWithoutSlot")
  action initQueuesPastCapacity = initAs("queuesPastCapacity")
  action initPutsTheNewestFirst = initAs("putsTheNewestFirst")
  action initKeepsCreditsOnClose = initAs("keepsCreditsOnClose")
  action initForgetsToWakeUp = initAs("forgetsToWakeUp")
  action initKeepsAFailedLink = initAs("keepsAFailedLink")

  action connectWith(credit: int): bool = all {
    link == "none",
    become(
      settle(
        sendControls({ ...gateway, active: true, credits: credit, window: CAPACITY }, 1, false),
        mutant
      ),
      "open"
    ),
    keepDevice,
    keepRest,
  }

  action connect = {
    nondet credit = Set(0, CAPACITY).oneOf()
    connectWith(credit)
  }

  action openWithoutHandshake = all {
    link == "none",
    become(gateway, if (mutant == "survivesABrokenProtocol") "open" else "none"),
    keepDevice,
    keepRest,
  }

  action tell(n: int): bool = all {
    become(
      tellAll(flush(gateway, link == "open", mutant), told, n, link == "open", policy == "dropOldest", mutant),
      link
    ),
    told' = told + n,
    unread' = unread,
    delivered' = delivered,
    deadLettered' = deadLettered,
    keepDevice,
  }

  action tellSome = {
    nondet n = Set(1, 8).oneOf()
    tell(n)
  }

  // The link fails when the session tries to send. The message waits for the next connection.
  action tellOnAFailedLink = all {
    link == "open",
    gateway.active,
    gateway.credits > 0,
    if (mutant == "keepsAFailedLink") become({ ...gateway, dropped: gateway.dropped + 1 }, "open")
    else become(tellAll(end(gateway, mutant), told, 1, false, policy == "dropOldest", mutant), "none"),
    told' = told + 1,
    unread' = unread,
    delivered' = delivered,
    deadLettered' = deadLettered,
    keepDevice,
  }

  // A pong without a slot is lost, and the connection goes on.
  action ping(n: int): bool = {
    val overflows = gateway.controls + n > CONTROL_SLOTS
    all {
      link == "open",
      gateway.active,
      if (overflows and mutant == "endsOnAFullQueue") become(end(flush(gateway, true, mutant), mutant), "none")
      else become(settle(sendControls(gateway, n, true), mutant), "open"),
      keepDevice,
      keepRest,
    }
  }

  action pingSome = {
    nondet n = Set(1, 8).oneOf()
    ping(n)
  }

  // A message beyond the receive window is lost, and the connection goes on.
  action deviceTell = all {
    link == "open",
    gateway.active,
    become(settle({ ...gateway, window: if (gateway.window > 0) gateway.window - 1 else 0 }, mutant), "open"),
    delivered' = if (gateway.window > 0) delivered + 1 else delivered,
    told' = told,
    unread' = unread,
    deadLettered' = deadLettered,
    keepDevice,
  }

  action grant(n: int): bool = all {
    link == "open",
    gateway.active,
    become(settle({ ...gateway, credits: min(gateway.credits + n, CAPACITY) }, mutant), "open"),
    keepDevice,
    keepRest,
  }

  action grantSome = {
    nondet n = Set(2, CAPACITY).oneOf()
    grant(n)
  }

  // The device sends a frame whose number the session has accepted before.
  action repeatFrame = all {
    link == "open",
    gateway.active,
    if (mutant == "endsOnARepeatedFrame") become(end(flush(gateway, true, mutant), mutant), "none")
    else become(settle(gateway, mutant), "open"),
    keepDevice,
    keepRest,
  }

  // Each `exchange` sends the messages that wait before it reads, so a broken frame can still cost
  // those that have just found a slot.
  action breakProtocol = {
    val sent = flush(gateway, true, mutant)
    all {
      link == "open",
      gateway.active,
      if (mutant == "survivesABrokenProtocol") become(sent, "open") else become(end(sent, mutant), "none"),
      keepDevice,
      keepRest,
    }
  }

  // The device sends a frame that has no place in an active session.
  action breakUnexpected = breakProtocol

  // The device sends a frame above the size limit.
  action breakOversized = breakProtocol

  // The transport takes the oldest frame.
  action writeOne = {
    val control = gateway.controls > 0 and gateway.ahead.get(1) == 0
    all {
      link == "open",
      framesIn(gateway) > 0,
      if (control) become(
        afterWrite({
          ...gateway,
          controls: gateway.controls - 1,
          ahead: SLOTS.mapBy(slot => at(gateway.ahead, slot + 1)),
          isPong: SLOTS.mapBy(slot => slot < 16 and gateway.isPong.get(min(slot + 1, 16))),
        }),
        "open"
      ) else become(
        afterWrite({
          ...gateway,
          sending: gateway.sending - 1,
          line: SLOTS.mapBy(slot => at(gateway.line, slot + 1)),
          ahead: SLOTS.mapBy(slot => gateway.ahead.get(slot) - 1),
        }),
        "open"
      ),
      received' = if (control) received else received + 1,
      lastReceived' = if (control) lastReceived else gateway.line.get(1),
      pongs' = if (control and gateway.isPong.get(1)) pongs + 1 else pongs,
      keepRest,
    }
  }

  // The transport takes all frames.
  action writeAll = all {
    link == "open",
    framesIn(gateway) > 0,
    become(afterWrite({ ...loseFrames(gateway), lost: gateway.lost }), "open"),
    received' = received + gateway.sending,
    lastReceived' = if (gateway.sending > 0) at(gateway.line, gateway.sending) else lastReceived,
    pongs' = pongs + SLOTS.filter(slot => slot <= gateway.controls and gateway.isPong.get(slot)).size(),
    keepRest,
  }

  // The frames still to be sent are lost at once. A message from the device may still be unread.
  action linkDies = {
    nondet left = Set(0, 1).oneOf()
    all {
      link == "open",
      gateway.active,
      become(loseFrames(gateway), "dead"),
      unread' = left,
      told' = told,
      delivered' = delivered,
      deadLettered' = deadLettered,
      keepDevice,
    }
  }

  action closeLink = all {
    link == "dead",
    become(end(gateway, mutant), "none"),
    delivered' = delivered + (if (mutant == "losesUnreadFrames") 0 else min(unread, gateway.window)),
    unread' = 0,
    told' = told,
    deadLettered' = deadLettered,
    keepDevice,
  }

  action stop = all {
    become({ ...end(gateway, mutant), held: 0 }, "none"),
    deadLettered' = deadLettered + end(gateway, mutant).held,
    unread' = 0,
    told' = told,
    delivered' = delivered,
    keepDevice,
  }

  action step = any {
    connect,
    openWithoutHandshake,
    tellSome,
    tellOnAFailedLink,
    pingSome,
    deviceTell,
    grantSome,
    repeatFrame,
    breakUnexpected,
    breakOversized,
    writeOne,
    writeAll,
    linkDies,
    closeLink,
    stop,
  }

  val everyMessageAccountedOnce =
    told == received + gateway.sending + queued + dropped + gateway.lost + deadLettered
  val queueBounded = queued <= OFFLINE_CAPACITY
  val sendQueueBounded =
    gateway.sending <= MESSAGE_SLOTS and gateway.controls <= CONTROL_SLOTS
  val creditOnlyWhileActive = (state != "active") implies (credits == 0)
  // A message that waits although it has credit is sent at the next wake-up, which follows the last
  // frame of the send queue.
  val waitingMessageIsWokenUp =
    (link == "open" and queued > 0 and credits > 0) implies framesIn(gateway) > 0
  val messagesStayInOrder = SLOTS.forall(slot =>
    (slot <= gateway.sending + gateway.held) implies
      gateway.line.get(slot) > (if (slot > 1) gateway.line.get(slot - 1) else lastReceived)
  )
  val invariant = all {
    everyMessageAccountedOnce,
    queueBounded,
    sendQueueBounded,
    creditOnlyWhileActive,
    waitingMessageIsWokenUp,
    messagesStayInOrder,
  }

  run controlFramesLeaveRoomForMessagesTest = initWith("dropNewest", "none")
    .then(connectWith(8))
    .then(ping(8))
    .then(tell(8))
    .expect(queued == 0 and credits == 0)
    .then(writeAll)
    .expect(received == 8 and pongs == 7 and connected)

  run messagesWaitForASlotTest = initWith("dropNewest", "none")
    .then(connectWith(8))
    .then(tell(8))
    .then(grant(8))
    .then(tell(1))
    .expect(queued == 1 and credits == 8)
    .then(writeAll)
    .expect(queued == 0 and credits == 7 and received == 8)
    .then(writeAll)
    .expect(lastReceived == 9)

  run queueOutlivesTheConnectionTest = initWith("dropOldest", "none")
    .then(connectWith(0))
    .then(tell(1))
    .then(breakProtocol)
    .expect(state == "reconnecting" and queued == 1 and not(connected))
    .then(connectWith(8))
    .then(writeAll)
    .expect(lastReceived == 1)

  run brokenFrameCostsTheMessagesJustSentTest = initWith("dropNewest", "none")
    .then(connectWith(8))
    .then(tell(8))
    .then(grant(8))
    .then(tell(8))
    .expect(queued == 8 and credits == 8)
    .then(writeOne)
    .then(writeOne)
    .then(breakUnexpected)
    .expect(queued == 7 and gateway.lost == 8 and received == 1)

  run failedLinkKeepsTheMessageTest = initWith("dropNewest", "none")
    .then(connectWith(8))
    .then(tellOnAFailedLink)
    .expect(queued == 1 and dropped == 0 and state == "reconnecting" and not(connected))
    .then(connectWith(8))
    .then(writeAll)
    .expect(lastReceived == 1)

  run deadLinkKeepsMessagesTest = initWith("dropNewest", "none")
    .then(connectWith(8))
    .then(linkDies)
    .then(tell(1))
    .expect(queued == 1 and state == "active")
    .then(closeLink)
    .then(stop)
    .expect(deadLettered == 1 and state == "reconnecting")
}
