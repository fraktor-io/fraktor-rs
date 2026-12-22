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
//   `gateway.sending` is the send queue: a positive entry is a message, `PONG` a `Pong` frame, and
//   `CONTROL` any other control frame. It holds `messages`, `pongs`, and `others` of them.
//   `gateway.queue` holds the `held` messages that wait. Both start at slot 1 with the oldest entry.
//   `lastSent` is the last message that joined the send queue.
//
// Action-to-production mapping:
// - `connect`              -> `open` with a link whose first frame is a `Handshake`, then `exchange`
// - `openWithoutHandshake` -> `open` with a link whose first frame is a `Data` frame, then `exchange`
// - `tellSome`             -> `n` calls of `tell`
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
  pure val CONTROL = 0
  pure val PONG = -1
  // Enough for both kinds of slots, and for the mutants that take more.
  pure val SLOTS = 1.to(24)
  pure val EMPTY = SLOTS.mapBy(_ => CONTROL)

  // Fixed slots, because a list makes the symbolic check several times slower.
  type Frames = int -> int

  type Gateway = {
    active: bool,
    credits: int,
    window: int,
    queue: Frames,
    held: int,
    sending: Frames,
    messages: int,
    pongs: int,
    others: int,
    lastSent: int,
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
  pure def at(frames: Frames, slot: int): int = if (SLOTS.contains(slot)) frames.get(slot) else CONTROL
  pure def controlsIn(g: Gateway): int = g.pongs + g.others
  pure def framesIn(g: Gateway): int = g.messages + controlsIn(g)
  pure def withoutOldest(frames: Frames, gone: int): Frames = SLOTS.mapBy(slot => at(frames, slot + gone))

  pure def freeForMessages(g: Gateway, rule: str): int =
    if (rule == "sharesSlots") max(0, MESSAGE_SLOTS - framesIn(g))
    else if (rule == "sendsWithoutSlot") CAPACITY
    else MESSAGE_SLOTS - g.messages

  // Waiting messages take credit and slots, oldest first.
  pure def flush(g: Gateway, open: bool, rule: str): Gateway = {
    val count = if (open) min(g.held, min(g.credits, freeForMessages(g, rule))) else 0
    val used = framesIn(g)
    {
      ...g,
      credits: g.credits - count,
      queue: withoutOldest(g.queue, count),
      held: g.held - count,
      sending: SLOTS.mapBy(slot =>
        if (slot > used and slot <= used + count) at(g.queue, slot - used) else g.sending.get(slot)
      ),
      messages: g.messages + count,
      lastSent: if (count > 0) at(g.queue, count) else g.lastSent,
    }
  }

  // Pongs beyond the free slots are lost.
  pure def sendPongs(g: Gateway, n: int): Gateway = {
    val count = min(n, CONTROL_SLOTS - controlsIn(g))
    val used = framesIn(g)
    {
      ...g,
      sending: SLOTS.mapBy(slot => if (slot > used and slot <= used + count) PONG else g.sending.get(slot)),
      pongs: g.pongs + count,
    }
  }

  // The device gets its receive window back when a control frame fits.
  pure def restoreWindow(g: Gateway): Gateway =
    if (g.active and g.window < CAPACITY and controlsIn(g) < CONTROL_SLOTS)
      { ...g, sending: g.sending.set(framesIn(g) + 1, CONTROL), others: g.others + 1, window: CAPACITY }
    else g

  // End of each `exchange`.
  pure def settle(g: Gateway, rule: str): Gateway = restoreWindow(flush(g, true, rule))

  // The messages after `told` take credit and slots, if no older one waits. The queue keeps the
  // rest, or drops what it has no room for.
  pure def tellAll(g: Gateway, told: int, n: int, open: bool, oldestGoes: bool, rule: str): Gateway = {
    val count = if (open and g.held == 0) min(n, min(g.credits, freeForMessages(g, rule))) else 0
    val used = framesIn(g)
    val sent = {
      ...g,
      credits: g.credits - count,
      sending: SLOTS.mapBy(slot =>
        if (slot > used and slot <= used + count) told + slot - used else g.sending.get(slot)
      ),
      messages: g.messages + count,
      lastSent: if (count > 0) told + count else g.lastSent,
    }
    val left = n - count
    val capacity = if (rule == "queuesPastCapacity") 2 * OFFLINE_CAPACITY else OFFLINE_CAPACITY
    val excess = max(0, g.held + left - capacity)
    if (g.active and rule == (if (sent.credits > 0) "dropsWithoutSlot" else "dropsWithoutCredit"))
      { ...sent, dropped: g.dropped + left }
    else {
      ...sent,
      queue: enqueued(g, told + count, if (oldestGoes) left else left - excess, if (oldestGoes) excess else 0, rule),
      held: g.held + left - excess,
      dropped: g.dropped + excess,
    }
  }

  // The queue without its `gone` oldest messages, and with the `count` messages after `last`.
  pure def enqueued(g: Gateway, last: int, count: int, gone: int, rule: str): Frames = {
    val kept = g.held - gone
    SLOTS.mapBy(slot =>
      if (slot > kept + count) CONTROL
      else if (rule == "putsTheNewestFirst") {
        if (slot <= count) last + count + 1 - slot else at(g.queue, slot - count)
      } else if (slot <= kept) at(g.queue, slot + gone)
      else last + slot - kept
    )
  }

  // The queue outlives the connection. Frames that the transport has not taken do not.
  pure def end(g: Gateway, rule: str): Gateway = {
    ...loseFrames(g),
    active: false,
    credits: if (rule == "keepsCreditsOnClose") g.credits else 0,
    window: 0,
    queue: if (rule == "forgetsTheQueue") EMPTY else g.queue,
    held: if (rule == "forgetsTheQueue") 0 else g.held,
  }

  pure def loseFrames(g: Gateway): Gateway =
    { ...g, sending: EMPTY, messages: 0, pongs: 0, others: 0, lost: g.lost + g.messages }

  action become(after: Gateway, nextLink: str): bool = all {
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
      queue: EMPTY,
      held: 0,
      sending: EMPTY,
      messages: 0,
      pongs: 0,
      others: 0,
      lastSent: 0,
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

  action connectWith(credit: int): bool = all {
    link == "none",
    become(
      settle({ ...gateway, active: true, credits: credit, window: CAPACITY, others: 1 }, mutant),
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

  // A pong without a slot is lost, and the connection goes on.
  action ping(n: int): bool = {
    val overflows = controlsIn(gateway) + n > CONTROL_SLOTS
    all {
      link == "open",
      gateway.active,
      if (overflows and mutant == "endsOnAFullQueue") become(end(flush(gateway, true, mutant), mutant), "none")
      else become(settle(sendPongs(gateway, n), mutant), "open"),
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

  // The transport takes the oldest frame, or all of them.
  action write(whole: bool): bool = {
    val first = gateway.sending.get(1)
    val takesAll = whole or framesIn(gateway) == 1
    val messages = if (takesAll) gateway.messages else if (first > 0) 1 else 0
    val answers = if (takesAll) gateway.pongs else if (first == PONG) 1 else 0
    val rest = {
      ...gateway,
      sending: if (takesAll) EMPTY else withoutOldest(gateway.sending, 1),
      messages: gateway.messages - messages,
      pongs: gateway.pongs - answers,
      others: if (takesAll) 0 else if (first == CONTROL) gateway.others - 1 else gateway.others,
    }
    all {
      link == "open",
      framesIn(gateway) > 0,
      become(
        if (not(takesAll)) rest
        else if (mutant == "forgetsToWakeUp") restoreWindow(rest)
        else settle(rest, mutant),
        "open"
      ),
      received' = received + messages,
      lastReceived' = if (messages == 0) lastReceived else if (takesAll) gateway.lastSent else first,
      pongs' = pongs + answers,
      keepRest,
    }
  }

  action writeOne = write(false)
  action writeAll = write(true)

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
    become({ ...end(gateway, mutant), queue: EMPTY, held: 0 }, "none"),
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
    told == received + gateway.messages + queued + dropped + gateway.lost + deadLettered
  val queueBounded = queued <= OFFLINE_CAPACITY
  val sendQueueBounded =
    gateway.messages <= MESSAGE_SLOTS and controlsIn(gateway) <= CONTROL_SLOTS
  val creditOnlyWhileActive = (state != "active") implies (credits == 0)
  // A message that waits although it has credit is sent at the next wake-up, which follows the last
  // frame of the send queue.
  val waitingMessageIsWokenUp =
    (link == "open" and queued > 0 and credits > 0) implies framesIn(gateway) > 0
  // The newest number that is no longer in the send queue comes before all that are.
  val messagesStayInOrder = and {
    SLOTS.forall(older =>
      gateway.sending.get(older) > 0 implies and {
        gateway.sending.get(older) > lastReceived,
        gateway.sending.get(older) <= gateway.lastSent,
        SLOTS.forall(newer =>
          (newer > older and gateway.sending.get(newer) > 0)
            implies gateway.sending.get(newer) > gateway.sending.get(older)
        ),
      }
    ),
    SLOTS.forall(slot =>
      (slot <= gateway.held) implies
        gateway.queue.get(slot) > (if (slot > 1) gateway.queue.get(slot - 1) else gateway.lastSent)
    ),
  }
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

  run deadLinkKeepsMessagesTest = initWith("dropNewest", "none")
    .then(connectWith(8))
    .then(linkDies)
    .then(tell(1))
    .expect(queued == 1 and state == "active")
    .then(closeLink)
    .then(stop)
    .expect(deadLettered == 1 and state == "reconnecting")
}
