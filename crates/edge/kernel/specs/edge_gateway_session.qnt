// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface

// Contract of `EdgeGatewaySession`: what a gateway does with one device's connection when the send
// queue or the credit runs out, when the device breaks the protocol, and when the connection ends,
// under `EdgeProfile::constrained`.
//
// This protocol is original to fraktor-rs. Apache Pekko v2.0.0 has no edge module: a search of its
// sources and documentation for edge devices, gateways, and IoT finds only a tutorial and the
// deprecated cluster client. The closest places, and what differs here on purpose:
//
// `actor/src/main/scala/org/apache/pekko/io/`
// - `TcpListener.scala:104-151` accepts connections whatever became of earlier ones, and so does the
//   host of this session. Pekko leaves the connections to the application. Here a new connection
//   replaces the earlier one, because both belong to the same device.
// - `TcpConnection.scala:102-106,241` closes a connection that nobody registers for in time
//   (`register-timeout`, `actor/src/main/resources/reference.conf:1024-1026`). Here a connection has
//   to greet in time.
// - `SelectionHandler.scala:367-386` and `TcpListener.scala:113-118` close a new connection once the
//   limit (`max-channels`) is reached. The Tokio host does so for the connections that wait to greet.
// - `TcpConnection.scala:125-148,326-330` finishes accepted writes after the peer has closed its
//   side, takes no new ones, and has no time limit. It no longer watches the handler then (328), so
//   a handler that stops does not cut the writes off. So does this session, until another connection
//   takes the place.
// - `TcpConnection.scala:350-353` ends the connection at once after an I/O error, and drops what was
//   still to be written. So do an error and a replacement here.
// - `TcpConnection.scala:60-67,404-413` resets any other connection when its handler stops, and all
//   of them when the actor system terminates. So does the Tokio host. A restart of the handler keeps the connection in Pekko, but not here yet (#2526).
// - `Tcp.scala:74-77` offers TCP keep-alive as an option. No check of a silent connection exists here
//   yet either.
//
// `actor-typed/src/main/scala/org/apache/pekko/actor/typed/delivery/internal/`
// - A consumer grants a window (`ConsumerControllerImpl.scala:379,509-510`,
//   `ProducerControllerImpl.scala:101`, `flow-control-window` in
//   `actor-typed/src/main/resources/reference.conf:98-113`). The credits here bound in the same way.
// - A new consumer replaces the earlier one, and gets the unconfirmed messages again
//   (`ProducerControllerImpl.scala:696-712`). Here nothing is sent twice, as with
//   `only-flow-control`, because no message is confirmed. Messages that the earlier connection has
//   not written are lost, and credit starts anew with each connection.
//
// `cluster-tools/src/main/scala/org/apache/pekko/cluster/client/ClusterClient.scala`
// - `buffer` and `sendBuffered` (530-547) keep messages while no receptionist is known, drop the
//   oldest one when the buffer is full, and send all of them at once on contact. `held` is such a
//   queue on the side of the cluster. It can also drop the newest one, waits for credit, and tells
//   the host which message it has dropped.
//
// These parts of the state have no counterpart in those places:
// - The receive window of the gateway (`window`): a device may send only what the gateway has room
//   for.
// - Slots of the send queue (`sending`, `controls`): the host of a slow device must not buffer
//   without a bound. Pekko allows one pending write for each connection instead
//   (`TcpConnection.scala:169-182`). Messages and control frames have separate slots, so neither
//   blocks the other.
//
// State-to-production mapping:
// - `state`        -> `EdgeGatewaySession::state()`
// - `connected`    -> `EdgeGatewaySession::is_connected()`, unless the connection has died
// - `credits`      -> `EdgeGatewaySession::credits().available()`
// - `queued`       -> `EdgeGatewaySession::queued_messages()`
// - `received`, `lastReceived`, `pongs` -> `Data` and `Pong` frames that the transport takes from the
//                     send queue of the link. Messages are numbered from 1
// - `delivered`    -> messages returned by `EdgeGatewaySession::exchange` and `open`
// - `replaced`     -> links that `EdgeGatewaySession::open` has closed in favor of a new one
// - `dropped`      -> `EdgeTellOutcome::{QueuedAfterEviction, Dropped}` results of `tell`
// - `deadLettered` -> messages returned by `EdgeGatewaySession::stop`
// - `link`, `gateway`, `told`, `unread`, `oldOpen`, `mutant` are bookkeeping of the model.
//   `gateway.line` holds the numbers of the messages that are not yet written, oldest first: the
//   `sending` ones in the send queue, then the `held` ones that wait. The send queue also holds
//   `controls` control frames. `ahead` counts the messages before each of them, and `isPong` tells
//   the `Pong` frames from the others.
//
//   `oldOpen` tells that a replaced connection has not ended yet.
//   `link` is "none", "open", "dead" (the host has not been told yet), "finishing" (the device has
//   ended its sending side, and frames wait to be written), or "released" (the same after the host has
//   stopped, so no other connection can take its place).
// - `finishing`    -> a transport still writes for a link that is "finishing" or "released"
//
// What happens when a device comes back while its earlier connection is still open:
// - Messages in the receive queue of the earlier connection are delivered, however many they are.
//   Bytes that the transport has not read yet are lost, and so is a frame that is not complete.
// - Frames that the earlier connection had yet to write are lost, as at the end of any connection.
// - A connection that is still finishing its writes ends as well, so only one connection writes.
// - Messages that wait are sent over the new connection only, which starts with all its slots free.
// - The end of the earlier connection, however late, changes nothing.
//
// What happens when a device ends its sending side, or its connection breaks, before the host has
// looked at its handshake (`leaveAtOnce`):
// - Messages that arrived before the end are delivered, as `Received` reaches the handler before
//   `PeerClosed` in Pekko (`TcpConnection.scala:259-303`).
// - The link takes no frame any more. So the acknowledgement is lost, and messages that wait stay for
//   the next connection.
//
// Action-to-production mapping:
// - `connect`              -> `open` with a link whose first frame is a `Handshake`
// - `connectAgain`         -> the same while the session holds another link
// - `openWithoutHandshake` -> `open` with a link whose first frame is a `Data` frame
// - `oldLinkEnds`          -> the transport of a replaced link ends, then `exchange`
// - `tellSome`             -> `n` calls of `tell`
// - `tellOnAFailedLink`    -> `tell` while the link answers a frame with `IoFailure`
// - `pingSome`, `deviceTell`, `grantSome`, `repeatFrame`, `breakUnexpected`, `breakOversized` ->
//                             frames from the device, then `exchange`
// - `writeOne`, `writeAll` -> the transport takes frames, and wakes the host for an `exchange`
//                             once the queue is empty
// - `linkDies`             -> the transport ends, but the host has not been told yet
// - `closeLink`            -> `exchange`, once the host has been told
// - `deviceEndsItsSide`    -> the link hands over what had arrived and reports `Closed`, but its
//                             transport still writes what the link has accepted. Without such
//                             frames, this is `linkDies` and `closeLink`
// - `leaveAtOnce`          -> `open` with a link that has already ended after a `Handshake` and
//                             perhaps a `Data` frame, then `exchange`
// - `stop`                 -> `stop`. A link that is "finishing" still writes its frames
//
// Model bounds and exclusions:
// - The device may grant credit for messages it has not received, which fills the message slots.
// - The link has separate slots for messages and for control frames, and refuses a frame with
//   `Backpressure` when they are taken or when the transport has ended.
// - Sockets, tasks, and the mailbox of a host are out of the model, and so are the connections that
//   wait to greet. `EdgeProfile::admits_connection` bounds those, which is proved in Lean.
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
  var oldOpen: bool
  var replaced: int
  var state: str
  var connected: bool
  var finishing: bool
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
      finishing' = Set("finishing", "released").contains(nextLink),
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

  action keepOld = all {
    oldOpen' = oldOpen,
    replaced' = replaced,
  }

  action keepRest = all {
    keepOld,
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
    oldOpen' = false,
    replaced' = 0,
    state' = "disconnected",
    connected' = false,
    finishing' = false,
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
  action initWaitsForTheOldLink = initAs("waitsForTheOldLink")
  action initSendsOverTheOldLink = initAs("sendsOverTheOldLink")
  action initEndsWithTheOldLink = initAs("endsWithTheOldLink")
  action initEndsForAStranger = initAs("endsForAStranger")
  action initAddsUpCredits = initAs("addsUpCredits")
  action initLeavesFramesBeyondTheTurn = initAs("leavesFramesBeyondTheTurn")
  action initCutsOffTheRest = initAs("cutsOffTheRest")
  action initFinishesBesideTheNewLink = initAs("finishesBesideTheNewLink")
  action initNeedsTheAcknowledgement = initAs("needsTheAcknowledgement")
  action initStopCutsOffTheRest = initAs("stopCutsOffTheRest")

  pure def accept(g: Gateway, credit: int, rule: str): Gateway =
    settle(sendControls({ ...g, active: true, credits: credit, window: CAPACITY }, 1, false), rule)

  action connectWith(credit: int): bool = all {
    link == "none",
    become(accept(gateway, credit, mutant), "open"),
    keepDevice,
    keepRest,
  }

  action connect = {
    nondet credit = Set(0, CAPACITY).oneOf()
    connectWith(credit)
  }

  // The device comes back. `arrived` messages of its earlier connection are not handled yet.
  action connectAgainWith(credit: int, arrived: int): bool = {
    val old = if (mutant == "sendsOverTheOldLink") flush(gateway, true, mutant) else gateway
    val offered = if (mutant == "addsUpCredits") min(gateway.credits + credit, CAPACITY) else credit
    val waits = link == "open" and mutant == "waitsForTheOldLink"
    val handled = if (mutant == "leavesFramesBeyondTheTurn") min(arrived, 1) else arrived
    val delivers = if (mutant == "losesUnreadFrames") 0 else min(handled, gateway.window)
    val replaces = link == "open" or (link == "finishing" and mutant != "finishesBesideTheNewLink")
    all {
      Set("open", "dead", "finishing").contains(link),
      if (waits) become(gateway, link) else become(accept(end(old, mutant), offered, mutant), "open"),
      delivered' = if (waits) delivered else delivered + delivers,
      unread' = if (waits) unread else 0,
      oldOpen' = if (waits) oldOpen else link == "open",
      replaced' = if (replaces and not(waits)) replaced + 1 else replaced,
      told' = told,
      deadLettered' = deadLettered,
      keepDevice,
    }
  }

  action connectAgain = {
    nondet credit = Set(0, CAPACITY).oneOf()
    nondet left = Set(0, 1, 8).oneOf()
    connectAgainWith(credit, if (link == "dead") unread else if (link == "open") left else 0)
  }

  // The device greets, may send a message, and ends its sending side before the host looks.
  action leaveWith(left: int): bool = {
    val refused = mutant == "needsTheAcknowledgement"
    all {
      link == "none",
      gateway' = gateway,
      link' = "none",
      connected' = false,
      finishing' = false,
      credits' = credits,
      queued' = queued,
      dropped' = dropped,
      state' = if (refused) state else "reconnecting",
      mutant' = mutant,
      policy' = policy,
      delivered' = if (refused or mutant == "losesUnreadFrames") delivered else delivered + left,
      told' = told,
      unread' = unread,
      deadLettered' = deadLettered,
      keepOld,
      keepDevice,
    }
  }

  action leaveAtOnce = {
    nondet left = Set(0, 1).oneOf()
    leaveWith(left)
  }

  // The current connection, if any, goes on.
  action openWithoutHandshake = all {
    if (link == "none") become(gateway, if (mutant == "survivesABrokenProtocol") "open" else "none")
    else if (link == "open" and mutant == "endsForAStranger") become(end(gateway, mutant), "none")
    else become(gateway, link),
    keepDevice,
    keepRest,
  }

  // The transport of a replaced link ends later than the new link has opened.
  action oldLinkEnds = all {
    oldOpen,
    link == "open",
    gateway.active,
    if (mutant == "endsWithTheOldLink") become(end(gateway, mutant), "none")
    else become(settle(gateway, mutant), "open"),
    oldOpen' = false,
    replaced' = replaced,
    told' = told,
    unread' = unread,
    delivered' = delivered,
    deadLettered' = deadLettered,
    keepDevice,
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
    keepOld,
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
    keepOld,
    keepDevice,
  }

  // A pong without a slot is lost, and the connection goes on.
  action ping(n: int): bool = {
    val overflows = gateway.controls + n > CONTROL_SLOTS
    val sent = flush(gateway, true, mutant)
    all {
      link == "open",
      gateway.active,
      if (overflows and mutant == "endsOnAFullQueue") become(end(sent, mutant), "none")
      else become(settle(sendControls(sent, n, true), mutant), "open"),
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
    keepOld,
    keepDevice,
  }

  // Messages that wait take the credit that is left before the new credit counts.
  action grant(n: int): bool = {
    val sent = flush(gateway, true, mutant)
    all {
      link == "open",
      gateway.active,
      become(settle({ ...sent, credits: min(sent.credits + n, CAPACITY) }, mutant), "open"),
      keepDevice,
      keepRest,
    }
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

  // A finishing or released link has no session any more, so nothing follows the last frame.
  action wrote(written: Gateway): bool = {
    val rest = written
    if (link == "open") become(afterWrite(rest), "open")
    else become(rest, if (framesIn(rest) > 0) link else "none")
  }

  // The transport takes the oldest frame.
  action writeOne = {
    val control = gateway.controls > 0 and gateway.ahead.get(1) == 0
    all {
      Set("open", "finishing", "released").contains(link),
      framesIn(gateway) > 0,
      if (control) wrote({
        ...gateway,
        controls: gateway.controls - 1,
        ahead: SLOTS.mapBy(slot => at(gateway.ahead, slot + 1)),
        isPong: SLOTS.mapBy(slot => slot < 16 and gateway.isPong.get(min(slot + 1, 16))),
      }) else wrote({
        ...gateway,
        sending: gateway.sending - 1,
        line: SLOTS.mapBy(slot => at(gateway.line, slot + 1)),
        ahead: SLOTS.mapBy(slot => gateway.ahead.get(slot) - 1),
      }),
      received' = if (control) received else received + 1,
      lastReceived' = if (control) lastReceived else gateway.line.get(1),
      pongs' = if (control and gateway.isPong.get(1)) pongs + 1 else pongs,
      keepRest,
    }
  }

  // The transport takes all frames.
  action writeAll = all {
    Set("open", "finishing", "released").contains(link),
    framesIn(gateway) > 0,
    wrote({ ...loseFrames(gateway), lost: gateway.lost }),
    received' = received + gateway.sending,
    lastReceived' = if (gateway.sending > 0) at(gateway.line, gateway.sending) else lastReceived,
    pongs' = pongs + SLOTS.filter(slot => slot <= gateway.controls and gateway.isPong.get(slot)).size(),
    keepRest,
  }

  // The device ends its sending side, and may have sent a message before. The frames that the link
  // has accepted are still written, until another connection takes its place.
  action endSide(left: int): bool = {
    val ended = end(gateway, mutant)
    all {
      link == "open",
      gateway.active,
      // Without such frames, this is `linkDies` and `closeLink`.
      framesIn(gateway) > 0,
      if (mutant != "cutsOffTheRest") become({
        ...ended,
        line: gateway.line,
        sending: gateway.sending,
        controls: gateway.controls,
        lost: gateway.lost,
      }, "finishing") else become(ended, "none"),
      delivered' = delivered + (if (mutant == "losesUnreadFrames") 0 else min(left, gateway.window)),
      unread' = unread,
      told' = told,
      deadLettered' = deadLettered,
      keepOld,
      keepDevice,
    }
  }

  action deviceEndsItsSide = {
    nondet left = Set(0, 1).oneOf()
    endSide(left)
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
      keepOld,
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
    keepOld,
    keepDevice,
  }

  action stop = all {
    if (finishing and mutant != "stopCutsOffTheRest") become({ ...gateway, held: 0 }, "released")
    else become({ ...end(gateway, mutant), held: 0 }, "none"),
    deadLettered' = deadLettered + end(gateway, mutant).held,
    unread' = 0,
    told' = told,
    delivered' = delivered,
    keepOld,
    keepDevice,
  }

  action step = any {
    connect,
    connectAgain,
    oldLinkEnds,
    openWithoutHandshake,
    leaveAtOnce,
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
    deviceEndsItsSide,
    closeLink,
    stop,
  }

  // Steps that soon fill the message slots while credit is left. Few walks of `step` do.
  action queueStep = any {
    connect,
    tellSome,
    grantSome,
    writeOne,
    writeAll,
  }

  // Few enough that the pongs always find a slot.
  action pingFew = {
    nondet n = Set(1, 4).oneOf()
    ping(n)
  }

  // The host has handled every frame of the earlier connection.
  action connectOverTheOld = {
    nondet credit = Set(0, CAPACITY).oneOf()
    connectAgainWith(credit, 0)
  }

  // Steps for a replay over real sockets. Nothing can hold their transport back, so it writes every
  // frame before anything else happens, and no slot is ever missing. `oldLinkEnds` is left out: the
  // replay sees the old socket end within `connectOverTheOld`, and cannot make it end later.
  action socketStep = any {
    writeAll,
    closeLink,
    all {
      framesIn(gateway) == 0,
      link != "dead",
      any {
        connect,
        connectOverTheOld,
        openWithoutHandshake,
        leaveAtOnce,
        tellSome,
        pingFew,
        deviceTell,
        grantSome,
        repeatFrame,
        breakUnexpected,
        breakOversized,
        linkDies,
        stop,
      },
    },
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

  run deviceComesBackBeforeTheOldLinkEndsTest = initWith("dropNewest", "none")
    .then(connectWith(8))
    .then(tell(8))
    .then(tell(1))
    .expect(queued == 1 and gateway.sending == 8)
    .then(connectAgainWith(8, 1))
    .expect(connected and replaced == 1 and delivered == 1 and queued == 0 and credits == 7)
    .then(oldLinkEnds)
    .expect(connected and state == "active")
    .then(writeAll)
    .expect(received == 1 and lastReceived == 9 and gateway.lost == 8)

  run deviceThatEndsItsSideGetsTheRestTest = initWith("dropNewest", "none")
    .then(connectWith(8))
    .then(tell(8))
    .then(endSide(1))
    .expect(not(connected) and delivered == 1 and gateway.sending == 8)
    .then(tell(1))
    .expect(queued == 1)
    .then(writeAll)
    .expect(received == 8 and link == "none" and queued == 1)

  run stoppingLetsTheRestBeWrittenTest = initWith("dropNewest", "none")
    .then(connectWith(8))
    .then(tell(8))
    .then(endSide(0))
    .then(tell(1))
    .then(stop)
    .expect(deadLettered == 1 and finishing and gateway.lost == 0)
    .then(writeOne)
    .then(writeAll)
    .expect(received == 8 and not(finishing) and link == "none")

  run anotherConnectionEndsTheRestTest = initWith("dropNewest", "none")
    .then(connectWith(8))
    .then(tell(8))
    .then(endSide(0))
    .then(writeOne)
    .then(writeOne)
    .then(tell(1))
    .then(connectAgainWith(8, 0))
    .expect(connected and replaced == 1 and gateway.lost == 7)
    .then(writeAll)
    .expect(received == 2 and lastReceived == 9)

  run aStrangerDoesNotEndTheLinkTest = initWith("dropNewest", "none")
    .then(connectWith(8))
    .then(openWithoutHandshake)
    .expect(connected and state == "active" and credits == 8)

  run deviceThatLeavesAtOnceIsHeardTest = initWith("dropNewest", "none")
    .then(tell(1))
    .then(leaveWith(1))
    .expect(delivered == 1 and queued == 1 and state == "reconnecting" and not(connected))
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
