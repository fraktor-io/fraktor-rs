// SPDX-License-Identifier: Apache-2.0
// spec-kind: impl
// spec-version: 0.2.0
//
// `EdgeDevice` and `EdgeHub` of the `edge_gateway_lifecycle` example. A display connects to the hub, loses
// its connection, and comes back. A sensor, which is always connected, sends it messages in batches of
// three. The second message of each batch is a stray that no device gets.
//
// Pekko: no counterpart.
//
// Actions and what the replay calls:
// - `connect`, `reconnectEarly`, `deadline` -> `EdgeDevice::connect`, and `EdgeDevice::reconnect` before
//   and at the deadline
// - `accept`, `forward`, `stop` -> the functions of `EdgeHub`. The sensor then takes what it got.
// - `poll`, `loseLink`, `tellSensor` -> `EdgeDevice::poll`, `EdgeDevice::lose_link`, `EdgeDevice::tell`
// - `sendBatch` -> the sensor tells the display, a stray, and the display again
// - `dropOffer` -> the gateway's end of a new link ends before the hub has accepted it
//
// Left out: full queues and used up credits, which the bounds below never reach, the end of the sensor's
// connection, and a hub that accepts a link after the display has given it up.
module edge_gateway_lifecycle_example_impl {
  import edge_gateway_lifecycle_example_rules as contract from "../boundary/edge_gateway_lifecycle_example_rules"

  // fraktor-added: bound of the batches in one run.
  pure val MAX_BATCHES = 2

  // fraktor-added: bound of the messages from the display in one run.
  pure val MAX_REPLIES = 2

  // fraktor-added: the link of the display. `Offered` waits for the hub, `Answered` is accepted by it, and
  // `Ended` has been ended by the other side, which the display has yet to notice.
  type Link = NoLink | Offered | Answered | Ended

  // fraktor-added: why no device gets a stray. Its target is not registered, or cannot take its size.
  type Stray = Unregistered | Oversized

  // fraktor-added: `toDisplay` and `toHub` count the messages on the link, `taken` the ones that the
  // display has read but `poll` has not returned, `unread` the batches that the hub has yet to read, and
  // `dead` its dead letters.
  type State = {
    link: Link,
    toDisplay: int,
    toHub: int,
    taken: int,
    unread: int,
    dead: int,
    batches: int,
    replies: int,
    seen: contract::Contract,
  }

  // fraktor-added: the one state variable.
  var state: State

  // fraktor-added: no connection and no message yet.
  pure val initial: State = {
    link: NoLink,
    toDisplay: 0,
    toHub: 0,
    taken: 0,
    unread: 0,
    dead: 0,
    batches: 0,
    replies: 0,
    seen: contract::initial,
  }

  // fraktor-added: the display dials.
  pure def dialed(s: State): State =
    { ...s, link: Offered, seen: contract::enters(s.seen, contract::Handshaking, true) }

  // fraktor-added: the display has no connection any more, but has read what had arrived.
  pure def parted(s: State): State = {
    ...s,
    link: NoLink,
    taken: s.taken + s.toDisplay,
    toDisplay: 0,
    seen: contract::enters(s.seen, contract::Reconnecting, true),
  }

  // fraktor-added: the display reads what has arrived. The answer to its handshake lets it send what waits.
  pure def received(s: State): State = match s.link {
    | Answered => {
        ...s,
        taken: s.taken + s.toDisplay,
        toDisplay: 0,
        toHub: s.toHub + s.seen.inDevice,
        seen: contract::enters({ ...s.seen, inDevice: 0 }, contract::Active, false),
      }
    | Ended => parted(s)
    | NoLink => { ...s, seen: contract::rests(s.seen) }
    | Offered => { ...s, seen: contract::rests(s.seen) }
  }

  // fraktor-added: the display returns what it has read.
  pure def returned(s: State): State =
    { ...s, taken: 0, seen: { ...s.seen, atDisplay: s.seen.atDisplay + s.taken } }

  // fraktor-added: what has arrived counts before the deadline does.
  pure def expired(s: State): State =
    if (s.seen.device == contract::Reconnecting) dialed(s)
    else if (s.link == Offered) parted(s)
    else received(s)

  // fraktor-added: the hub notices that the display has left before it forwards anything to it.
  pure def forwarded(s: State): State = {
    val live = s.seen.hub == contract::Active and s.link == Answered
    val messages = 2 * s.unread
    {
      ...s,
      toHub: 0,
      toDisplay: if (live) s.toDisplay + messages else s.toDisplay,
      unread: 0,
      dead: s.dead + s.unread,
      seen: {
        ...contract::rests(s.seen),
        hub: if (s.seen.hub == contract::Active and not(live)) contract::Reconnecting else s.seen.hub,
        inHub: if (live) s.seen.inHub else s.seen.inHub + messages,
        atSensor: s.seen.atSensor + s.toHub,
      },
    }
  }

  // fraktor-added: the hub reads what the last link still holds, and sends what waits over the new one.
  pure def accepted(s: State): State = {
    ...s,
    link: Answered,
    toDisplay: s.seen.inHub,
    toHub: 0,
    seen: {
      ...contract::rests(s.seen),
      hub: contract::Active,
      inHub: 0,
      atSensor: s.seen.atSensor + s.toHub,
    },
  }

  // fraktor-added: the hub ends its links, and returns every message that it holds.
  pure def stopped(s: State): State = {
    ...s,
    link: if (s.link == Answered) Ended else s.link,
    toHub: 0,
    unread: 0,
    dead: 0,
    seen: {
      ...contract::rests(s.seen),
      hub: contract::Stopped,
      inHub: 0,
      undelivered: s.dead + 3 * s.unread + s.toHub + s.seen.inHub,
    },
  }

  // fraktor-added: the display tells the sensor something. An ended link refuses it until the display has
  // noticed the end.
  pure def replied(s: State): State = {
    val rested = contract::rests(s.seen)
    if (s.seen.device != contract::Active)
      { ...s, replies: s.replies + 1, seen: { ...rested, inDevice: s.seen.inDevice + 1, told: s.seen.told + 1 } }
    else if (s.link == Answered)
      { ...s, replies: s.replies + 1, toHub: s.toHub + 1, seen: { ...rested, told: s.seen.told + 1 } }
    else { ...s, seen: rested }
  }

  // fraktor-added: start of every walk.
  action init: bool = state' = initial

  // fraktor-added: the first dial.
  action connect: bool = all {
    state.seen.device == contract::Disconnected,
    state' = dialed(state),
  }

  // fraktor-added: the hub takes the new link, whether it has noticed the end of the last one or not.
  action accept: bool = all {
    state.link == Offered,
    state.seen.hub != contract::Stopped,
    state' = accepted(state),
  }

  // fraktor-added: the new link ends before the hub has seen it.
  action dropOffer: bool = all {
    state.link == Offered,
    state' = { ...state, link: Ended, seen: contract::rests(state.seen) },
  }

  // fraktor-added: the display polls, connected or not.
  action poll: bool = state' = returned(received(state))

  // fraktor-added: a call before the deadline reads what has arrived, and dials nothing.
  action reconnectEarly: bool = all {
    state.seen.device != contract::Disconnected,
    state' = received(state),
  }

  // fraktor-added: a call at the deadline.
  action deadline: bool = all {
    state.seen.device != contract::Disconnected,
    state' = expired(state),
  }

  // fraktor-added: the display leaves radio range.
  action loseLink: bool = all {
    state.link != NoLink,
    state' = parted(state),
  }

  // fraktor-added: the display sends one message.
  action tellSensor: bool = all {
    state.replies < MAX_REPLIES,
    state' = replied(state),
  }

  // fraktor-added: the sensor sends three messages.
  action sendBatch: bool = {
    nondet stray = Set(Unregistered, Oversized).oneOf()
    all {
      state.batches < MAX_BATCHES,
      state.seen.hub != contract::Stopped,
      state' = {
        ...state,
        batches: state.batches + 1,
        unread: state.unread + 1,
        seen: { ...contract::rests(state.seen), told: state.seen.told + 3 },
      },
    }
  }

  // fraktor-added: the hub forwards all that has arrived.
  action forward: bool = all {
    state.seen.hub != contract::Stopped,
    state' = forwarded(state),
  }

  // fraktor-added: the hub ends.
  action stop: bool = all {
    state.seen.hub != contract::Stopped,
    state' = stopped(state),
  }

  // fraktor-added: next-state relation of the model.
  action step: bool = any {
    connect,
    accept,
    dropOffer,
    poll,
    reconnectEarly,
    deadline,
    loseLink,
    tellSensor,
    sendBatch,
    forward,
    stop,
  }

  // fraktor-added: the part of `step` in which messages meet the end of a link. Walks of `step` seldom
  // lose a link that still holds messages.
  action comeAndGoStep: bool = any { connect, accept, sendBatch, forward, loseLink, deadline, poll }

  // fraktor-added: negative control, a deadline that gives up a handshake whose answer has arrived.
  action mutantDeadlineIgnoresAnswer: bool = all {
    state.seen.device == contract::Handshaking,
    state.link == Answered,
    state' = { ...state, link: NoLink, toDisplay: 0, seen: contract::enters(state.seen, contract::Reconnecting, true) },
  }

  // fraktor-added: next-state relation with `mutantDeadlineIgnoresAnswer`.
  action mutantDeadlineIgnoresAnswerStep: bool =
    any { connect, sendBatch, forward, accept, mutantDeadlineIgnoresAnswer }

  // fraktor-added: negative control, a poll that reports the end of a connection again.
  action mutantPollReportsEndAgain: bool = all {
    state.seen.device == contract::Reconnecting,
    state' = { ...state, seen: contract::enters(state.seen, contract::Reconnecting, true) },
  }

  // fraktor-added: next-state relation with `mutantPollReportsEndAgain`.
  action mutantPollReportsEndAgainStep: bool =
    any { connect, accept, dropOffer, poll, loseLink, mutantPollReportsEndAgain }

  // fraktor-added: negative control, a hub that forwards nothing after a stray.
  action mutantForwardStopsAtStray: bool = all {
    state.unread == 1,
    state.batches == 1,
    state.seen.hub == contract::Disconnected,
    state' = {
      ...state,
      unread: 0,
      dead: state.dead + 1,
      seen: { ...contract::rests(state.seen), inHub: state.seen.inHub + 1 },
    },
  }

  // fraktor-added: next-state relation with `mutantForwardStopsAtStray`.
  action mutantForwardStopsAtStrayStep: bool = any { connect, sendBatch, mutantForwardStopsAtStray }

  // fraktor-added: negative control, a hub that stops without reading what has arrived.
  action mutantStopForgetsUnread: bool = all {
    state.unread == 1,
    state.batches == 1,
    state' = {
      ...state,
      link: if (state.link == Answered) Ended else state.link,
      unread: 0,
      seen: { ...contract::rests(state.seen), hub: contract::Stopped },
    },
  }

  // fraktor-added: next-state relation with `mutantStopForgetsUnread`.
  action mutantStopForgetsUnreadStep: bool = any { connect, accept, sendBatch, mutantStopForgetsUnread }

  // fraktor-added: negative control, a display that forgets what had arrived when it loses its link. The
  // step also polls, which shows the loss.
  action mutantLoseLinkForgetsArrived: bool = all {
    state.link == Answered,
    state.toDisplay == 2,
    state.batches == 1,
    state' = { ...state, link: NoLink, toDisplay: 0, seen: contract::enters(state.seen, contract::Reconnecting, true) },
  }

  // fraktor-added: next-state relation with `mutantLoseLinkForgetsArrived`.
  action mutantLoseLinkForgetsArrivedStep: bool =
    any { connect, accept, sendBatch, forward, mutantLoseLinkForgetsArrived }

  // fraktor-added: negative control, a hub that does not send what waits when the display comes back.
  action mutantAcceptKeepsQueue: bool = all {
    state.link == Offered,
    state.batches == 1,
    state.seen.inHub == 2,
    state' = { ...state, link: Answered, seen: { ...contract::rests(state.seen), hub: contract::Active } },
  }

  // fraktor-added: next-state relation with `mutantAcceptKeepsQueue`.
  action mutantAcceptKeepsQueueStep: bool = any { connect, sendBatch, forward, mutantAcceptKeepsQueue }

  // fraktor-added: negative control, a display that keeps what waits when its handshake is answered.
  action mutantAnswerKeepsQueue: bool = all {
    state.seen.device == contract::Handshaking,
    state.link == Answered,
    state.seen.inDevice == 1,
    state' = { ...state, seen: contract::enters(state.seen, contract::Active, false) },
  }

  // fraktor-added: next-state relation with `mutantAnswerKeepsQueue`.
  action mutantAnswerKeepsQueueStep: bool = any { connect, accept, tellSensor, mutantAnswerKeepsQueue }

  // fraktor-added: messages that a user does not see yet.
  val onTheWay: int = state.toDisplay + state.toHub + state.taken + 3 * state.unread + state.dead

  // fraktor-added: the phase of the display fits its link.
  val phaseFitsLink: bool = match state.seen.device {
    | Disconnected => state.link == NoLink
    | Handshaking => state.link != NoLink
    | Active => state.link == Answered or state.link == Ended
    | Reconnecting => state.link == NoLink
    | Stopped => false
  }

  // fraktor-added: no message waits on one end of an active session, or on a link that has gone.
  val nothingWaitsInVain: bool = and {
    state.link == Answered implies state.seen.hub == contract::Active and state.seen.inHub == 0,
    state.seen.device == contract::Active implies state.seen.inDevice == 0,
    state.toDisplay > 0 implies state.link == Answered or state.link == Ended,
    state.seen.hub == contract::Stopped implies state.toHub + state.unread + state.dead + state.seen.inHub == 0,
  }

  // fraktor-added: entry point for bounded verification.
  val invariant: bool = and {
    contract::contractHolds(state.seen, onTheWay),
    phaseFitsLink,
    nothingWaitsInVain,
  }

  // fraktor-added: messages wait on both ends while the display is away, and arrive when it is back.
  run displayComesBackTest = init
    .then(connect).then(accept).then(poll).expect(state.seen.device == contract::Active and invariant)
    .then(loseLink).then(tellSensor).then(sendBatch).then(forward)
    .expect(state.seen.inDevice == 1 and state.seen.inHub == 2 and invariant)
    .expect(state.seen.hub == contract::Reconnecting)
    .then(poll).expect(not(state.seen.rearmed) and invariant)
    .then(deadline).then(accept).then(poll).then(forward)
    .expect(state.seen.atDisplay == 2 and state.seen.atSensor == 1 and invariant)

  // fraktor-added: a handshake whose answer has arrived is not given up, and an unanswered one is.
  run answerBeforeDeadlineTest = init
    .then(connect).then(accept).then(deadline).expect(state.seen.device == contract::Active and invariant)
    .then(init).then(connect).then(deadline).expect(state.seen.device == contract::Reconnecting and invariant)

  // fraktor-added: what had arrived survives the end of the link.
  run arrivedBeforeTheEndTest = init
    .then(connect).then(accept).then(sendBatch).then(forward).then(stop)
    .expect(state.link == Ended and state.seen.undelivered == 1 and invariant)
    .then(poll).expect(state.seen.atDisplay == 2 and state.seen.device == contract::Reconnecting and invariant)

  // fraktor-added: a hub that stops returns what it has not read.
  run stopReturnsUnreadTest = init
    .then(sendBatch).then(stop).expect(state.seen.undelivered == 3 and invariant)

  // fraktor-added: each negative control breaks the invariant.
  run mutantsBreakTheInvariantTest = init
    .then(sendBatch).then(forward).then(connect).then(accept)
    .then(mutantDeadlineIgnoresAnswer).expect(not(invariant))
    .then(init).then(connect).then(loseLink).then(mutantPollReportsEndAgain).expect(not(invariant))
    .then(init).then(sendBatch).then(mutantForwardStopsAtStray).expect(not(invariant))
    .then(init).then(sendBatch).then(mutantStopForgetsUnread).expect(not(invariant))
    .then(init).then(connect).then(accept).then(sendBatch).then(forward)
    .then(mutantLoseLinkForgetsArrived).expect(not(invariant))
    .then(init).then(sendBatch).then(forward).then(connect).then(mutantAcceptKeepsQueue).expect(not(invariant))
    .then(init).then(connect).then(accept).then(tellSensor).then(mutantAnswerKeepsQueue).expect(not(invariant))
}
