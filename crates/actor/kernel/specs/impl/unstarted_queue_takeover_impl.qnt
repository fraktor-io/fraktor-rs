// SPDX-License-Identifier: Apache-2.0
// spec-kind: impl
// spec-version: 0.2.0
//
// How the real queue of a top-level actor takes over from `UnstartedQueue` (#2945).
//
// The queue of the start keeps messages in `buffer`, and on a host that cannot block
// also in `late` while the guardian moves them. The guardian sets `settled` once
// nothing is kept there any more. From then on `has_messages`, `has_own_messages` and
// `number_of_messages` ask the real queue alone and take no lock of the start.
//
// That is right only if nothing comes back. The case to fear is a sender that has read
// `settled` before the takeover and has not kept its message yet. It waits in front of
// a lock, `move_lock` or that of `late`, and reads `settled` once more inside it. On a
// host that cannot block, the move closes `buffer` with its first drain, so a sender that
// comes there later is turned away and goes on to `late`.
//
// | spec | Rust |
// |---|---|
// | `send` | `Mailbox::enqueue`. During the move on a host that can block, the custom queue calls it on the thread of the guardian. Any other sender waits there (`beginSend`) |
// | `beginSend`, `endSend` | `Mailbox::enqueue`, up to the lock and from there on |
// | `begin`, `beginThrowing`, `moveOn` | `Mailbox::build_unstarted_queue`, up to the next message on the real queue or to its end, and then `Mailbox::point` |
// | `runOnce` | `MailboxRun::run` for one message, with the look at its end |
// | `close` | `Mailbox::close` |
// | `look` in the state | `Mailbox::has_messages` and `Mailbox::number_of_messages` after each step |
//
// Rust-specific transitions (docs/guides/testing-and-verification.md 4.1): a send from
// inside the custom queue is a step of its own, and so is a sender that is on its way
// while the mailbox closes. The close in two steps and the message that the guardian
// holds between the two queues are in `unstarted_queue_impl.qnt`. No model has a `put`
// that unwinds. The unit tests in `unstarted_queue_test.rs` cover it.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: actor/src/main/scala/org/apache/pekko/actor/RepointableActorRef.scala:112-135, actor/src/main/scala/org/apache/pekko/actor/RepointableActorRef.scala:224-250, actor/src/main/scala/org/apache/pekko/actor/RepointableActorRef.scala:267-317
// spec: actor-tests/src/test/scala/org/apache/pekko/actor/ActorSystemSpec.scala:291-296, actor-tests/src/test/scala/org/apache/pekko/actor/ActorSystemSpec.scala:325-329
// Differences: a system message goes on the list of the mailbox at once instead of waiting for the move
// (`:292-303`), and the first run of the actor takes it before every normal message. `late` stands in for the
// lock on a host that cannot block, which the JVM always can.
module unstarted_queue_takeover_impl {
  import unstarted_queue_takeover_rules as contract from "../boundary/unstarted_queue_takeover_boundary"

  // fraktor-added: bound of the messages in one run of the model.
  pure val MAX_SENT = 4

  // fraktor-added: nobody sends another system message while this many wait.
  pure val MAX_SYSTEM = 2

  // fraktor-added: `UnstartedQueue::can_block`.
  type Host = CanBlock | CannotBlock

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/RepointableActorRef.scala:112-133
  type Turn = Waiting | Moving | Ended

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/RepointableActorRef.scala:115-121
  type Factory = NotCalled | Built | Threw

  // fraktor-added: a sender that has read `settled == false` and stands in front of the lock.
  type Sender = Nobody | AtTheLock(int)

  // fraktor-added: one record. `hand` is what the guardian has taken out and not put on the real queue yet.
  type State = {
    host: Host,
    turn: Turn,
    factory: Factory,
    settled: bool,
    closed: bool,
    buffer: List[int],
    late: List[int],
    hand: List[int],
    real: List[int],
    system: int,
    sender: Sender,
    sent: int,
    handled: List[int],
    dead: Set[int],
    look: contract::Look,
    seen: contract::Contract,
  }

  // fraktor-added: the one state variable.
  var state: State

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/RepointableActorRef.scala:216-220
  pure def unstarted(host: Host, sent: int): State = {
    val first = [1, 2].slice(0, sent)
    {
      host: host,
      turn: Waiting,
      factory: NotCalled,
      settled: false,
      closed: false,
      buffer: first,
      late: [],
      hand: [],
      real: [],
      system: 0,
      sender: Nobody,
      sent: sent,
      handled: [],
      dead: Set(),
      look: { waiting: sent, asksTheStart: true },
      seen: contract::fresh(first),
    }
  }

  // fraktor-added: what the start still keeps, the earliest first.
  pure def kept(s: State): List[int] = s.hand.concat(s.buffer).concat(s.late)

  // fraktor-added: every message but the earliest.
  pure def later(messages: List[int]): List[int] = if (messages.length() == 0) [] else messages.tail()

  // fraktor-added: every message in a list.
  pure def members(messages: List[int]): Set[int] =
    1.to(MAX_SENT).filter(message => messages.indices().exists(at => messages[at] == message))

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/RepointableActorRef.scala:309-317
  pure def found(s: State): contract::Look =
    if (s.settled) { waiting: s.real.length(), asksTheStart: false }
    else { waiting: s.real.length() + s.buffer.length() + s.late.length(), asksTheStart: true }

  // fraktor-added: the state after a step, with a look at it.
  pure def looked(s: State, look: contract::Look): State = { ...s, look: look, seen: contract::looks(s.seen, look) }

  // fraktor-added: the message stays with the start.
  pure def keeps(s: State, message: int): State = {
    ...s,
    buffer: if (s.host == CannotBlock and s.turn != Waiting) s.buffer else s.buffer.append(message),
    late: if (s.host == CannotBlock and s.turn != Waiting) s.late.append(message) else s.late,
    seen: contract::accepts(s.seen, message),
  }

  // fraktor-added: the message goes on the real queue.
  pure def queues(s: State, message: int): State =
    { ...s, real: s.real.append(message), seen: contract::accepts(s.seen, message) }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/RepointableActorRef.scala:267-290
  pure def puts(s: State, message: int): State =
    if (s.closed) { ...s, dead: s.dead.union(Set(message)), seen: contract::refuses(s.seen) }
    else if (s.settled) queues(s, message)
    else keeps(s, message)

  // fraktor-added: on a host that cannot block, the guardian takes all that is kept at once.
  pure def takesOut(s: State): State =
    if (s.host == CanBlock or s.hand.length() > 0) s
    else { ...s, hand: s.buffer.concat(s.late), buffer: [], late: [] }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/RepointableActorRef.scala:242-243
  pure def movesOne(s: State): State = {
    val out = takesOut(s)
    {
      ...out,
      turn: Moving,
      hand: later(out.hand),
      buffer: if (out.host == CanBlock) later(out.buffer) else out.buffer,
      real: out.real.append(if (out.host == CanBlock) out.buffer.head() else out.hand.head()),
    }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/RepointableActorRef.scala:247-249
  pure def takesOver(s: State): State = {
    ...s,
    turn: Ended,
    settled: true,
    // `Create` goes on the list, as `cell.start()` comes with `newCell` (`:112-131`).
    system: s.system + 1,
    seen: contract::acceptsSystem(contract::takesOver(s.seen)),
  }

  // fraktor-added: a mailbox that has closed gets no real queue, and what the start keeps goes to dead letters.
  pure def endsClosed(s: State): State =
    { ...s, turn: Ended, hand: [], buffer: [], late: [], dead: s.dead.union(members(kept(s))) }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/RepointableActorRef.scala:224-250
  pure def movesOn(s: State): State =
    if (s.closed) endsClosed(s)
    else if (kept(s).length() == 0) takesOver(s)
    else movesOne(s)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/RepointableActorRef.scala:115-121
  pure def movesAll(s: State): State =
    if (s.closed) endsClosed(s)
    else takesOver({ ...s, buffer: [], real: s.real.concat(s.buffer) })

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/dispatch/Mailbox.scala:262-290
  pure def ran(s: State): State = {
    val after = { ...s, system: 0, seen: contract::handlesSystem(s.seen) }
    if (s.real.length() == 0) after
    else {
      ...after,
      real: s.real.tail(),
      handled: s.handled.append(s.real.head()),
      seen: contract::handles(after.seen, s.real.head()),
    }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/dispatch/Mailbox.scala:354-370
  pure def closes(s: State): State = {
    ...s,
    closed: true,
    buffer: [],
    late: [],
    real: [],
    system: 0,
    dead: s.dead.union(members(s.real.concat(s.buffer).concat(s.late))),
    seen: contract::closes(s.seen),
  }

  // fraktor-added: any of the first messages may have come already, on either host.
  action init: bool = {
    nondet host = Set(CanBlock, CannotBlock).oneOf()
    nondet sent = Set(0, 1, 2).oneOf()
    state' = unstarted(host, sent)
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/RepointableActorRef.scala:267-290
  action send: bool = {
    val after = puts({ ...state, sent: state.sent + 1 }, state.sent + 1)
    all { state.sent < MAX_SENT, state' = looked(after, found(after)) }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/RepointableActorRef.scala:268
  action beginSend: bool = all {
    state.sent < MAX_SENT,
    state.sender == Nobody,
    not(state.settled or state.closed),
    // `buffer` takes a message without a lock, so before the move nobody waits there on `CannotBlock`.
    state.host == CanBlock or state.turn == Moving,
    state' = { ...state, sender: AtTheLock(state.sent + 1), sent: state.sent + 1 },
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/RepointableActorRef.scala:269-281
  action endSend: bool = match state.sender {
    | Nobody => all { false, state' = state }
    | AtTheLock(message) => {
        val after = puts({ ...state, sender: Nobody }, message)
        all { state.host == CannotBlock or state.turn != Moving, state' = looked(after, found(after)) }
      }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/RepointableActorRef.scala:292-303
  action sendSystem: bool = all {
    not(state.closed),
    state.system < MAX_SYSTEM,
    state' = { ...state, system: state.system + 1, seen: contract::acceptsSystem(state.seen) },
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/RepointableActorRef.scala:112-131
  action begin: bool = {
    val after = movesOn({ ...state, factory: Built })
    all { state.turn == Waiting, state' = looked(after, found(after)) }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/RepointableActorRef.scala:115-121
  action beginThrowing: bool = {
    val after = movesAll({ ...state, factory: Threw })
    all { state.turn == Waiting, state' = looked(after, found(after)) }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/RepointableActorRef.scala:242-249
  action moveOn: bool = {
    val after = movesOn(state)
    all { state.turn == Moving, state' = looked(after, found(after)) }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/dispatch/Mailbox.scala:262-290
  action runOnce: bool = {
    val after = ran(state)
    all {
      state.settled and not(state.closed),
      state.system > 0 or state.real.length() > 0,
      state' = looked(after, found(after)),
    }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/dispatch/Mailbox.scala:354-370
  action close: bool = {
    val after = closes(state)
    all { not(state.closed), state' = looked(after, found(after)) }
  }

  // fraktor-added: next-state relation of the model.
  action step: bool = any { send, beginSend, endSend, sendSystem, begin, beginThrowing, moveOn, runOnce, close }

  // fraktor-added: negative control, a sender on its way keeps its message without reading `settled` again.
  action mutantEndSendKeepsBlindly: bool = match state.sender {
    | Nobody => all { false, state' = state }
    | AtTheLock(message) => {
        val after = keeps({ ...state, sender: Nobody }, message)
        all {
          state.host == CannotBlock or state.turn != Moving,
          not(state.closed),
          state' = looked(after, found(after)),
        }
      }
  }

  // fraktor-added: negative control, a send during the move goes past what is still kept.
  action mutantSendOvertakes: bool = {
    val sent = { ...state, sent: state.sent + 1 }
    val after = if (state.turn == Moving and not(state.closed)) queues(sent, sent.sent) else puts(sent, sent.sent)
    all { state.sent < MAX_SENT, state' = looked(after, found(after)) }
  }

  // fraktor-added: negative control, the real queue takes over while a message is still kept.
  action mutantMoveOnTakesOverEarly: bool = {
    val after = if (state.closed) endsClosed(state) else takesOver(state)
    all { state.turn == Moving, state' = looked(after, found(after)) }
  }

  // fraktor-added: negative control, a look goes on to the locks of the start for good, as before #2945.
  action mutantMoveOnLooksAtTheStart: bool = {
    val after = movesOn(state)
    all { state.turn == Moving, state' = looked(after, { ...found(after), asksTheStart: true }) }
  }

  // fraktor-added: the walks of `mutantEndSendKeepsBlindly`.
  action mutantStepKeepsBlindly: bool = any { beginSend, mutantEndSendKeepsBlindly, begin, moveOn }

  // fraktor-added: the walks of `mutantSendOvertakes`.
  action mutantStepOvertakes: bool = any { mutantSendOvertakes, begin, moveOn }

  // fraktor-added: the walks of `mutantMoveOnTakesOverEarly`.
  action mutantStepTakesOverEarly: bool = any { send, begin, mutantMoveOnTakesOverEarly }

  // fraktor-added: the walks of `mutantMoveOnLooksAtTheStart`.
  action mutantStepLooksAtTheStart: bool = any { send, begin, mutantMoveOnLooksAtTheStart }

  // fraktor-added: why a look at the real queue alone is enough.
  val nothingKeptOnceSettled: bool = state.settled implies kept(state).length() == 0

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/RepointableActorRef.scala:52-59
  val theQueuesHoldWhatWaits: bool = and {
    state.closed or state.real.concat(kept(state)) == state.seen.waits,
    state.system == state.seen.system,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/dispatch/Mailbox.scala:354-370
  val nothingLeftOnceClosed: bool = state.closed and state.turn != Moving implies and {
    state.real.length() == 0 and kept(state).length() == 0,
    state.system == 0,
  }

  // fraktor-added: every message is on its way, waits, was handled, or went to dead letters.
  val everyMessageIsSomewhere: bool = {
    val onTheWay = match state.sender {
      | Nobody => 0
      | AtTheLock(_) => 1
    }
    val waiting = state.real.length() + state.hand.length() + state.buffer.length() + state.late.length()
    val dead = 1.to(MAX_SENT).filter(message => state.dead.contains(message)).size()
    state.sent == onTheWay + waiting + state.handled.length() + dead
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/RepointableActorRef.scala:210-213
  val invariant: bool = and {
    contract::contractHolds(state.seen),
    nothingKeptOnceSettled,
    theQueuesHoldWhatWaits,
    nothingLeftOnceClosed,
    everyMessageIsSomewhere,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/RepointableActorRef.scala:269-272
  run aSenderOnItsWayReachesTheRealQueueTest = (state' = unstarted(CanBlock, 1))
    .then(beginSend).then(begin).then(moveOn)
    .expect(state.settled and state.sender == AtTheLock(2) and invariant)
    .then(endSend).expect(state.real == [1, 2] and state.look == { waiting: 2, asksTheStart: false } and invariant)
    .then(runOnce).then(runOnce).expect(state.handled == [1, 2] and state.look.waiting == 0 and invariant)

  // fraktor-added: the same on a host that cannot block, where the sender is in front of the lock of `late`.
  run aSenderOnItsWayToLateReachesTheRealQueueTest = (state' = unstarted(CannotBlock, 1))
    .then(begin).then(beginSend).then(moveOn)
    .expect(state.settled and state.sender == AtTheLock(2) and invariant)
    .then(endSend).expect(state.real == [1, 2] and state.look == { waiting: 2, asksTheStart: false } and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/RepointableActorRef.scala:242-246
  run aSendDuringTheMoveComesLastTest = (state' = unstarted(CannotBlock, 2))
    .then(begin).then(send).then(sendSystem)
    .expect(state.real == [1] and state.hand == [2] and state.late == [3] and invariant)
    .then(moveOn).then(moveOn).expect(state.real == [1, 2, 3] and not(state.settled) and invariant)
    .then(moveOn).expect(state.settled and state.system == 2 and not(state.look.asksTheStart) and invariant)
    .then(runOnce).expect(state.handled == [1] and state.system == 0 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/RepointableActorRef.scala:115-121
  run aFactoryThatThrowsKeepsTheOrderTest = (state' = unstarted(CanBlock, 2))
    .then(beginThrowing).then(send)
    .expect(state.real == [1, 2, 3] and state.look == { waiting: 3, asksTheStart: false } and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/dispatch/Mailbox.scala:354-370
  run aCloseDuringTheMoveLeavesNothingTest = (state' = unstarted(CannotBlock, 2))
    .then(begin).then(beginSend).then(close).expect(state.dead == Set(1) and state.hand == [2] and invariant)
    .then(moveOn).then(endSend).expect(state.dead == Set(1, 2, 3) and not(state.settled) and invariant)

  // fraktor-added: the negative control leaves the message where nobody looks.
  run mutantEndSendKeepsBlindlyTest = (state' = unstarted(CanBlock, 1))
    .then(beginSend).then(begin).then(moveOn).expect(invariant)
    .then(mutantEndSendKeepsBlindly).expect(state.seen.missed and not(nothingKeptOnceSettled) and not(invariant))

  // fraktor-added: the negative control handles the later message first.
  run mutantSendOvertakesTest = (state' = unstarted(CannotBlock, 2))
    .then(begin).then(mutantSendOvertakes).expect(state.real == [1, 3] and not(theQueuesHoldWhatWaits))
    .then(moveOn).then(moveOn).then(runOnce).then(runOnce).expect(state.seen.overtaken and not(invariant))

  // fraktor-added: the negative control loses what is still kept.
  run mutantMoveOnTakesOverEarlyTest = (state' = unstarted(CanBlock, 2))
    .then(begin).then(mutantMoveOnTakesOverEarly).expect(state.seen.missed and not(invariant))

  // fraktor-added: the negative control pays for two locks in every look.
  run mutantMoveOnLooksAtTheStartTest = (state' = unstarted(CanBlock, 1))
    .then(begin).then(mutantMoveOnLooksAtTheStart).expect(state.seen.asked and not(invariant))
}
