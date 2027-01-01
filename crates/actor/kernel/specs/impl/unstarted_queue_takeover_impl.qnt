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
// | `beginFailing`, `moveOnFailing` | the same, up to the report of a message whose `put` on the real queue panics (#4012) |
// | `reportThrows` | the end of `Mailbox::build_unstarted_queue` when the log handler panics at that report, and then `Mailbox::point` |
// | `runOnce` | `MailboxRun::run` for one message, with the look at its end |
// | `close` | `Mailbox::close` |
// | `look` in the state | `Mailbox::has_messages` and `Mailbox::number_of_messages` after each step |
//
// Rust-specific transitions (docs/guides/testing-and-verification.md 4.1): a send from
// inside the custom queue is a step of its own, and so is a sender that is on its way
// while the mailbox closes. The close in two steps and the message that the guardian
// holds between the two queues are in `unstarted_queue_impl.qnt`. A `put` that unwinds
// costs its own message alone, and a report of it that unwinds ends the move (#4012).
//
// The proof is by induction: `init` offers every state that keeps `invariant`, and one
// step from there keeps it (`quint-verify/unstarted_queue_takeover_impl.json`). A replay
// walks from `start`.
//
// `init` offers each of these states with one naming of its messages, which keeps the proof
// inside its time limit (#4012). The name of a message is a number that the model compares
// for equality, or with `sent`, and nothing else. So a state and its copy with the names
// `1` to `sent` in another order take the same steps, and `invariant` holds in both or in
// neither. `invariant` puts each message in exactly one place. So every state has a copy
// that counts through the lists first, and then through the messages in no list (`named`).
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: actor/src/main/scala/org/apache/pekko/actor/RepointableActorRef.scala:112-135, actor/src/main/scala/org/apache/pekko/actor/RepointableActorRef.scala:224-250, actor/src/main/scala/org/apache/pekko/actor/RepointableActorRef.scala:267-317
// spec: actor-tests/src/test/scala/org/apache/pekko/actor/ActorSystemSpec.scala:291-296, actor-tests/src/test/scala/org/apache/pekko/actor/ActorSystemSpec.scala:325-329
// Differences: a system message goes on the list of the mailbox at once instead of waiting for the move
// (`:292-303`), and the first run of the actor takes it before every normal message. `late` stands in for the
// lock on a host that cannot block, which the JVM always can. So when a report ends the move there, a message in
// `late` is left behind like the others, whoever sent it: such a host does not tell the guardian from another sender.
module unstarted_queue_takeover_impl {
  import unstarted_queue_takeover_rules as contract from "../boundary/unstarted_queue_takeover_boundary"

  // fraktor-added: bound of the messages in one run of the model.
  pure val MAX_SENT = 4

  // fraktor-added: the messages by their number.
  pure val MESSAGES = [1, 2, 3, 4]

  // fraktor-added: nobody sends another system message while this many wait.
  pure val MAX_SYSTEM = 2

  // fraktor-added: `UnstartedQueue::can_block`.
  type Host = CanBlock | CannotBlock

  // `Reporting` is the part of the move in which the guardian reports a failed send.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/RepointableActorRef.scala:112-133
  type Turn = Waiting | Moving | Reporting | Ended

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/RepointableActorRef.scala:115-121
  type Factory = NotCalled | Built | Threw

  // fraktor-added: a sender that has read `settled == false` and stands in front of the lock.
  type Sender = Nobody | AtTheLock(int)

  // fraktor-added: one record. `hand` is what the guardian has taken out and not put on the real queue yet. `unsent` has
  // the messages that no queue and no dead letter got: those that failed, and those behind a report that panicked.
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
    unsent: Set[int],
    reports: int,
    look: contract::Look,
    seen: contract::Contract,
  }

  // fraktor-added: what `anywhere` chooses. The messages that are in a list have the first numbers, by their place: first
  // those handled, then those on the real queue, in the hand of the guardian, in `buffer`, and in `late`. Each number
  // after `sent` says where one of these parts ends.
  type Choice = {
    host: Host,
    turn: Turn,
    factory: Factory,
    settled: bool,
    closed: bool,
    sent: int,
    handled: int,
    real: int,
    hand: int,
    buffer: int,
    late: int,
    system: int,
    sender: Sender,
    dead: Set[int],
    unsent: Set[int],
    reports: int,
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
      unsent: Set(),
      reports: 0,
      look: { waiting: sent, asksTheStart: true },
      seen: contract::fresh(first),
    }
  }

  // fraktor-added: whether the guardian is between the first message that it has taken out and the end of the move.
  pure def isMoving(s: State): bool = s.turn == Moving or s.turn == Reporting

  // fraktor-added: what the start still keeps, the earliest first.
  pure def kept(s: State): List[int] = s.hand.concat(s.buffer).concat(s.late)

  // fraktor-added: how many messages the start still keeps. Apalache need not join the lists for it.
  pure def howManyKept(s: State): int = s.hand.length() + s.buffer.length() + s.late.length()

  // fraktor-added: every message but the earliest.
  pure def later(messages: List[int]): List[int] = if (messages.length() == 0) [] else messages.tail()

  // fraktor-added: whether a message is in a list.
  pure def holds(messages: List[int], message: int): bool = messages.indices().exists(at => messages[at] == message)

  // fraktor-added: these messages and every one that the start still keeps, in one filter to keep the set small.
  pure def withWhatIsKept(messages: Set[int], s: State): Set[int] = 1.to(MAX_SENT).filter(message => or {
    messages.contains(message),
    holds(s.hand, message),
    holds(s.buffer, message),
    holds(s.late, message),
  })

  // fraktor-added: the number of messages in a set. A plain sum costs Apalache less than a fold over a set.
  pure def howManyIn(messages: Set[int]): int = {
    def one(message) = if (messages.contains(message)) 1 else 0
    one(1) + one(2) + one(3) + one(4)
  }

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

  // The queue panics, and `sendMessage` reports that and goes on.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/Dispatch.scala:136-148
  pure def failsOne(s: State): State = {
    val out = takesOut(s)
    {
      ...out,
      turn: Reporting,
      hand: later(out.hand),
      buffer: if (out.host == CanBlock) later(out.buffer) else out.buffer,
      unsent: out.unsent.union(Set(if (out.host == CanBlock) out.buffer.head() else out.hand.head())),
      reports: out.reports + 1,
      seen: contract::fails(out.seen, out.real.length()),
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
    {
      ...s,
      turn: Ended,
      hand: [],
      buffer: [],
      late: [],
      dead: withWhatIsKept(s.dead, s),
    }

  // fraktor-added: what the start keeps reaches nobody.
  pure def leavesTheRest(s: State): State = {
    ...s,
    hand: [],
    buffer: [],
    late: [],
    unsent: withWhatIsKept(s.unsent, s),
    seen: contract::givesUp(s.seen, s.real.length()),
  }

  // The panic of a report leaves the loop, and the `finally` swaps the cell in.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/RepointableActorRef.scala:242-249
  pure def breaksOff(s: State): State =
    if (s.closed) { ...leavesTheRest(s), turn: Ended } else takesOver(leavesTheRest(s))

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/RepointableActorRef.scala:224-250
  pure def movesOn(s: State): State =
    if (s.closed) endsClosed(s)
    else if (howManyKept(s) == 0) takesOver(s)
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
    // The guardian keeps what it has in its hand, and what was on the real queue goes as well.
    dead: withWhatIsKept(s.dead, { ...s, hand: s.real }),
    seen: contract::closes(s.seen),
  }

  // fraktor-added: why a look at the real queue alone is enough.
  pure def nothingKeptOnceSettled(s: State): bool = s.settled implies howManyKept(s) == 0

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/RepointableActorRef.scala:52-59
  pure def theQueuesHoldWhatWaits(s: State): bool = and {
    if (s.closed) s.seen.waits.length() == 0 else s.real.concat(kept(s)) == s.seen.waits,
    s.system == s.seen.system,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/dispatch/Mailbox.scala:354-370
  pure def nothingLeftOnceClosed(s: State): bool = s.closed implies and {
    s.real.length() == 0 and s.buffer.length() == 0 and s.late.length() == 0,
    // The guardian still holds what it has taken out, until it sees that the mailbox has closed.
    isMoving(s) or s.hand.length() == 0,
    s.system == 0,
  }

  // fraktor-added: every message is in exactly one place: on its way, waiting, handled, with the dead letters, or unsent.
  // There are as many places as messages, and each message has one.
  pure def everyMessageIsSomewhere(s: State): bool = {
    val onTheWay = match s.sender {
      | Nobody => 0
      | AtTheLock(_) => 1
    }
    val waiting = s.real.length() + s.hand.length() + s.buffer.length() + s.late.length()
    val gone = howManyIn(s.dead) + howManyIn(s.unsent)
    and {
      s.sent.in(0.to(MAX_SENT)),
      s.sent == onTheWay + waiting + s.handled.length() + gone,
      1.to(MAX_SENT).forall(message => message <= s.sent implies or {
        s.sender == AtTheLock(message),
        s.dead.contains(message),
        s.unsent.contains(message),
        holds(s.handled, message),
        holds(s.real, message),
        holds(s.hand, message),
        holds(s.buffer, message),
        holds(s.late, message),
      }),
    }
  }

  // fraktor-added: only an open mailbox whose guardian is done has settled, and the contract knows both.
  pure def theTurnTellsWhatIsSettled(s: State): bool = and {
    s.settled implies s.turn == Ended,
    s.turn == Ended implies s.settled or s.closed,
    s.seen.tookOver == s.settled,
    s.seen.closed == s.closed,
  }

  // fraktor-added: `hand` and `late` are in use only during the move on a host that cannot block, and nothing goes to
  // dead letters before the close.
  pure def eachPlaceHasItsTime(s: State): bool = and {
    s.host == CanBlock or s.turn == Waiting implies s.hand.length() == 0 and s.late.length() == 0,
    s.dead.forall(message => s.closed and message.in(1.to(MAX_SENT))),
  }

  // Each failed send has one report, and no other message is left behind before a report has panicked.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/Dispatch.scala:136-148
  pure def everyFailureIsReported(s: State): bool = and {
    s.reports.in(0.to(howManyIn(s.unsent))),
    s.turn != Ended implies s.reports == howManyIn(s.unsent),
    s.unsent.forall(message => s.reports > 0 and message.in(1.to(MAX_SENT))),
    s.turn == Waiting implies s.reports == 0,
    s.turn == Reporting implies s.reports > 0,
  }

  // fraktor-added: all that holds in every state beside the contract, so that a single step from any such state keeps
  // both. `composed` chooses only states that keep the contract.
  pure def inductive(s: State): bool = and {
    nothingKeptOnceSettled(s),
    theQueuesHoldWhatWaits(s),
    nothingLeftOnceClosed(s),
    everyMessageIsSomewhere(s),
    theTurnTellsWhatIsSettled(s),
    eachPlaceHasItsTime(s),
    everyFailureIsReported(s),
  }

  // fraktor-added: the state of a choice. No action reads `look`, and `inductive` says nothing of it or of `factory`.
  pure def composed(c: Choice): State = {
    host: c.host,
    turn: c.turn,
    factory: c.factory,
    settled: c.settled,
    closed: c.closed,
    buffer: MESSAGES.slice(c.hand, c.buffer),
    late: MESSAGES.slice(c.buffer, c.late),
    hand: MESSAGES.slice(c.real, c.hand),
    real: MESSAGES.slice(c.handled, c.real),
    system: c.system,
    sender: c.sender,
    sent: c.sent,
    handled: MESSAGES.slice(0, c.handled),
    dead: c.dead,
    unsent: c.unsent,
    reports: c.reports,
    look: { waiting: 0, asksTheStart: false },
    seen: {
      waits: if (c.closed) [] else MESSAGES.slice(c.handled, c.late),
      system: c.system,
      tookOver: c.settled,
      closed: c.closed,
      dropped: false,
      overtaken: false,
      missed: false,
      asked: false,
    },
  }

  // fraktor-added: the parts of the lists follow each other, and a message that is in no list has a number behind them.
  pure def named(c: Choice): bool = and {
    c.handled <= c.real and c.real <= c.hand and c.hand <= c.buffer and c.buffer <= c.late and c.late <= c.sent,
    match c.sender {
      | Nobody => true
      | AtTheLock(message) => message > c.late and not(c.dead.contains(message)) and not(c.unsent.contains(message))
    },
    c.dead.forall(message => message > c.late and not(c.unsent.contains(message))),
    c.unsent.forall(message => message > c.late),
  }

  // fraktor-added: any of the first messages may have come already, on either host.
  action start: bool = {
    nondet host = Set(CanBlock, CannotBlock).oneOf()
    nondet sent = Set(0, 1, 2).oneOf()
    state' = unstarted(host, sent)
  }

  // fraktor-added: any state that keeps the invariant, reachable or not, with its messages `named`. The count must be in
  // range before the other choices: the simulator tries every value of a finite set until the rest holds, but an
  // integer once. So a simulation gives this up at once and walks from `start`.
  action anywhere: bool = {
    nondet count = Int.oneOf()
    all {
      count.in(0.to(MAX_SENT)),
      {
        nondet onHost = Set(CanBlock, CannotBlock).oneOf()
        nondet turn = Set(Waiting, Moving, Reporting, Ended).oneOf()
        nondet factory = Set(NotCalled, Built, Threw).oneOf()
        nondet settled = Set(false, true).oneOf()
        nondet closed = Set(false, true).oneOf()
        nondet handled = 0.to(MAX_SENT).oneOf()
        nondet real = 0.to(MAX_SENT).oneOf()
        nondet hand = 0.to(MAX_SENT).oneOf()
        nondet buffer = 0.to(MAX_SENT).oneOf()
        nondet late = 0.to(MAX_SENT).oneOf()
        nondet system = Int.oneOf()
        nondet sender = Set(Nobody).union(1.to(MAX_SENT).map(message => AtTheLock(message))).oneOf()
        nondet dead = 1.to(MAX_SENT).powerset().oneOf()
        nondet unsent = 1.to(MAX_SENT).powerset().oneOf()
        nondet reports = Int.oneOf()
        val choice = {
          host: onHost,
          turn: turn,
          factory: factory,
          settled: settled,
          closed: closed,
          sent: count,
          handled: handled,
          real: real,
          hand: hand,
          buffer: buffer,
          late: late,
          system: system,
          sender: sender,
          dead: dead,
          unsent: unsent,
          reports: reports,
        }
        val s = composed(choice)
        all { named(choice), inductive(s), state' = s }
      },
    }
  }

  // fraktor-added: the states that the induction starts from. A simulation walks from `start`.
  action init: bool = any { start, anywhere }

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
    state.host == CanBlock or isMoving(state),
    state' = { ...state, sender: AtTheLock(state.sent + 1), sent: state.sent + 1 },
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/RepointableActorRef.scala:269-281
  action endSend: bool = match state.sender {
    | Nobody => all { false, state' = state }
    | AtTheLock(message) => {
        val after = puts({ ...state, sender: Nobody }, message)
        all { state.host == CannotBlock or not(isMoving(state)), state' = looked(after, found(after)) }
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
    all { isMoving(state), state' = looked(after, found(after)) }
  }

  // The same with a real queue that panics at the first message.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/Dispatch.scala:172-179
  action beginFailing: bool = {
    val after = failsOne({ ...state, factory: Built })
    all {
      state.turn == Waiting,
      not(state.closed),
      howManyKept(state) > 0,
      state' = looked(after, found(after)),
    }
  }

  // The same at a later message.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/Dispatch.scala:172-179
  action moveOnFailing: bool = {
    val after = failsOne(state)
    all {
      isMoving(state),
      not(state.closed),
      howManyKept(state) > 0,
      state' = looked(after, found(after)),
    }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/RepointableActorRef.scala:242-249
  action reportThrows: bool = {
    val after = breaksOff(state)
    all { state.turn == Reporting, state' = looked(after, found(after)) }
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
  action step: bool = any {
    send,
    beginSend,
    endSend,
    sendSystem,
    begin,
    beginThrowing,
    beginFailing,
    moveOn,
    moveOnFailing,
    reportThrows,
    runOnce,
    close,
  }

  // fraktor-added: negative control, a sender on its way keeps its message without reading `settled` again.
  action mutantEndSendKeepsBlindly: bool = match state.sender {
    | Nobody => all { false, state' = state }
    | AtTheLock(message) => {
        val after = keeps({ ...state, sender: Nobody }, message)
        all {
          state.host == CannotBlock or not(isMoving(state)),
          not(state.closed),
          state' = looked(after, found(after)),
        }
      }
  }

  // fraktor-added: negative control, a send during the move goes past what is still kept.
  action mutantSendOvertakes: bool = {
    val sent = { ...state, sent: state.sent + 1 }
    val after = if (isMoving(state) and not(state.closed)) queues(sent, sent.sent) else puts(sent, sent.sent)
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

  // fraktor-added: negative control, a `put` that panics ends the start without a report, as before #4012.
  action mutantMoveOnFailingEndsTheStart: bool = {
    val out = failsOne(state)
    val dead = withWhatIsKept(out.dead, out)
    val refused = { ...out, hand: [], buffer: [], late: [], dead: dead, reports: state.reports }
    val after = takesOver({ ...refused, seen: contract::refuses(contract::givesUp(out.seen, out.real.length())) })
    all {
      isMoving(state),
      not(state.closed),
      howManyKept(state) > 0,
      state' = looked(after, found(after)),
    }
  }

  // fraktor-added: negative control, the guardian moves every message before it reports a failed one, as before #4012.
  action mutantReportThrowsBehindTheMove: bool = {
    val moved = { ...state, hand: [], buffer: [], late: [], real: state.real.concat(kept(state)) }
    val after = takesOver({ ...moved, seen: contract::givesUp(state.seen, state.real.length()) })
    all { state.turn == Reporting, not(state.closed), state' = looked(after, found(after)) }
  }

  // fraktor-added: the walks of `mutantEndSendKeepsBlindly`.
  action mutantStepKeepsBlindly: bool = any { beginSend, mutantEndSendKeepsBlindly, begin, moveOn }

  // fraktor-added: the walks of `mutantSendOvertakes`.
  action mutantStepOvertakes: bool = any { mutantSendOvertakes, begin, moveOn }

  // fraktor-added: the walks of `mutantMoveOnTakesOverEarly`.
  action mutantStepTakesOverEarly: bool = any { send, begin, mutantMoveOnTakesOverEarly }

  // fraktor-added: the walks of `mutantMoveOnLooksAtTheStart`.
  action mutantStepLooksAtTheStart: bool = any { send, begin, mutantMoveOnLooksAtTheStart }

  // fraktor-added: the walks of `mutantMoveOnFailingEndsTheStart`.
  action mutantStepFailureEndsTheStart: bool = any { send, begin, mutantMoveOnFailingEndsTheStart }

  // fraktor-added: the walks of `mutantReportThrowsBehindTheMove`.
  action mutantStepReportsBehindTheMove: bool = any { send, beginFailing, mutantReportThrowsBehindTheMove }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/RepointableActorRef.scala:210-213
  val invariant: bool = and { contract::contractHolds(state.seen), inductive(state) }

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

  // The message behind the one that fails goes on the real queue, and so does one that the log handler sends.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/RepointableActorRef.scala:242-246
  run aFailedSendCostsOneMessageTest = (state' = unstarted(CanBlock, 2))
    .then(beginFailing).then(send)
    .expect(state.unsent == Set(1) and state.reports == 1 and state.buffer == [2, 3] and invariant)
    .then(moveOn).then(moveOn).then(moveOn)
    .expect(state.settled and state.real == [2, 3] and state.reports == 1 and invariant)
    .then(runOnce).then(runOnce).expect(state.handled == [2, 3] and invariant)

  // What is behind a report that panics is neither sent nor a dead letter, and the actor starts all the same.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/RepointableActorRef.scala:242-249
  run aReportThatPanicsLeavesTheRestTest = (state' = unstarted(CanBlock, 2))
    .then(begin).then(send).then(beginSend).then(moveOnFailing).then(reportThrows)
    .expect(state.settled and state.real == [1] and state.unsent == Set(2, 3) and state.reports == 1 and invariant)
    .then(endSend).then(runOnce).then(runOnce)
    .expect(state.handled == [1, 4] and state.dead == Set() and invariant)

  // fraktor-added: the same on a host that cannot block, for a mailbox that closes during the report.
  run aCloseDuringAReportTest = (state' = unstarted(CannotBlock, 2))
    .then(beginFailing).then(send).then(close).expect(state.dead == Set(3) and state.hand == [2] and invariant)
    .then(reportThrows).expect(state.unsent == Set(1, 2) and not(state.settled) and invariant)

  // fraktor-added: the negative control leaves the message where nobody looks.
  run mutantEndSendKeepsBlindlyTest = (state' = unstarted(CanBlock, 1))
    .then(beginSend).then(begin).then(moveOn).expect(invariant)
    .then(mutantEndSendKeepsBlindly).expect(state.seen.missed and not(nothingKeptOnceSettled(state)) and not(invariant))

  // fraktor-added: the negative control handles the later message first.
  run mutantSendOvertakesTest = (state' = unstarted(CannotBlock, 2))
    .then(begin).then(mutantSendOvertakes).expect(state.real == [1, 3] and not(theQueuesHoldWhatWaits(state)))
    .then(moveOn).then(moveOn).then(runOnce).then(runOnce).expect(state.seen.overtaken and not(invariant))

  // fraktor-added: the negative control loses what is still kept.
  run mutantMoveOnTakesOverEarlyTest = (state' = unstarted(CanBlock, 2))
    .then(begin).then(mutantMoveOnTakesOverEarly).expect(state.seen.missed and not(invariant))

  // fraktor-added: the negative control pays for two locks in every look.
  run mutantMoveOnLooksAtTheStartTest = (state' = unstarted(CanBlock, 1))
    .then(begin).then(mutantMoveOnLooksAtTheStart).expect(state.seen.asked and not(invariant))

  // fraktor-added: the negative control takes what is behind the failed send to dead letters.
  run mutantMoveOnFailingEndsTheStartTest = (state' = unstarted(CanBlock, 2))
    .then(begin).then(send).then(mutantMoveOnFailingEndsTheStart)
    .expect(state.dead == Set(3) and state.reports == 0 and state.seen.dropped and not(invariant))

  // fraktor-added: the negative control sends what is behind a report that panics.
  run mutantReportThrowsBehindTheMoveTest = (state' = unstarted(CanBlock, 2))
    .then(beginFailing).then(mutantReportThrowsBehindTheMove)
    .expect(state.real == [2] and state.seen.missed and not(invariant))
}
