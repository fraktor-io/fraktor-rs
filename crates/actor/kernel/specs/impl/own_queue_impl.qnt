// SPDX-License-Identifier: Apache-2.0
// spec-kind: impl
// spec-version: 0.2.0
//
// The default queue of a mailbox that has it to itself: the one consumer keeps its
// buffer without a lock, beside the actor (#2416).
//
// A sender counts its envelope (`countSent`) and pushes it onto the list `incoming`
// (`push`). The run of the actor has the consumer. It takes the whole list into its
// buffer and hands the first envelope out. An unstash puts envelopes on a second list,
// `front`, and the consumer moves that one ahead of its buffer.
//
// Any thread may look or count, and neither reads the buffer. The consumer publishes the
// length of the buffer in `held`, with a flag that it raises before it takes a list
// (`announce`) and lowers once the buffer has the envelopes (`settle`). A look reads the
// two lists (`glance`) and then `held` (`lookAtHeld`).
//
// The mailbox may close at any step. The closer closes both lists. It has the buffer too
// if the consumer is parked, or lent to the mailbox because the run handles a system
// message, and then it drains front, buffer and incoming in that order. This is how a stop
// of the actor's own arrives. If the run has the consumer, or somebody borrows the actor
// for a moment, what is left in the buffer goes to dead letters once they give it back.
//
// | spec | Rust |
// |---|---|
// | `countSent`, `push` | `OwnQueue::enqueue` |
// | `unstash` | `Mailbox::enqueue_first` |
// | `startRun`, `endRun` | `Mailbox::acquire_cell_for_run`, `Mailbox::put_back_cell` |
// | `announce`, `move`, `settle`, `publishMoved` | the steps of `OwnConsumer::dequeue` |
// | `lend`, `takeBack` | `Mailbox::lend_consumer`, `Mailbox::take_consumer_back` |
// | `close` | `Mailbox::close` |
// | `closeWhileBorrowed` | `Mailbox::close` during `Mailbox::with_cell_in_slot` |
// | `glance`, `lookAtHeld` | the two steps of `OwnQueue::has_messages` |
// | `shownCount` | `OwnQueue::number_of_messages` after each step |
//
// Rust-specific transitions (docs/guides/testing-and-verification.md 4.1): a sender that
// stops between its count and its push, a run in flight at the close, a borrow at the
// close, and a close from inside the run. The steps of a push on the lock-free list are in
// `unbounded_queue_impl.qnt`. What one count reads while others go on is for the model
// `a_count_meets_a_take` of tools/kernel-loom-tests, and so is the order of every access.
//
// `init` is any state that keeps the invariant, so `quint verify` proves it by induction in
// one step, for walks of any length. A replay starts at `start`: an empty mailbox at rest, or
// a run that has just taken two envelopes.
//
// A definition whose argument is a whole step names it with a `val` first. Apalache writes an
// argument out at every use, and nested ones did not end.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: actor/src/main/scala/org/apache/pekko/dispatch/Mailbox.scala:371-410, actor/src/main/scala/org/apache/pekko/dispatch/Mailbox.scala:412-427, actor/src/main/scala/org/apache/pekko/dispatch/Mailbox.scala:533-560, actor/src/main/java/org/apache/pekko/dispatch/AbstractNodeQueue.java:115-136
// spec: actor-tests/src/test/scala/org/apache/pekko/dispatch/MailboxConfigSpec.scala:36-62
// Differences: the consumer takes the whole list into a buffer of its own, and Pekko's polls node by node. An envelope that a close leaves with the run goes to dead letters when the run ends, as docs/pekko-differences/2412-late-send-to-closing-mailbox.yaml says of a late one.
module own_queue_impl {
  import mailbox_queue_rules as contract from "../boundary/mailbox_queue_boundary"

  // fraktor-added: the envelopes of the model. Each has a sender of its name, and the run may
  // unstash the last one instead.
  pure val ENVELOPES = 1.to(3)

  // fraktor-added: the envelope that may come from the stash.
  pure val STASHED = 3

  // fraktor-added: an envelope that nobody has sent.
  pure val UNSENT: Envelope = { place: Unsent, rank: 0, exit: 0, ends: 0, sighted: false }

  // fraktor-added: a run has just taken the envelopes of two senders into its buffer.
  pure val IN_RUN: State = {
    ...initial,
    e1: { ...UNSENT, place: Buffered, rank: 1 },
    e2: { ...UNSENT, place: Buffered, rank: 2 },
    arrivals: 2,
    sent: 2,
    moved: 2,
    held: { length: 0, isTaking: true },
    consumer: InRun,
    dequeue: Moved,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/dispatch/Mailbox.scala:371-410
  type Place = Unsent | Counted | Incoming | Front | Buffered | HandedOut | Drained | Refused | Lost

  // fraktor-added: one envelope. `rank` is its place in the order of the queue, 0 for an unstashed
  // one, and `exit` its place among those that have left. `ends` counts how often it ended, and
  // `sighted` says that it was queued when the look began.
  type Envelope = { place: Place, rank: int, exit: int, ends: int, sighted: bool }

  // fraktor-added: who has the consumer.
  type Consumer = Parked | InRun | Lent | Gone

  // fraktor-added: which list the consumer takes.
  type Source = FromFront | FromIncoming

  // fraktor-added: how far the consumer is with a dequeue.
  type Dequeue = NoDequeue | Announced(Source) | Moved | Settled

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/java/org/apache/pekko/dispatch/AbstractNodeQueue.java:115-118
  type Look = NobodyLooks | ListsWereEmpty | HeldWasZero | SaidYes | SaidNo

  // fraktor-added: the length of the buffer as the consumer last published it.
  type Held = { length: int, isTaking: bool }

  // fraktor-added: one record. `moved` counts what the consumer took off `incoming` or `front`,
  // and `shownMoved` is what it published of that.
  type State = {
    e1: Envelope,
    e2: Envelope,
    e3: Envelope,
    arrivals: int,
    left: int,
    sent: int,
    moved: int,
    shownMoved: int,
    held: Held,
    consumer: Consumer,
    dequeue: Dequeue,
    look: Look,
    lookMissed: bool,
    closed: bool,
    seen: contract::Contract,
  }

  // fraktor-added: the one state variable.
  var state: State

  // fraktor-added: an open mailbox at rest with an empty queue.
  pure val initial: State = {
    e1: UNSENT,
    e2: UNSENT,
    e3: UNSENT,
    arrivals: 0,
    left: 0,
    sent: 0,
    moved: 0,
    shownMoved: 0,
    held: { length: 0, isTaking: false },
    consumer: Parked,
    dequeue: NoDequeue,
    look: NobodyLooks,
    lookMissed: false,
    closed: false,
    seen: contract::fresh,
  }

  // fraktor-added: the envelope with the name `e`.
  pure def envelopeOf(s: State, e: int): Envelope = if (e == 1) s.e1 else if (e == 2) s.e2 else s.e3

  // fraktor-added: changes each envelope by `f`.
  pure def withEach(s: State, f: (Envelope) => Envelope): State = { ...s, e1: f(s.e1), e2: f(s.e2), e3: f(s.e3) }

  // fraktor-added: changes the envelope with the name `e`.
  pure def withEnvelope(from: State, e: int, value: Envelope): State = {
    val s = from
    val changed = value
    {
      ...s,
      e1: if (e == 1) changed else s.e1,
      e2: if (e == 2) changed else s.e2,
      e3: if (e == 3) changed else s.e3,
    }
  }

  // fraktor-added: how many envelopes `p` holds for.
  pure def countOf(s: State, p: (Envelope) => bool): int =
    (if (p(s.e1)) 1 else 0) + (if (p(s.e2)) 1 else 0) + (if (p(s.e3)) 1 else 0)

  // fraktor-added: whether an envelope is at `place`.
  pure def isAny(s: State, place: Place): bool = s.e1.place == place or s.e2.place == place or s.e3.place == place

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/dispatch/Mailbox.scala:388-398
  pure def isQueued(e: Envelope): bool = e.place == Incoming or e.place == Front or e.place == Buffered

  // fraktor-added: the count that `OwnQueue::number_of_messages` gives between two steps.
  pure def shownCount(s: State): int = if (s.closed) 0 else s.sent - s.shownMoved + s.held.length

  // fraktor-added: where an envelope comes when both lists and the buffer are drained at once.
  pure def drainKey(e: Envelope): int =
    if (e.place == Front) e.rank else if (e.place == Buffered) 10 + e.rank else 20 + e.rank

  // fraktor-added: `b` goes before `a` in a drain of what `leaves`.
  pure def isBefore(b: Envelope, a: Envelope, leaves: (Envelope) => bool): bool = leaves(b) and drainKey(b) < drainKey(a)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/dispatch/Mailbox.scala:542-551
  pure def drained(from: State, leaves: (Envelope) => bool): State = {
    val s = from
    val after = withEach(s, e =>
      if (leaves(e))
        { ...e, place: Drained, exit: s.left + 1 + countOf(s, b => isBefore(b, e, leaves)), ends: e.ends + 1, sighted: false }
      else e
    )
    { ...after, left: s.left + countOf(s, leaves) }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/dispatch/Mailbox.scala:416
  pure def isFirstOfBuffer(s: State, e: Envelope): bool = e.place == Buffered and and {
    s.e1.place == Buffered implies e.rank <= s.e1.rank,
    s.e2.place == Buffered implies e.rank <= s.e2.rank,
    s.e3.place == Buffered implies e.rank <= s.e3.rank,
  }

  // fraktor-added: `b` was behind `a` on the queue, and it has left before `a`.
  pure def overtakes(b: Envelope, bAfter: Envelope, a: Envelope, aAfter: Envelope): bool = and {
    a.rank < b.rank,
    bAfter.exit > 0,
    aAfter.exit == 0 or aAfter.exit > bAfter.exit,
    isQueued(a),
    isQueued(b),
  }

  // fraktor-added: one of two envelopes overtakes the other.
  pure def swaps(a: Envelope, aAfter: Envelope, b: Envelope, bAfter: Envelope): bool =
    overtakes(a, aAfter, b, bAfter) or overtakes(b, bAfter, a, aAfter)

  // fraktor-added: no envelope overtakes another in this step. A close that finds a run with the
  // consumer drains the lists alone, and the run brings the rest of its buffer later.
  pure def keepsOrder(before: State, after: State): bool = or {
    before.consumer == InRun and after.closed and not(before.closed),
    not(or {
      swaps(before.e1, after.e1, before.e2, after.e2),
      swaps(before.e1, after.e1, before.e3, after.e3),
      swaps(before.e2, after.e2, before.e3, after.e3),
    }),
  }

  // fraktor-added: tells the contract what the step showed.
  pure def told(before: State, reached: State): State = {
    val after = reached
    val queued = countOf(after, isQueued)
    val isDrained = after.closed and after.consumer != InRun
    {
      ...after,
      seen: contract::observe(
        before.seen,
        after.closed,
        isDrained,
        queued,
        if (after.consumer == InRun or after.consumer == Lent) 1 else 0,
        false,
        keepsOrder(before, after),
        isAny(after, Refused) implies after.closed,
        and { not(isAny(after, Lost)), after.e1.ends <= 1, after.e2.ends <= 1, after.e3.ends <= 1 },
        isDrained implies queued == 0,
      ),
    }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/java/org/apache/pekko/dispatch/AbstractNodeQueue.java:91-94
  pure def pushed(s: State, e: int): State =
    withEnvelope({ ...s, arrivals: s.arrivals + 1 }, e, { ...UNSENT, place: Incoming, rank: s.arrivals + 1 })

  // fraktor-added: which list the next dequeue takes, or none.
  pure def takesFront(s: State): bool = isAny(s, Front)

  // fraktor-added: the buffer is empty and a sender has pushed.
  pure def takesIncoming(s: State): bool = not(isAny(s, Front)) and not(isAny(s, Buffered)) and isAny(s, Incoming)

  // fraktor-added: the consumer has the envelopes of `source` in its buffer.
  pure def movedFrom(s: State, source: Source): State = {
    val from = match source { | FromFront => Front | FromIncoming => Incoming }
    val batch = countOf(s, e => e.place == from)
    val after = withEach(s, e => if (e.place == from) { ...e, place: Buffered } else e)
    { ...after, moved: s.moved + batch, dequeue: Moved }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/dispatch/Mailbox.scala:416
  pure def handedOut(s: State): State = {
    val first = countOf(s, e => isFirstOfBuffer(s, e))
    val after = withEach(s, e =>
      if (isFirstOfBuffer(s, e)) { ...e, place: HandedOut, exit: s.left + 1, ends: e.ends + 1, sighted: false } else e
    )
    { ...after, left: s.left + first, held: { length: countOf(after, e => e.place == Buffered), isTaking: false } }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/dispatch/Mailbox.scala:542-551
  pure def closed(s: State): State =
    if (s.consumer == InRun) drained({ ...s, closed: true }, e => e.place == Incoming or e.place == Front)
    else { ...drained({ ...s, closed: true }, isQueued), consumer: Gone, held: { length: 0, isTaking: false } }

  // fraktor-added: the holder of the consumer gives it back to a closed mailbox and takes the
  // rest of the buffer to dead letters.
  pure def restRouted(s: State): State = {
    ...drained(s, e => e.place == Buffered),
    consumer: Gone,
    held: { length: 0, isTaking: false },
  }

  // fraktor-added: what a holder that forgets the buffer does.
  pure def restDropped(s: State): State = {
    ...withEach(s, e => if (e.place == Buffered) { ...e, place: Lost } else e),
    consumer: Gone,
    held: { length: 0, isTaking: false },
  }

  // fraktor-added: a borrower has the actor while the mailbox closes, so the closer drains the
  // lists alone.
  pure def closedAroundABorrow(s: State): State = closed({ ...s, consumer: InRun })

  // fraktor-added: the end of a look. A "no" is wrong when an envelope was there all the time.
  pure def answered(s: State, isFound: bool): State = {
    val missed = and { not(isFound), not(s.closed), countOf(s, e => e.sighted and isQueued(e)) > 0 }
    { ...s, look: if (isFound) SaidYes else SaidNo, lookMissed: s.lookMissed or missed }
  }

  // fraktor-added: a look begins.
  pure def sighting(s: State): State = withEach(s, e => { ...e, sighted: isQueued(e) })

  // fraktor-added: how often an envelope at `place` has ended.
  pure def endsAt(place: Place): int =
    if (place == HandedOut or place == Drained or place == Refused or place == Lost) 1 else 0

  // fraktor-added: `sent` has the envelope.
  pure def isCounted(e: Envelope): bool = e.place != Unsent and e.place != Refused

  // fraktor-added: the consumer is between `announce` and `settle`.
  pure def isTakingIn(dequeue: Dequeue): bool = match dequeue {
    | Announced(_) => true
    | Moved => true
    | _ => false
  }

  // fraktor-added: what the place of an envelope says of its other fields. Only the stashed one
  // may be on `front`, or have been there.
  pure def isSound(s: State, e: Envelope, isStashed: bool): bool = and {
    e.place != Lost,
    e.place == Front implies isStashed,
    e.place == Incoming implies e.rank > 0,
    e.ends == endsAt(e.place),
    e.sighted implies isQueued(e),
    0 <= e.rank and e.rank <= s.arrivals,
    0 <= e.exit and e.exit <= s.left,
    (e.exit > 0) == (e.place == HandedOut or e.place == Drained),
    if (isQueued(e) or e.exit > 0) (isStashed or e.rank > 0) and (e.place == Front implies e.rank == 0) else e.rank == 0,
  }

  // fraktor-added: two envelopes have their own ranks, and the buffer is ahead of `incoming`.
  pure def areApart(a: Envelope, b: Envelope): bool = and {
    a.rank > 0 implies a.rank != b.rank,
    a.place == Buffered and b.place == Incoming implies a.rank < b.rank,
    b.place == Buffered and a.place == Incoming implies b.rank < a.rank,
  }

  // fraktor-added: what the counts say of the envelopes. `moved` misses none that is in the
  // buffer or handed out, and has more only once a close has drained the buffer.
  pure def areCountsSound(s: State): bool = {
    val buffered = countOf(s, e => e.place == Buffered)
    val taken = buffered + countOf(s, e => e.place == HandedOut)
    and {
      s.arrivals == countOf(s, e => e.rank > 0),
      s.sent == countOf(s, isCounted),
      s.left == countOf(s, e => e.exit > 0),
      taken <= s.moved and s.moved <= taken + countOf(s, e => e.place == Drained),
      0 <= s.shownMoved and s.shownMoved <= s.moved,
      0 <= s.held.length and s.held.length <= buffered,
      s.held.isTaking == isTakingIn(s.dequeue),
      s.dequeue == Moved implies s.moved - s.shownMoved + s.held.length == buffered,
      s.dequeue != Moved implies s.held.length == buffered,
      s.dequeue != Moved and s.dequeue != Settled implies s.shownMoved == s.moved,
    }
  }

  // fraktor-added: who may have the consumer, and what is empty then.
  pure def isConsumerSound(s: State): bool = and {
    s.dequeue != NoDequeue implies s.consumer == InRun,
    s.consumer == Gone implies s.closed,
    s.closed implies s.consumer == InRun or s.consumer == Gone,
    s.closed implies not(isAny(s, Incoming)) and not(isAny(s, Front)),
    s.consumer == Gone implies not(isAny(s, Buffered)),
    isAny(s, Drained) or isAny(s, Refused) implies s.closed,
    s.dequeue == Announced(FromIncoming) implies not(isAny(s, Buffered)),
    isAny(s, Front) implies s.dequeue == NoDequeue or s.dequeue == Announced(FromFront),
  }

  // fraktor-added: an envelope that was queued when the look found both lists empty is in the buffer.
  pure def isLookSound(s: State): bool = and {
    not(s.lookMissed),
    s.look != HeldWasZero,
    s.look == ListsWereEmpty implies countOf(s, e => e.sighted and e.place != Buffered) == 0,
  }

  // fraktor-added: the rules that the induction needs. No action reads `drained`, `queued` or
  // `activeRuns` of the contract, and nothing is said of them.
  pure def inductive(s: State): bool = and {
    isSound(s, s.e1, false),
    isSound(s, s.e2, false),
    isSound(s, s.e3, true),
    areApart(s.e1, s.e2),
    areApart(s.e1, s.e3),
    areApart(s.e2, s.e3),
    areCountsSound(s),
    isConsumerSound(s),
    isLookSound(s),
    s.seen.closed == s.closed,
  }

  // fraktor-added: the mailbox at rest.
  action startAtRest: bool = state' = initial

  // fraktor-added: the run with two envelopes.
  action startInRun: bool = state' = IN_RUN

  // fraktor-added: the states that a replay starts from.
  action start: bool = any { startAtRest, startInRun }

  // fraktor-added: any state that keeps `inductive`. The rules give the fields that are not chosen,
  // and they keep `exit` from 0 to 3. That range is asked for before the other choices: the simulator
  // tries every value of a finite set until the rest holds, but an integer once. So a simulation
  // gives this up and walks from `start`.
  action anywhere: bool = {
    nondet exit1 = Int.oneOf()
    nondet exit2 = Int.oneOf()
    nondet exit3 = Int.oneOf()
    all {
      0 <= exit1 and exit1 <= 3,
      0 <= exit2 and exit2 <= 3,
      0 <= exit3 and exit3 <= 3,
      {
        nondet place1 = Set(Unsent, Counted, Incoming, Buffered, HandedOut, Drained, Refused).oneOf()
        nondet place2 = Set(Unsent, Counted, Incoming, Buffered, HandedOut, Drained, Refused).oneOf()
        nondet place3 = Set(Unsent, Counted, Incoming, Front, Buffered, HandedOut, Drained, Refused).oneOf()
        nondet rank1 = 0.to(3).oneOf()
        nondet rank2 = 0.to(3).oneOf()
        nondet rank3 = 0.to(3).oneOf()
        nondet sighted1 = Bool.oneOf()
        nondet sighted2 = Bool.oneOf()
        nondet sighted3 = Bool.oneOf()
        nondet moved = 0.to(3).oneOf()
        nondet shownMoved = 0.to(3).oneOf()
        nondet heldLength = 0.to(3).oneOf()
        nondet consumer = Set(Parked, InRun, Lent, Gone).oneOf()
        nondet dequeue = Set(NoDequeue, Announced(FromFront), Announced(FromIncoming), Moved, Settled).oneOf()
        nondet look = Set(NobodyLooks, ListsWereEmpty, SaidYes, SaidNo).oneOf()
        nondet isClosed = Bool.oneOf()
        val envelopes = {
          ...initial,
          e1: { place: place1, rank: rank1, exit: exit1, ends: endsAt(place1), sighted: sighted1 },
          e2: { place: place2, rank: rank2, exit: exit2, ends: endsAt(place2), sighted: sighted2 },
          e3: { place: place3, rank: rank3, exit: exit3, ends: endsAt(place3), sighted: sighted3 },
        }
        val s = {
          ...envelopes,
          arrivals: countOf(envelopes, e => e.rank > 0),
          left: countOf(envelopes, e => e.exit > 0),
          sent: countOf(envelopes, isCounted),
          moved: moved,
          shownMoved: shownMoved,
          held: { length: heldLength, isTaking: isTakingIn(dequeue) },
          consumer: consumer,
          dequeue: dequeue,
          look: look,
          closed: isClosed,
          seen: { ...contract::fresh, closed: isClosed },
        }
        all { inductive(s), state' = s }
      },
    }
  }

  // fraktor-added: the states that the induction starts from.
  action init: bool = any { start, anywhere }

  // fraktor-added: a sender counts its envelope before it pushes it. Senders differ only by name,
  // so they come in the order of their names.
  action countSent(e: int): bool = all {
    envelopeOf(state, e).place == Unsent,
    e == 1 or envelopeOf(state, e - 1).place != Unsent,
    state' = told(state, withEnvelope({ ...state, sent: state.sent + 1 }, e, { ...UNSENT, place: Counted })),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/dispatch/Mailbox.scala:414
  action push(e: int): bool = all {
    envelopeOf(state, e).place == Counted,
    state' = told(state, if (state.closed)
        withEnvelope({ ...state, sent: state.sent - 1 }, e, { ...UNSENT, place: Refused, ends: 1 })
      else pushed(state, e)),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/Stash.scala:245-250
  action unstash: bool = all {
    state.e3.place == Unsent,
    state.consumer == InRun or state.consumer == Lent,
    state.dequeue == NoDequeue,
    state' = told(state, if (state.closed) withEnvelope(state, STASHED, { ...UNSENT, place: Refused, ends: 1 })
      else withEnvelope({ ...state, sent: state.sent + 1 }, STASHED, { ...UNSENT, place: Front })),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/dispatch/Mailbox.scala:255-276
  action startRun: bool = all {
    state.consumer == Parked,
    state' = told(state, { ...state, consumer: InRun }),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/dispatch/Mailbox.scala:255-276
  action endRun: bool = all {
    state.consumer == InRun,
    state.dequeue == NoDequeue,
    state' = told(state, if (state.closed) restRouted(state) else { ...state, consumer: Parked }),
  }

  // fraktor-added: the consumer says that it takes a list, before it does.
  action announce: bool = all {
    state.consumer == InRun,
    state.dequeue == NoDequeue,
    not(state.closed),
    takesFront(state) or takesIncoming(state),
    state' = told(state, {
        ...state,
        held: { ...state.held, isTaking: true },
        dequeue: Announced(if (takesFront(state)) FromFront else FromIncoming),
      }),
  }

  // fraktor-added: the consumer takes the list. A close may have emptied it meanwhile.
  action move: bool = match state.dequeue {
    | Announced(source) => state' = told(state, movedFrom(state, source))
    | _ => all { false, state' = told(state, state) }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/dispatch/Mailbox.scala:283-294
  action settle: bool = all {
    state.consumer == InRun,
    or {
      state.dequeue == Moved,
      state.dequeue == NoDequeue and not(state.closed) and isAny(state, Buffered) and not(takesFront(state)),
    },
    state' = told(state, { ...handedOut(state), dequeue: if (state.dequeue == Moved) Settled else NoDequeue }),
  }

  // fraktor-added: the count of what was taken follows the length of the buffer.
  action publishMoved: bool = all {
    state.dequeue == Settled,
    state' = told(state, { ...state, shownMoved: state.moved, dequeue: NoDequeue }),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/dispatch/Mailbox.scala:303-312
  action lend: bool = all {
    state.consumer == InRun,
    state.dequeue == NoDequeue,
    not(state.closed),
    state' = told(state, { ...state, consumer: Lent }),
  }

  // fraktor-added: the run has handled its system messages.
  action takeBack: bool = all {
    state.consumer == Lent,
    state' = told(state, { ...state, consumer: InRun }),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/dispatch/Mailbox.scala:354-370
  action close: bool = all {
    not(state.closed),
    state' = told(state, closed(state)),
  }

  // fraktor-added: somebody reads the parked actor while the mailbox closes.
  action closeWhileBorrowed: bool = all {
    not(state.closed),
    state.consumer == Parked,
    state' = told({ ...state, consumer: InRun }, restRouted(closedAroundABorrow(state))),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/dispatch/Mailbox.scala:420
  action glance: bool = {
    val isFound = isAny(state, Incoming) or isAny(state, Front)
    all {
      state.look != ListsWereEmpty,
      state.look != HeldWasZero,
      state' = told(state, { ...sighting(state), look: if (isFound) SaidYes else ListsWereEmpty }),
    }
  }

  // fraktor-added: the second step of a look.
  action lookAtHeld: bool = all {
    state.look == ListsWereEmpty,
    state' = told(state, answered(state, not(state.closed) and (state.held.length > 0 or state.held.isTaking))),
  }

  // fraktor-added: next-state relation of the model.
  action step: bool = any {
    { nondet e = ENVELOPES.oneOf() countSent(e) },
    { nondet e = ENVELOPES.oneOf() push(e) },
    unstash,
    startRun,
    endRun,
    announce,
    move,
    settle,
    publishMoved,
    lend,
    takeBack,
    close,
    closeWhileBorrowed,
    glance,
    lookAtHeld,
  }

  // fraktor-added: negative control, the consumer takes `incoming` before it says so.
  action mutantTakeBeforeAnnounce: bool = all {
    state.consumer == InRun,
    state.dequeue == NoDequeue,
    not(state.closed),
    takesIncoming(state),
    state' = told(state, movedFrom(state, FromIncoming)),
  }

  // fraktor-added: negative control, the consumer takes `front` before it says so.
  action mutantSpliceBeforeAnnounce: bool = all {
    state.consumer == InRun,
    state.dequeue == NoDequeue,
    not(state.closed),
    takesFront(state),
    state' = told(state, movedFrom(state, FromFront)),
  }

  // fraktor-added: negative control, a look reads the length of the buffer first and the lists second.
  action mutantLookAtHeldFirst: bool =
    if (state.look == HeldWasZero) state' = told(state, answered(state, isAny(state, Incoming) or isAny(state, Front)))
    else all {
      state.look != ListsWereEmpty,
      state' = told(
        state,
        { ...sighting(state), look: if (state.held.length > 0 or state.held.isTaking) SaidYes else HeldWasZero },
      ),
    }

  // fraktor-added: negative control, the closer takes the buffer that a run has.
  action mutantCloserDrainsABufferInFlight: bool = all {
    not(state.closed),
    state.consumer == InRun,
    state' = told(state, withEach(closed(state), e => if (e.place == Buffered) { ...e, ends: e.ends + 1 } else e)),
  }

  // fraktor-added: negative control, a run drops its buffer when the mailbox has closed meanwhile.
  action mutantRunDropsItsRestAfterTheClose: bool = all {
    state.consumer == InRun,
    state.dequeue == NoDequeue,
    state.closed,
    isAny(state, Buffered),
    state' = told(state, restDropped(state)),
  }

  // fraktor-added: negative control, a borrower drops the actor with its buffer when the mailbox
  // has closed meanwhile.
  action mutantBorrowerDropsTheSeat: bool = all {
    not(state.closed),
    state.consumer == Parked,
    isAny(state, Buffered),
    state' = told({ ...state, consumer: InRun }, restDropped(closedAroundABorrow(state))),
  }

  // fraktor-added: negative control, a sender pushes before it counts.
  action mutantCountAfterThePush: bool = all {
    not(state.closed),
    state.e1.place == Unsent,
    state' = told(state, pushed(state, 1)),
  }

  // fraktor-added: negative control, the closer leaves the lent consumer to the run, so an actor
  // that stops itself drains `incoming` ahead of its buffer.
  action mutantCloserSkipsTheLentConsumer: bool = all {
    not(state.closed),
    state.consumer == Lent,
    isAny(state, Buffered),
    state' = told(state, { ...closed({ ...state, consumer: InRun }), consumer: Lent }),
  }

  // fraktor-added: the walks of `mutantTakeBeforeAnnounce`.
  action mutantStepTakeBeforeAnnounce: bool = any { step, mutantTakeBeforeAnnounce }

  // fraktor-added: the walks of `mutantSpliceBeforeAnnounce`.
  action mutantStepSpliceBeforeAnnounce: bool = any { step, mutantSpliceBeforeAnnounce }

  // fraktor-added: the walks of `mutantLookAtHeldFirst`.
  action mutantStepLookAtHeldFirst: bool = any { step, mutantLookAtHeldFirst }

  // fraktor-added: the walks of `mutantCloserDrainsABufferInFlight`.
  action mutantStepCloserDrainsABufferInFlight: bool = any { step, mutantCloserDrainsABufferInFlight }

  // fraktor-added: the walks of `mutantRunDropsItsRestAfterTheClose`.
  action mutantStepRunDropsItsRestAfterTheClose: bool = any { step, mutantRunDropsItsRestAfterTheClose }

  // fraktor-added: the walks of `mutantBorrowerDropsTheSeat`.
  action mutantStepBorrowerDropsTheSeat: bool = any { step, mutantBorrowerDropsTheSeat }

  // fraktor-added: the walks of `mutantCountAfterThePush`.
  action mutantStepCountAfterThePush: bool = any { step, mutantCountAfterThePush }

  // fraktor-added: the walks of `mutantCloserSkipsTheLentConsumer`.
  action mutantStepCloserSkipsTheLentConsumer: bool = any { step, mutantCloserSkipsTheLentConsumer }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/java/org/apache/pekko/dispatch/AbstractNodeQueue.java:120-129
  val countIsAnUpperBound: bool = state.closed or shownCount(state) >= countOf(state, isQueued)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/dispatch/Mailbox.scala:388-393
  val countIsExactAtRest: bool = or {
    state.closed,
    state.dequeue != NoDequeue,
    isAny(state, Counted),
    shownCount(state) == countOf(state, isQueued),
  }

  // fraktor-added: a look says "empty" only when no envelope was there from its start to its end.
  val lookMissesNothing: bool = not(state.lookMissed)

  // fraktor-added: the promises, and the rules that the induction needs. The contract has the
  // order, the close and that each envelope ends once.
  val invariant: bool = and {
    contract::contractHolds(state.seen),
    countIsAnUpperBound,
    countIsExactAtRest,
    lookMissesNothing,
    inductive(state),
  }

  // fraktor-added: the lists are empty and the buffer is not published yet, but the look finds out.
  run aLookMeetsATakeTest = startAtRest
    .then(countSent(1)).then(push(1)).then(startRun).then(announce).then(move)
    .then(glance).expect(state.look == ListsWereEmpty and state.e1.place == Buffered)
    .then(lookAtHeld).expect(state.look == SaidYes and shownCount(state) == 1 and invariant)
    .then(settle).then(publishMoved).then(glance).then(lookAtHeld)
    .expect(state.look == SaidNo and shownCount(state) == 0 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/Stash.scala:245-250
  run anUnstashGoesAheadTest = startInRun
    .then(settle).then(publishMoved).then(unstash)
    .expect(state.e1.exit == 1 and state.e2.place == Buffered and shownCount(state) == 2)
    .then(announce).expect(shownCount(state) == 2)
    .then(move).then(settle).then(publishMoved)
    .expect(state.e3.exit == 2 and state.e2.place == Buffered and shownCount(state) == 1 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/dispatch/Mailbox.scala:354-370
  run aStopFromInsideDrainsInOrderTest = startInRun
    .then(settle).then(publishMoved).then(countSent(3)).then(push(3)).then(lend).then(close)
    .expect(state.e1.exit == 1 and state.e2.exit == 2 and state.e3.exit == 3 and state.consumer == Gone and invariant)

  // fraktor-added: what is unstashed goes ahead of the buffer in a drain as well.
  run aStopAfterAnUnstashDrainsInOrderTest = startInRun
    .then(settle).then(publishMoved).then(lend).then(unstash).then(close)
    .expect(state.e3.exit == 2 and state.e2.exit == 3 and invariant)

  // fraktor-added: a run in flight brings the rest of its buffer to dead letters.
  run aCloseMeetsARunTest = startInRun
    .then(countSent(3)).then(close).then(push(3)).then(settle).then(publishMoved)
    .expect(state.e3.place == Refused and state.e1.place == HandedOut and state.e2.place == Buffered)
    .then(endRun)
    .expect(state.e2.place == Drained and state.e2.ends == 1 and state.consumer == Gone and invariant)

  // fraktor-added: a borrower brings the buffer to dead letters.
  run aCloseMeetsABorrowTest = startInRun
    .then(settle).then(publishMoved).then(endRun).then(closeWhileBorrowed)
    .expect(state.e2.place == Drained and state.e2.exit == 2 and invariant)

  // fraktor-added: a list that the close empties after the announcement gives the consumer nothing.
  run aCloseMeetsAnAnnouncedTakeTest = startAtRest
    .then(countSent(1)).then(push(1)).then(startRun).then(announce).then(close).then(move).then(settle)
    .then(publishMoved).then(endRun)
    .expect(state.e1.place == Drained and state.left == 1 and invariant)

  // fraktor-added: the negative control hides the envelope from the look.
  run mutantTakeBeforeAnnounceTest = startAtRest
    .then(countSent(1)).then(push(1)).then(startRun).then(mutantTakeBeforeAnnounce).then(glance).then(lookAtHeld)
    .expect(state.lookMissed and state.e1.place == Buffered and not(invariant))

  // fraktor-added: the negative control hides the unstashed envelope from the look.
  run mutantSpliceBeforeAnnounceTest = startAtRest
    .then(startRun).then(unstash).then(mutantSpliceBeforeAnnounce).then(glance).then(lookAtHeld)
    .expect(state.lookMissed and state.e3.place == Buffered and not(invariant))

  // fraktor-added: the envelope moves behind the look of the negative control.
  run mutantLookAtHeldFirstTest = startAtRest
    .then(countSent(1)).then(push(1)).then(startRun).then(mutantLookAtHeldFirst).then(announce).then(move)
    .then(mutantLookAtHeldFirst)
    .expect(state.lookMissed and state.e1.place == Buffered and not(invariant))

  // fraktor-added: the negative control ends envelope 2 at the close, and the run ends it again.
  run mutantCloserDrainsABufferInFlightTest = startInRun
    .then(settle).then(publishMoved).then(mutantCloserDrainsABufferInFlight).then(endRun)
    .expect(state.e2.ends == 2 and not(invariant))

  // fraktor-added: the negative control loses envelope 2.
  run mutantRunDropsItsRestAfterTheCloseTest = startInRun
    .then(settle).then(publishMoved).then(close).then(mutantRunDropsItsRestAfterTheClose)
    .expect(state.e2.place == Lost and not(invariant))

  // fraktor-added: the negative control loses envelope 2.
  run mutantBorrowerDropsTheSeatTest = startInRun
    .then(settle).then(publishMoved).then(endRun).then(mutantBorrowerDropsTheSeat)
    .expect(state.e2.place == Lost and not(invariant))

  // fraktor-added: the negative control has an envelope on the queue that no count tells.
  run mutantCountAfterThePushTest = startAtRest
    .then(mutantCountAfterThePush)
    .expect(shownCount(state) == 0 and state.e1.place == Incoming and not(invariant))

  // fraktor-added: with the negative control, envelope 3 leaves before envelope 2.
  run mutantCloserSkipsTheLentConsumerTest = startInRun
    .then(settle).then(publishMoved).then(countSent(3)).then(push(3)).then(lend).then(mutantCloserSkipsTheLentConsumer)
    .expect(state.e3.exit == 2 and state.e2.exit == 0 and not(invariant))
}
