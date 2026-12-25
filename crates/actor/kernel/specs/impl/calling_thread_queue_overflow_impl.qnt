// SPDX-License-Identifier: Apache-2.0
// spec-kind: impl
//
// Clean-room model of the overflow beside the bounded queues of a
// calling-thread mailbox (`CallingThreadQueue` in
// `crates/actor/kernel/src/kernel/dispatch/calling_thread/per_thread_queue.rs`,
// #2894, #2890, Apache Pekko v2.0.0
// `testkit/.../CallingThreadDispatcher.scala:109-133`, `:209-221`):
//   - Contexts 1, 2 and 3 each have a queue with room for one envelope
//     (`q1`, `q2`, `q3`; 0 is an empty queue). Context 3 only sends, so it
//     has no overflow.
//   - A gather moves what waits in the other contexts behind what waits in its
//     own. What the own queue refuses goes to the overflow of the context
//     (`overflow1`, `overflow2`), and the overflow goes into the queue before
//     any later envelope does.
//   - `classified` lists the envelopes classified in the last step, and
//     `stale` the waiting ones whose last classification came from the queue
//     of another context.
//   - `handed` and `refused` name the envelope that the last step handed to the
//     actor or back to its sender; 0 is none.
//
// Broken modes (negative controls):
//   - `BypassOverflow` (#2894): a gather puts envelopes into an empty own queue
//     although older ones wait in the overflow.
//   - `ReclassifyOnSpill` (#2890): the overflow is classified again on its way
//     into the queue of its own context.
//   - `KeepForeignClassification`: a gather keeps the classification that the
//     queue of the other context gave the envelopes of its overflow.
//   - `SplitLines`: a gather takes the queues of all other contexts before
//     their overflow, so another context's envelope comes between the two.
//
// `quint verify` proves `invariant` by induction, in
// `calling_thread_queue_overflow_induction` below.
module calling_thread_queue_overflow_impl {
  import calling_thread_queue_overflow_rules as contract from "../boundary/calling_thread_queue_overflow_boundary"

  type Mode = Fixed | BypassOverflow | ReclassifyOnSpill | KeepForeignClassification | SplitLines

  type State = {
    mode: Mode,
    sent: int,
    q1: int,
    q2: int,
    q3: int,
    overflow1: List[int],
    overflow2: List[int],
    classified: List[int],
    stale: Set[int],
    handed: int,
    refused: int,
  }

  // What waits in one context.
  type Waiting = { queue: int, overflow: List[int] }

  pure val MESSAGES = 3

  var s: State
  var seen: contract::Contract

  action initWith(mode: Mode): bool = all {
    s' = {
      mode: mode,
      sent: 0,
      q1: 0,
      q2: 0,
      q3: 0,
      overflow1: [],
      overflow2: [],
      classified: [],
      stale: Set(),
      handed: 0,
      refused: 0,
    },
    seen' = contract::fresh,
  }

  action init = initWith(Fixed)

  action initBypassOverflow = initWith(BypassOverflow)

  action initReclassifyOnSpill = initWith(ReclassifyOnSpill)

  action initKeepForeignClassification = initWith(KeepForeignClassification)

  action initSplitLines = initWith(SplitLines)

  pure def queued(id: int): List[int] = if (id == 0) [] else [id]

  pure def lineOf(w: Waiting): List[int] = queued(w.queue).concat(w.overflow)

  pure def waitingIn(state: State, context: int): Waiting =
    if (context == 1) { queue: state.q1, overflow: state.overflow1 }
    else if (context == 2) { queue: state.q2, overflow: state.overflow2 }
    else { queue: state.q3, overflow: [] }

  pure def withWaiting(state: State, context: int, w: Waiting): State =
    if (context == 1) { ...state, q1: w.queue, overflow1: w.overflow }
    else if (context == 2) { ...state, q2: w.queue, overflow2: w.overflow }
    else { ...state, q3: w.queue }

  // The oldest of the overflow goes into the queue when there is room.
  pure def spill(w: Waiting): Waiting =
    if (w.queue == 0 and w.overflow != []) { queue: w.overflow.head(), overflow: w.overflow.tail() } else w

  pure def appendGathered(mode: Mode, own: Waiting, moved: List[int]): Waiting =
    if (moved == []) own
    else if (own.queue != 0) { ...own, overflow: own.overflow.concat(moved) }
    else if (mode == BypassOverflow) { queue: moved.head(), overflow: own.overflow.concat(moved.tail()) }
    else spill({ ...own, overflow: own.overflow.concat(moved) })

  action send(context: int): bool = {
    val id = s.sent + 1
    val before = waitingIn(s, context)
    val spilled = spill(before)
    val accepted = spilled.queue == 0
    val after = if (accepted) { ...spilled, queue: id } else spilled
    val again =
      if (s.mode == ReclassifyOnSpill and before.queue == 0 and before.overflow != []) [before.overflow.head()] else []
    val classified = [id].concat(again)
    all {
      s.sent < MESSAGES,
      s' = {
        ...withWaiting(s, context, after),
        sent: id,
        classified: classified,
        handed: 0,
        refused: if (accepted) 0 else id,
      },
      seen' = contract::observeSend(seen, context, id, accepted, lineOf(after), classified),
    }
  }

  action dequeue(context: int): bool = {
    val before = waitingIn(s, context)
    val after =
      if (before.queue != 0) { ...before, queue: 0 } else { ...before, overflow: before.overflow.tail() }
    val id = if (before.queue != 0) before.queue else before.overflow.head()
    all {
      lineOf(before) != [],
      s' = {
        ...withWaiting(s, context, after),
        classified: [],
        stale: s.stale.exclude(Set(id)),
        handed: id,
        refused: 0,
      },
      seen' = contract::observeDequeue(seen, context, id, lineOf(after)),
    }
  }

  // Contexts 1 and 2 gather. The other one of the two may have overflow, and context 3 has none.
  action gather(context: int): bool = {
    val other = waitingIn(s, 3 - context)
    val moved =
      if (s.mode == SplitLines) queued(other.queue).concat(queued(s.q3)).concat(other.overflow)
      else lineOf(other).concat(queued(s.q3))
    val after = appendGathered(s.mode, waitingIn(s, context), moved)
    val keeps = s.mode == KeepForeignClassification
    val classified = if (keeps) queued(other.queue).concat(queued(s.q3)) else moved
    val nothing = { queue: 0, overflow: [] }
    all {
      moved != [],
      s' = {
        ...withWaiting(withWaiting(withWaiting(s, 3, nothing), 3 - context, nothing), context, after),
        classified: classified,
        stale: if (keeps) s.stale.union(other.overflow.indices().map(i => other.overflow.nth(i))) else s.stale,
        handed: 0,
        refused: 0,
      },
      seen' = contract::observeGather(seen, context, lineOf(after), classified),
    }
  }

  action send1: bool = send(1)
  action send2: bool = send(2)
  action send3: bool = send(3)
  action dequeue1: bool = dequeue(1)
  action dequeue2: bool = dequeue(2)
  action gather1: bool = gather(1)
  action gather2: bool = gather(2)

  action idle: bool = all {
    s.sent == MESSAGES,
    lineOf(waitingIn(s, 1)) == [],
    lineOf(waitingIn(s, 2)) == [],
    s.q3 == 0,
    s' = s,
    seen' = seen,
  }

  action step = any {
    send1,
    send2,
    send3,
    dequeue1,
    dequeue2,
    gather1,
    gather2,
    idle,
  }

  invariant contractKept = contract::contractHolds(seen, s.stale)
  val linesAgree = all {
    lineOf(waitingIn(s, 1)) == seen.line1,
    lineOf(waitingIn(s, 2)) == seen.line2,
    queued(s.q3) == seen.line3,
  }
  val invariant = all {
    contractKept,
    linesAgree,
  }

  // Entry `i` of an overflow, or 0 when nothing waits there.
  pure def entry(overflow: List[int], i: int): int = if (i < overflow.length()) overflow.nth(i) else 0

  // The overflow with these envelopes, where 0 is none.
  pure def overflowOf(first: int, second: int): List[int] =
    if (first == 0) [] else if (second == 0) [first] else [first, second]

  pure def one(isHere: bool): int = if (isHere) 1 else 0

  // Every envelope that waits was sent and waits in one place only. The overflow
  // of a context keeps at most two of the three envelopes, because a gather
  // leaves the queue of its context full.
  val waitsOnce = {
    val first1 = entry(s.overflow1, 0)
    val second1 = entry(s.overflow1, 1)
    val first2 = entry(s.overflow2, 0)
    val second2 = entry(s.overflow2, 1)
    val sent = s.sent
    all {
      0 <= sent and sent <= MESSAGES,
      s.overflow1 == overflowOf(first1, second1),
      s.overflow2 == overflowOf(first2, second2),
      0 <= s.q1 and s.q1 <= sent,
      0 <= s.q2 and s.q2 <= sent,
      0 <= s.q3 and s.q3 <= sent,
      0 <= first1 and first1 <= sent,
      0 <= second1 and second1 <= sent,
      0 <= first2 and first2 <= sent,
      0 <= second2 and second2 <= sent,
      1.to(MESSAGES).forall(id =>
        one(s.q1 == id) + one(s.q2 == id) + one(s.q3 == id) + one(first1 == id) + one(second1 == id)
          + one(first2 == id) + one(second2 == id) <= 1),
    }
  }

  // Any envelopes in any places, with a contract that was kept so far. No step
  // reads `classified`, `handed` or `refused`, so one value stands for all.
  action initAnywhere(mode: Mode): bool = {
    nondet sent = 0.to(MESSAGES).oneOf()
    nondet q1 = 0.to(MESSAGES).oneOf()
    nondet q2 = 0.to(MESSAGES).oneOf()
    nondet q3 = 0.to(MESSAGES).oneOf()
    nondet first1 = 0.to(MESSAGES).oneOf()
    nondet second1 = 0.to(MESSAGES).oneOf()
    nondet first2 = 0.to(MESSAGES).oneOf()
    nondet second2 = 0.to(MESSAGES).oneOf()
    val overflow1 = overflowOf(first1, second1)
    val overflow2 = overflowOf(first2, second2)
    all {
      s' = {
        mode: mode,
        sent: sent,
        q1: q1,
        q2: q2,
        q3: q3,
        overflow1: overflow1,
        overflow2: overflow2,
        classified: [],
        stale: Set(),
        handed: 0,
        refused: 0,
      },
      seen' = {
        line1: queued(q1).concat(overflow1),
        line2: queued(q2).concat(overflow2),
        line3: queued(q3),
        orderKept: true,
        classifiedOnce: true,
      },
    }
  }

  // 1 waits in the queue of context 1 and 2 in its overflow; 1 is handed over, and 3 is gathered.
  action gatherBehindOverflow(mode: Mode): bool =
    initWith(mode).then(send1).then(send2).then(gather1).then(dequeue1).then(send2).then(gather1)

  // 1 waits in the queue of context 2, 2 in its overflow, and 3 in the queue of context 3.
  action gatherForeignOverflow(mode: Mode): bool =
    initWith(mode).then(send2).then(send3).then(gather2).then(send3).then(gather1)

  // 2 waits in the overflow of context 1, whose queue is empty, when context 1 sends 3.
  action sendBehindOverflow(mode: Mode): bool =
    initWith(mode).then(send1).then(send2).then(gather1).then(dequeue1).then(send1)

  run gatherKeepsOlderOverflowFirstTest =
    gatherBehindOverflow(Fixed)
      .expect(s.q1 == 2 and s.overflow1 == [3] and s.classified == [3] and invariant)
      .then(dequeue1)
      .expect(s.handed == 2 and invariant)
      .then(dequeue1)
      .expect(s.handed == 3 and invariant)

  run gatherTakesWholeLinesAndClassifiesThemTest =
    gatherForeignOverflow(Fixed)
      .expect(s.q1 == 1 and s.overflow1 == [2, 3] and s.classified == [1, 2, 3] and s.stale == Set() and invariant)

  run spillKeepsTheClassificationTest =
    sendBehindOverflow(Fixed)
      .expect(s.q1 == 2 and s.overflow1 == [] and s.refused == 3 and s.classified == [3] and invariant)

  run bypassOverflowBreaksTheOrderTest =
    gatherBehindOverflow(BypassOverflow)
      .expect(s.q1 == 3 and s.overflow1 == [2] and not(seen.orderKept) and not(contractKept))

  run reclassifyOnSpillBreaksTheContractTest =
    sendBehindOverflow(ReclassifyOnSpill)
      .expect(s.classified == [3, 2] and not(seen.classifiedOnce) and not(contractKept))

  run keepForeignClassificationBreaksTheContractTest =
    gatherForeignOverflow(KeepForeignClassification)
      .expect(s.classified == [1, 3] and s.stale == Set(2) and not(contractKept))

  run splitLinesBreaksTheOrderTest =
    gatherForeignOverflow(SplitLines)
      .expect(s.q1 == 1 and s.overflow1 == [3, 2] and not(seen.orderKept) and not(contractKept))
}

// The proof by induction that `quint verify` checks: the first state keeps
// `inductive`, and one step from any state that keeps it leads to a state that
// keeps it. `invariant` thus holds after any number of steps, and the states of
// #2894 (an empty queue with older overflow) and #2890 (overflow that spills or
// moves to another context) are among the starts.
module calling_thread_queue_overflow_induction {
  import calling_thread_queue_overflow_impl as queue

  // The trace has started in any state, and has not taken its step.
  var isAnywhere: bool

  val inductive = all {
    queue::s.mode == queue::Fixed,
    queue::waitsOnce,
    queue::invariant,
  }

  action init = any {
    all { isAnywhere' = false, queue::init },
    all { isAnywhere' = true, queue::initAnywhere(queue::Fixed) },
  }

  action step = all { isAnywhere, inductive, isAnywhere' = false, queue::step }

  // The contract, which every start keeps as well, and `isAnywhere or
  // inductive`. The checker takes the parts of a `forall` one by one, which is
  // quicker.
  val invariant = all {
    queue::contractKept,
    (if (isAnywhere) Set() else Set(true)).forall(_ => inductive),
  }
}
