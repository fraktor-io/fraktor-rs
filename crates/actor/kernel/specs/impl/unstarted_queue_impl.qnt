// SPDX-License-Identifier: Apache-2.0
// spec-kind: impl
// #95, #2528, #2439: the mailbox of an attached actor moves what it kept to
// the queue that its guardian has built, while senders send (both re-entrantly
// from inside a custom queue and from external threads) and the mailbox may
// close without waiting.
//
// Until the guardian takes its turn, the mailbox keeps what it is sent in an
// unbounded buffer. The guardian builds the real queue and moves the kept
// messages there (`UnstartedQueue::build_and_move`):
//
//   beginMove         : builds the real queue, enters the re-entrant move lock,
//                       publishes the real queue, and pops the first kept
//                       message (or finishes immediately if empty or closed).
//   putOnTheQueue     : puts the message in hand onto the real queue. The
//                       custom queue may send a system message or a normal
//                       message to its own mailbox from here without
//                       deadlocking.
//   send              : a normal message sent while nobody holds the move lock.
//   reentrantSend     : a normal message sent by the same guardian thread from
//                       inside the custom queue re-enters the move lock
//                       immediately and appends to the buffer in FIFO order
//                       (or is refused at once if the mailbox closed).
//   startExternalSend : a normal message sent from another thread while the
//                       move holds the re-entrant lock waits for the move lock
//                       to release, whether the mailbox is open or closed. It
//                       then lands behind all moved messages (or goes to dead
//                       letters if the mailbox closed).
//   advanceMove       : loops to the next buffered message, or settles onto
//                       the real queue and releases the move lock (leaving
//                       `settled` false if the mailbox closed).
//
// A close is two steps (`close`, `drain`), and neither waits on the move lock
// or any sender. What follows the move, when sends go straight to the real
// queue, is in `mailbox_closing_queue.qnt`.
//
// Pekko v2.0.0 (commit 9fbd2283b1cf701c90a1223bf621942c191db61f):
// - `UnstartedCell.replaceWith` moves the kept messages in FIFO order
//   (`actor/src/main/scala/org/apache/pekko/actor/RepointableActorRef.scala:224-250`)
//   under a `ReentrantLock` (`:214`) that `sendMessage` (`:267-290`) waits for
//   up to `unstarted-push-timeout` (`actor/src/main/resources/reference.conf:145`).
//   `point` starts the new cell before it calls `replaceWith` (`:112-135`), so
//   the actor can end during the move. `sendMessage` takes the lock before it
//   looks at the cell, so a sender waits then as well (#4086).
//   Because the lock is re-entrant, a custom queue calling back on the moving
//   thread re-enters immediately and appends to the buffer.
// - `Mailbox.cleanUp` drains a closed mailbox outside every lock
//   (`actor/src/main/scala/org/apache/pekko/dispatch/Mailbox.scala:354-370`).
//
// Changed on purpose:
// - `UnstartedQueue::drain` drains `real` and `buffer` without waiting on the
//   re-entrant move lock, so `close` never blocks on a custom queue. On
//   non-blocking (`no_std`) hosts without context IDs or wait signals, the
//   move buffers concurrent sends without holding a lock across the real queue
//   (no counterpart in Pekko).
// - A closed mailbox refuses a re-entrant send at once. Pekko appends it to the
//   queue of the `UnstartedCell` (`:267-275`), and the loop of `replaceWith`
//   sends it to the ended cell (`:242-246`). It is a dead letter both ways.
// - This model caps concurrent external waiting senders to one so wakeup order
//   after releasing the move lock is deterministic during replay; the timeout
//   branch is tested directly in `unstarted_queue_test.rs`.
module unstarted_queue {
  import mailbox_queue_rules as contract from "../boundary/mailbox_queue_boundary"

  // Integers and one record per message, because Apalache is slow on tagged
  // unions, maps and lists.

  // Where a message is.
  type Stage = int
  pure val Unsent: Stage = 0
  // Waiting in `UnstartedQueue::buffer`.
  pure val InBuffer: Stage = 1
  // Popped by the guardian and about to be offered to the real queue.
  pure val InHand: Stage = 2
  // Blocked on `move_lock` from an external sender thread during the move.
  pure val WaitingForLock: Stage = 3
  // On the real queue.
  pure val Queued: Stage = 4
  pure val Handled: Stage = 5
  pure val Drained: Stage = 6
  pure val Refused: Stage = 7

  // A message, its position in its stage, and its acceptance order (0 until accepted).
  type Message = { stage: Stage, place: int, order: int }

  type Guardian = int
  pure val Waiting: Guardian = 0
  pure val Moving: Guardian = 1
  pure val Done: Guardian = 2

  type Closer = int
  pure val Open: Closer = 0
  // The status is closed and the queue is not drained yet.
  pure val Closing: Closer = 1
  pure val Closed: Closer = 2

  // What the mailbox said to the last system message of its own queue.
  type Answer = int
  pure val NotAsked: Answer = 0
  pure val Taken: Answer = 1
  pure val TurnedAway: Answer = 2
  // The queue waits for a lock that its caller holds.
  pure val NoAnswer: Answer = 3

  type Mode = int
  pure val Normal: Mode = 0
  pure val OvertakeTheMove: Mode = 1
  pure val ForgetWaitingExternal: Mode = 2
  pure val SettleOnceClosed: Mode = 3
  pure val PutInsideTheGate: Mode = 4
  pure val DropReentrantSend: Mode = 5
  pure val RefuseWithoutTheLock: Mode = 6
  pure val replayMode = Normal

  type Action =
    | Init
    | Send({ m: int })
    | StartExternalSend({ m: int })
    | ReentrantSend({ m: int })
    | BeginMove
    | Put
    | AdvanceMove
    | Close
    | Drain
    | Take

  var lastAction: Action
  var m1: Message
  var m2: Message
  var m3: Message
  var accepted: int
  var guardian: Guardian
  // When `guardian == Moving`: true when paused before `real.enqueue`, false
  // when paused right after `real.enqueue` (where re-entrant sends may occur).
  var atPut: bool
  // Whether sends go straight to the real queue without entering `move_lock`.
  var settled: bool
  var closer: Closer
  // Whether the current target queue (`buffer` before move, `real` once built)
  // has been closed by a drain.
  var queueClosed: bool
  var answer: Answer
  var seen: contract::Contract

  // What the contract has seen before the first action.
  pure val nothingSeen: contract::Contract = contract::fresh

  pure def countStage(e1: Message, e2: Message, e3: Message, stage: Stage): int =
    (if (e1.stage == stage) 1 else 0) + (if (e2.stage == stage) 1 else 0) + (if (e3.stage == stage) 1 else 0)

  def howMany(stage: Stage): int = countStage(m1, m2, m3, stage)

  pure val unsent: Message = { stage: Unsent, place: 0, order: 0 }
  pure def makeRefused(e: Message): Message = { stage: Refused, place: 0, order: e.order }

  pure def pairInOrder(earlier: Message, later: Message): bool =
    (earlier.order > 0 and earlier.order < later.order) implies and {
      earlier.stage == later.stage and later.place > 0 implies earlier.place < later.place,
      later.stage == Queued implies earlier.stage != InBuffer and earlier.stage != InHand,
      later.stage == Handled implies earlier.stage == Handled,
      later.stage == InHand implies earlier.stage != InBuffer,
    }

  pure def fifoHolds(e1: Message, e2: Message, e3: Message): bool = and {
    pairInOrder(e1, e2), pairInOrder(e2, e1),
    pairInOrder(e2, e3), pairInOrder(e3, e2),
    pairInOrder(e1, e3), pairInOrder(e3, e1),
  }

  pure def track(
    c: contract::Contract,
    e1: Message,
    e2: Message,
    e3: Message,
    nextGuardian: Guardian,
    nextCloser: Closer,
    nextAnswer: Answer,
  ): contract::Contract = {
    val queuedCount = countStage(e1, e2, e3, Queued) + countStage(e1, e2, e3, InBuffer)
    val refusalOk = countStage(e1, e2, e3, Refused) > 0 implies nextCloser != Open
    val drainEmptyOk = and {
      nextGuardian == Done implies (
        countStage(e1, e2, e3, InBuffer) == 0
        and countStage(e1, e2, e3, InHand) == 0
        and countStage(e1, e2, e3, WaitingForLock) == 0
      ),
      nextCloser == Closed implies (countStage(e1, e2, e3, Queued) == 0 and countStage(e1, e2, e3, InBuffer) == 0),
    }
    contract::observe(
      c,
      nextCloser != Open,
      nextCloser == Closed and nextGuardian == Done,
      queuedCount,
      0,
      nextAnswer == NoAnswer,
      fifoHolds(e1, e2, e3),
      refusalOk,
      true,
      drainEmptyOk,
    )
  }

  action init = all {
    lastAction' = Init,
    m1' = unsent,
    m2' = unsent,
    m3' = unsent,
    accepted' = 0,
    guardian' = Waiting,
    atPut' = false,
    settled' = false,
    closer' = Open,
    queueClosed' = false,
    answer' = NotAsked,
    seen' = contract::fresh,
  }

  def nextUnsent(m: int): bool =
    if (m == 1) m1.stage == Unsent
    else if (m == 2) m1.stage != Unsent and m2.stage == Unsent
    else m2.stage != Unsent and m3.stage == Unsent

  // ---- senders -------------------------------------------------------------

  // A send while nobody holds `move_lock`, which the sender enters without
  // waiting (`RepointableActorRef.scala:267-290`).
  action send(m: int, mode: Mode): bool = {
    val refuses = if (settled) queueClosed else closer != Open
    val nextAccepted = if (refuses) accepted else accepted + 1
    val sent =
      if (refuses) { stage: Refused, place: 0, order: 0 }
      else if (guardian == Waiting) { stage: InBuffer, place: howMany(InBuffer) + 1, order: nextAccepted }
      else { stage: Queued, place: howMany(Queued) + 1, order: nextAccepted }
    val e1 = if (m == 1) sent else m1
    val e2 = if (m == 2) sent else m2
    val e3 = if (m == 3) sent else m3
    all {
      guardian != Moving,
      nextUnsent(m),
      mode == mode,
      lastAction' = Send({ m: m }),
      m1' = e1, m2' = e2, m3' = e3,
      accepted' = nextAccepted,
      guardian' = guardian, atPut' = atPut, settled' = settled,
      closer' = closer, queueClosed' = queueClosed, answer' = answer,
      seen' = track(seen, e1, e2, e3, guardian, closer, answer),
    }
  }

  // An external thread sends while the guardian holds `move_lock`
  // (`RepointableActorRef.scala:214, 224-250`): it waits on `move_lock` until
  // the move releases it. A closed mailbox changes nothing about that, because
  // the sender takes the lock before it looks (`:112-135`, `:267-290`).
  action startExternalSend(m: int, mode: Mode): bool = {
    val overtakes = mode == OvertakeTheMove
    val refusesAtOnce = mode == RefuseWithoutTheLock and closer != Open
    val nextAccepted = if (overtakes) accepted + 1 else accepted
    val sent =
      if (overtakes) { stage: Queued, place: howMany(Queued) + 1, order: nextAccepted }
      else if (refusesAtOnce) { stage: Refused, place: 0, order: 0 }
      else { stage: WaitingForLock, place: 1, order: 0 }
    val e1 = if (m == 1) sent else m1
    val e2 = if (m == 2) sent else m2
    val e3 = if (m == 3) sent else m3
    all {
      guardian == Moving,
      howMany(WaitingForLock) == 0,
      nextUnsent(m),
      lastAction' = StartExternalSend({ m: m }),
      m1' = e1, m2' = e2, m3' = e3,
      accepted' = nextAccepted,
      guardian' = guardian, atPut' = atPut, settled' = settled,
      closer' = closer, queueClosed' = queueClosed, answer' = answer,
      seen' = track(seen, e1, e2, e3, guardian, closer, answer),
    }
  }

  // A custom queue sends a normal message to its own mailbox on the moving
  // guardian thread: `move_lock` is re-entrant (`RepointableActorRef.scala:214`),
  // so it enters immediately, also while an external sender waits. An open
  // mailbox appends the message to `buffer` in FIFO order (`:267-275`), and a
  // closed one refuses it.
  action reentrantSend(m: int, mode: Mode): bool = {
    val refuses = mode == DropReentrantSend or closer != Open
    val nextAccepted = if (refuses) accepted else accepted + 1
    val sent =
      if (refuses) { stage: Refused, place: 0, order: 0 }
      else { stage: InBuffer, place: howMany(InBuffer) + 1, order: nextAccepted }
    val e1 = if (m == 1) sent else m1
    val e2 = if (m == 2) sent else m2
    val e3 = if (m == 3) sent else m3
    all {
      guardian == Moving,
      not(atPut),
      nextUnsent(m),
      lastAction' = ReentrantSend({ m: m }),
      m1' = e1, m2' = e2, m3' = e3,
      accepted' = nextAccepted,
      guardian' = guardian, atPut' = atPut, settled' = settled,
      closer' = closer, queueClosed' = queueClosed, answer' = answer,
      seen' = track(seen, e1, e2, e3, guardian, closer, answer),
    }
  }

  // ---- the guardian --------------------------------------------------------

  pure def popBuffer(e: Message): Message =
    if (e.stage != InBuffer) e
    else if (e.place == 1) { ...e, stage: InHand, place: 1 }
    else { ...e, place: e.place - 1 }

  pure def refuseBuffer(e: Message): Message =
    if (e.stage == InBuffer) makeRefused(e) else e

  action beginMove(mode: Mode): bool = {
    val buffered = howMany(InBuffer)
    val staysOpen = closer == Open
    val startsLoop = staysOpen and buffered > 0
    val nextGuardian = if (startsLoop) Moving else Done
    val nextAtPut = startsLoop
    val nextSettled = if (startsLoop) false else (staysOpen or mode == SettleOnceClosed)
    val e1 = if (startsLoop) popBuffer(m1) else if (staysOpen) m1 else refuseBuffer(m1)
    val e2 = if (startsLoop) popBuffer(m2) else if (staysOpen) m2 else refuseBuffer(m2)
    val e3 = if (startsLoop) popBuffer(m3) else if (staysOpen) m3 else refuseBuffer(m3)
    all {
      guardian == Waiting,
      lastAction' = BeginMove,
      m1' = e1, m2' = e2, m3' = e3,
      accepted' = accepted,
      guardian' = nextGuardian,
      atPut' = nextAtPut,
      settled' = nextSettled,
      closer' = closer,
      // Building the real queue installs a fresh open queue.
      queueClosed' = false,
      answer' = answer,
      seen' = track(seen, e1, e2, e3, nextGuardian, closer, answer),
    }
  }

  pure def putInHand(e: Message, qClosed: bool, nextPlace: int): Message =
    if (e.stage != InHand) e
    else if (qClosed) makeRefused(e)
    else { ...e, stage: Queued, place: nextPlace }

  action putOnTheQueue(mode: Mode): bool = {
    val nextPlace = howMany(Queued) + 1
    val e1 = putInHand(m1, queueClosed, nextPlace)
    val e2 = putInHand(m2, queueClosed, nextPlace)
    val e3 = putInHand(m3, queueClosed, nextPlace)
    val nextAnswer = if (mode == PutInsideTheGate) NoAnswer else if (closer == Open) Taken else TurnedAway
    all {
      guardian == Moving,
      atPut,
      lastAction' = Put,
      m1' = e1, m2' = e2, m3' = e3,
      accepted' = accepted,
      guardian' = Moving,
      atPut' = false,
      settled' = settled,
      closer' = closer,
      queueClosed' = queueClosed,
      answer' = nextAnswer,
      seen' = track(seen, e1, e2, e3, Moving, closer, nextAnswer),
    }
  }

  pure def wakeWaiter(e: Message, staysOpen: bool, forgets: bool, nextPlace: int, nextOrder: int): Message =
    if (e.stage != WaitingForLock or forgets) e
    else if (staysOpen) { stage: Queued, place: nextPlace, order: nextOrder }
    else { stage: Refused, place: 0, order: 0 }

  // Continues the move loop after `putOnTheQueue`:
  // - If closed, refuses remaining buffered messages and releases `move_lock`
  //   (waking any waiting external sender to be refused), leaving `settled` false.
  // - If open and more messages are in `buffer`, pops the next one into hand.
  // - If open and `buffer` is empty, marks `settled` and releases `move_lock`,
  //   letting any waiting external sender enqueue behind all moved messages.
  // The lock is released after the whole move (`RepointableActorRef.scala:224-250`),
  // and only then does the waiting sender look at the cell (`:267-290`).
  action advanceMove(mode: Mode): bool = {
    val staysOpen = closer == Open
    val buffered = howMany(InBuffer)
    val hasMore = staysOpen and buffered > 0
    val finishes = not(hasMore)
    val forgets = mode == ForgetWaitingExternal
    val hasWaiter = howMany(WaitingForLock) > 0
    val waiterAccepted = finishes and staysOpen and hasWaiter and not(forgets)
    val nextAccepted = if (waiterAccepted) accepted + 1 else accepted
    val nextPlace = howMany(Queued) + 1
    val nextGuardian = if (hasMore) Moving else Done
    val nextAtPut = hasMore
    val nextSettled = if (hasMore) false else staysOpen
    val e1 =
      if (hasMore) popBuffer(m1)
      else if (staysOpen) wakeWaiter(m1, true, forgets, nextPlace, nextAccepted)
      else wakeWaiter(refuseBuffer(m1), false, forgets, nextPlace, nextAccepted)
    val e2 =
      if (hasMore) popBuffer(m2)
      else if (staysOpen) wakeWaiter(m2, true, forgets, nextPlace, nextAccepted)
      else wakeWaiter(refuseBuffer(m2), false, forgets, nextPlace, nextAccepted)
    val e3 =
      if (hasMore) popBuffer(m3)
      else if (staysOpen) wakeWaiter(m3, true, forgets, nextPlace, nextAccepted)
      else wakeWaiter(refuseBuffer(m3), false, forgets, nextPlace, nextAccepted)
    all {
      guardian == Moving,
      not(atPut),
      lastAction' = AdvanceMove,
      m1' = e1, m2' = e2, m3' = e3,
      accepted' = nextAccepted,
      guardian' = nextGuardian,
      atPut' = nextAtPut,
      settled' = nextSettled,
      closer' = closer,
      queueClosed' = queueClosed,
      answer' = answer,
      seen' = track(seen, e1, e2, e3, nextGuardian, closer, answer),
    }
  }

  // ---- the close and the run -----------------------------------------------

  action close = all {
    closer == Open,
    lastAction' = Close,
    m1' = m1, m2' = m2, m3' = m3,
    accepted' = accepted,
    guardian' = guardian, atPut' = atPut, settled' = settled,
    closer' = Closing,
    queueClosed' = queueClosed,
    answer' = answer,
    seen' = track(seen, m1, m2, m3, guardian, Closing, answer),
  }

  pure def drainedMsg(e: Message, realLen: int): Message =
    if (e.stage == Queued) { ...e, stage: Drained }
    else if (e.stage == InBuffer) { ...e, stage: Drained, place: realLen + e.place }
    else e

  // The drain never waits for `move_lock` or for an in-hand message.
  action drain = {
    val realLen = howMany(Queued)
    val e1 = drainedMsg(m1, realLen)
    val e2 = drainedMsg(m2, realLen)
    val e3 = drainedMsg(m3, realLen)
    all {
      closer == Closing,
      lastAction' = Drain,
      m1' = e1, m2' = e2, m3' = e3,
      accepted' = accepted,
      guardian' = guardian, atPut' = atPut, settled' = settled,
      closer' = Closed,
      queueClosed' = true,
      answer' = TurnedAway,
      seen' = track(seen, e1, e2, e3, guardian, Closed, TurnedAway),
    }
  }

  pure def taken(e: Message, nextHandled: int): Message =
    if (e.stage != Queued) e
    else if (e.place == 1) { ...e, stage: Handled, place: nextHandled }
    else { ...e, place: e.place - 1 }

  // The actor starts once the move has ended.
  action takeFirst = {
    val nextHandled = howMany(Handled) + 1
    val e1 = taken(m1, nextHandled)
    val e2 = taken(m2, nextHandled)
    val e3 = taken(m3, nextHandled)
    all {
      guardian == Done,
      howMany(Queued) > 0,
      lastAction' = Take,
      m1' = e1, m2' = e2, m3' = e3,
      accepted' = accepted,
      guardian' = guardian, atPut' = atPut, settled' = settled,
      closer' = closer, queueClosed' = queueClosed, answer' = answer,
      seen' = track(seen, e1, e2, e3, guardian, closer, answer),
    }
  }

  action step = any {
    {
      nondet m = 1.to(3).oneOf()
      if (guardian == Moving)
        any {
          startExternalSend(m, replayMode),
          reentrantSend(m, replayMode),
        }
      else
        send(m, replayMode)
    },
    if (guardian == Waiting) beginMove(replayMode)
    else if (guardian == Moving and atPut) putOnTheQueue(replayMode)
    else advanceMove(replayMode),
    if (closer == Open) close else drain,
    takeFirst,
  }

  // ---- invariants ----------------------------------------------------------

  invariant contractKept = contract::contractHolds(seen)

  // Messages accepted in order leave in order.
  val firstInFirstOut = fifoHolds(m1, m2, m3)

  // Nothing remains buffered, in hand, or waiting once the move finishes, and
  // nothing remains queued once drained.
  val nothingLeftBehind = and {
    guardian == Done implies (
      howMany(InBuffer) == 0 and howMany(InHand) == 0 and howMany(WaitingForLock) == 0
    ),
    closer == Closed implies (howMany(Queued) == 0 and howMany(InBuffer) == 0),
  }

  val refusedOnlyOnceClosed = howMany(Refused) > 0 implies closer != Open

  // The mailbox answers its own queue, whoever called the queue.
  val theQueueGetsAnAnswer = answer != NoAnswer

  // A concurrent sender gets no answer before the move releases `move_lock`,
  // open mailbox or not (`RepointableActorRef.scala:214, 224-250, 267-290`).
  val externalSenderWaits = match lastAction {
    | StartExternalSend(sent) =>
      (if (sent.m == 1) m1 else if (sent.m == 2) m2 else m3).stage == WaitingForLock
    | _ => true
  }

  val invariant = all {
    contractKept,
    firstInFirstOut,
    nothingLeftBehind,
    refusedOnlyOnceClosed,
    theQueueGetsAnAnswer,
    externalSenderWaits,
  }

  // ---- runs ----------------------------------------------------------------

  pure def isAt(e: Message, stage: Stage, place: int): bool = e.stage == stage and e.place == place

  // An external send during the move waits on `move_lock` and lands behind
  // all moved messages, including a re-entrant send from the custom queue.
  run externalWaiterLandsBehindMovedAndReentrantTest =
    init.then(send(1, Normal)).then(beginMove(Normal)).then(startExternalSend(2, Normal))
      .then(putOnTheQueue(Normal)).then(reentrantSend(3, Normal))
      .expect(isAt(m1, Queued, 1) and isAt(m2, WaitingForLock, 1) and isAt(m3, InBuffer, 1) and invariant)
      .then(advanceMove(Normal)).then(putOnTheQueue(Normal)).then(advanceMove(Normal))
      .expect(isAt(m1, Queued, 1) and isAt(m3, Queued, 2) and isAt(m2, Queued, 3) and settled and invariant)
      .then(takeFirst).then(takeFirst).then(takeFirst)
      .expect(isAt(m1, Handled, 1) and isAt(m3, Handled, 2) and isAt(m2, Handled, 3) and invariant)

  // The drain never waits on `move_lock`: it drains what is on `real` and in
  // `buffer` while the guardian holds `move_lock`, and the guardian refuses
  // the in-hand message and wakes the waiting external sender to be refused.
  run aCloseDuringTheMoveDoesNotWaitTest =
    init.then(send(1, Normal)).then(send(2, Normal)).then(beginMove(Normal))
      .then(startExternalSend(3, Normal)).then(close).then(drain)
      .expect(isAt(m1, InHand, 1) and isAt(m2, Drained, 1) and isAt(m3, WaitingForLock, 1) and invariant)
      .then(putOnTheQueue(Normal)).expect(answer == TurnedAway and m1.stage == Refused and invariant)
      .then(advanceMove(Normal))
      .expect(m1.stage == Refused and isAt(m2, Drained, 1) and m3.stage == Refused and not(settled) and invariant)

  // A close starts between `put` and `advanceMove`: `advanceMove` sees closed,
  // refuses what waits, and leaves `real` for `drain`.
  run aMoveThatEndsDuringTheCloseTest =
    init.then(send(1, Normal)).then(beginMove(Normal)).then(putOnTheQueue(Normal))
      .then(reentrantSend(2, Normal)).then(close).then(advanceMove(Normal))
      .expect(isAt(m1, Queued, 1) and m2.stage == Refused and not(settled) and invariant)
      .then(send(3, Normal)).then(drain)
      .expect(isAt(m1, Drained, 1) and m2.stage == Refused and m3.stage == Refused and invariant)

  // The actor ended during the move. A concurrent sender still waits on
  // `move_lock` and is refused once the move releases it, while the guardian
  // thread re-enters the lock and is refused at once
  // (`RepointableActorRef.scala:112-135, 214, 224-250, 267-290`).
  run aSendAfterACloseDuringTheMoveIsRefusedTest =
    init.then(send(1, Normal)).then(beginMove(Normal)).then(close).then(startExternalSend(2, Normal))
      .expect(isAt(m2, WaitingForLock, 1) and invariant)
      .then(putOnTheQueue(Normal)).expect(answer == TurnedAway and isAt(m1, Queued, 1) and invariant)
      .then(reentrantSend(3, Normal))
      .expect(isAt(m2, WaitingForLock, 1) and m3.stage == Refused and invariant)
      .then(drain).expect(isAt(m1, Drained, 1) and isAt(m2, WaitingForLock, 1) and invariant)
      .then(advanceMove(Normal))
      .expect(isAt(m1, Drained, 1) and m2.stage == Refused and m3.stage == Refused and not(settled) and invariant)

  // The mailbox closed before its queue was built, which never takes over.
  run aCloseBeforeTheMoveLeavesNothingTest =
    init.then(send(1, Normal)).then(close).then(drain).then(beginMove(Normal)).then(send(2, Normal))
      .expect(isAt(m1, Drained, 1) and m2.stage == Refused and not(settled) and invariant)

  // The guardian starts between `close` and `drain`: refuses buffered messages.
  run aMoveThatBeginsDuringTheCloseTest =
    init.then(send(1, Normal)).then(close).then(beginMove(Normal)).then(drain).then(send(2, Normal))
      .expect(m1.stage == Refused and m2.stage == Refused and not(settled) and invariant)

  // ---- negative-control runs ----------------------------------------------

  run overtakeTheMoveTest =
    init.then(send(1, Normal)).then(beginMove(Normal)).expect(invariant)
      .then(startExternalSend(2, OvertakeTheMove))
      .expect(not(firstInFirstOut) and isAt(m1, InHand, 1) and isAt(m2, Queued, 1))

  run forgetWaitingExternalTest =
    init.then(send(1, Normal)).then(beginMove(Normal)).then(startExternalSend(2, Normal))
      .then(putOnTheQueue(Normal)).expect(invariant)
      .then(advanceMove(ForgetWaitingExternal))
      .expect(not(nothingLeftBehind) and isAt(m2, WaitingForLock, 1))

  // Nobody drains the queue of a closed mailbox again.
  run settleOnceClosedTest =
    init.then(close).then(drain).then(beginMove(SettleOnceClosed)).expect(invariant)
      .then(send(1, Normal)).expect(not(nothingLeftBehind) and isAt(m1, Queued, 1))

  // Holding a non-reentrant lock across the queue would leave callbacks unanswered.
  run putInsideTheGateTest =
    init.then(send(1, Normal)).then(beginMove(Normal)).expect(invariant)
      .then(putOnTheQueue(PutInsideTheGate))
      .expect(not(theQueueGetsAnAnswer) and isAt(m1, Queued, 1))

  // A non-reentrant lock would refuse or fail a re-entrant send from inside the custom queue.
  run dropReentrantSendTest =
    init.then(send(1, Normal)).then(beginMove(Normal)).then(putOnTheQueue(Normal)).expect(invariant)
      .then(reentrantSend(2, DropReentrantSend))
      .expect(not(refusedOnlyOnceClosed) and m2.stage == Refused)

  // A closed mailbox that answers before it takes `move_lock` has no counterpart
  // in Pekko (`RepointableActorRef.scala:267-290`).
  run refuseWithoutTheLockTest =
    init.then(send(1, Normal)).then(beginMove(Normal)).then(close).expect(invariant)
      .then(startExternalSend(2, RefuseWithoutTheLock))
      .expect(not(externalSenderWaits) and guardian == Moving and m2.stage == Refused)
}

// `invariant` is proved by induction (#3176): `facts` and `invariant` hold in `init`, and one step
// from any state that keeps both, reachable or not, keeps both. One step is enough for walks of
// every length.
module unstarted_queue_induction {
  import unstarted_queue as queue

  // The trace has started in any state, and has not taken its step.
  var isAnywhere: bool

  pure def isAccepted(e: queue::Message): bool = e.order > 0

  // The values that `anywhere` chooses from.
  pure def messageInRange(e: queue::Message): bool = and {
    e.stage.in(0.to(7)),
    e.place.in(0.to(3)),
    e.order.in(0.to(3)),
  }

  // What the stage of a message says about its place and its order.
  pure def messageShape(e: queue::Message): bool = and {
    e.stage == queue::Unsent implies e.place == 0 and e.order == 0,
    e.stage == queue::InHand implies e.place == 1,
    e.stage == queue::WaitingForLock implies e.place == 1 and e.order == 0,
    e.stage == queue::Refused implies e.place == 0,
    e.stage.in(Set(queue::InBuffer, queue::InHand, queue::Queued, queue::Handled, queue::Drained))
      implies isAccepted(e) and e.place > 0,
  }

  // The messages of a stage stand at the places from 1 on, without a gap.
  def noGap(stage: queue::Stage): bool = {
    val count = queue::howMany(stage)
    def stands(e: queue::Message): bool = e.stage == stage implies e.place <= count
    def apart(e: queue::Message, other: queue::Message): bool =
      e.stage == stage and other.stage == stage implies e.place != other.place
    and {
      stands(queue::m1), stands(queue::m2), stands(queue::m3),
      apart(queue::m1, queue::m2), apart(queue::m2, queue::m3), apart(queue::m1, queue::m3),
    }
  }

  pure def orderApart(e: queue::Message, other: queue::Message): bool =
    isAccepted(e) implies e.order != other.order

  // The guardian refuses what is kept from its oldest message on, once the mailbox is closed. So
  // nothing accepted later waits or was handled.
  pure def refusedWithTheRest(earlier: queue::Message, later: queue::Message): bool =
    (earlier.stage == queue::Refused and isAccepted(earlier) and earlier.order < later.order)
      implies later.stage == queue::Refused or later.stage == queue::Drained

  val messages = and {
    messageInRange(queue::m1), messageInRange(queue::m2), messageInRange(queue::m3),
    messageShape(queue::m1), messageShape(queue::m2), messageShape(queue::m3),
    // Messages are sent one after the other.
    queue::m1.stage == queue::Unsent implies queue::m2.stage == queue::Unsent,
    queue::m2.stage == queue::Unsent implies queue::m3.stage == queue::Unsent,
    noGap(queue::InBuffer),
    noGap(queue::Queued),
    noGap(queue::Handled),
    queue::howMany(queue::WaitingForLock) <= 1,
  }

  val orders = and {
    queue::accepted == (if (isAccepted(queue::m1)) 1 else 0) + (if (isAccepted(queue::m2)) 1 else 0)
      + (if (isAccepted(queue::m3)) 1 else 0),
    queue::m1.order <= queue::accepted, queue::m2.order <= queue::accepted, queue::m3.order <= queue::accepted,
    orderApart(queue::m1, queue::m2), orderApart(queue::m2, queue::m3), orderApart(queue::m1, queue::m3),
    refusedWithTheRest(queue::m1, queue::m2), refusedWithTheRest(queue::m2, queue::m1),
    refusedWithTheRest(queue::m2, queue::m3), refusedWithTheRest(queue::m3, queue::m2),
    refusedWithTheRest(queue::m1, queue::m3), refusedWithTheRest(queue::m3, queue::m1),
  }

  // How far the guardian and the close are, and where messages can be then.
  val phases = and {
    queue::guardian.in(0.to(2)),
    queue::closer.in(0.to(2)),
    queue::answer.in(0.to(3)),
    queue::howMany(queue::InHand) == (if (queue::atPut) 1 else 0),
    queue::atPut implies queue::guardian == queue::Moving,
    queue::howMany(queue::WaitingForLock) > 0 implies queue::guardian == queue::Moving,
    queue::guardian == queue::Waiting implies queue::howMany(queue::Queued) == 0,
    queue::howMany(queue::Handled) > 0 implies queue::guardian == queue::Done,
    queue::settled implies queue::guardian == queue::Done,
    (queue::guardian == queue::Done and queue::closer == queue::Open) implies queue::settled,
    queue::howMany(queue::Drained) > 0 implies queue::closer == queue::Closed,
    queue::queueClosed implies queue::closer == queue::Closed,
    (queue::closer == queue::Closed and (queue::settled or queue::guardian == queue::Moving))
      implies queue::queueClosed,
    // A real queue that took over never leaves a kept message to be refused.
    queue::settled implies and {
      not(queue::m1.stage == queue::Refused and isAccepted(queue::m1)),
      not(queue::m2.stage == queue::Refused and isAccepted(queue::m2)),
      not(queue::m3.stage == queue::Refused and isAccepted(queue::m3)),
    },
  }

  def tracked =
    queue::track(
      queue::nothingSeen, queue::m1, queue::m2, queue::m3, queue::guardian, queue::closer, queue::answer
    )

  // The contract has seen the state as it is.
  val facts = and { messages, orders, phases, queue::seen == tracked }

  // Every state in the ranges of `facts`; `step` leaves out those that break `facts` or `invariant`.
  action anywhere: bool = {
    nondet s1 = 0.to(7).oneOf()
    nondet p1 = 0.to(3).oneOf()
    nondet o1 = 0.to(3).oneOf()
    nondet s2 = 0.to(7).oneOf()
    nondet p2 = 0.to(3).oneOf()
    nondet o2 = 0.to(3).oneOf()
    nondet s3 = 0.to(7).oneOf()
    nondet p3 = 0.to(3).oneOf()
    nondet o3 = 0.to(3).oneOf()
    nondet accepted = 0.to(3).oneOf()
    nondet guardian = 0.to(2).oneOf()
    nondet atPut = Set(false, true).oneOf()
    nondet settled = Set(false, true).oneOf()
    nondet closer = 0.to(2).oneOf()
    nondet queueClosed = Set(false, true).oneOf()
    nondet answer = 0.to(3).oneOf()
    val e1 = { stage: s1, place: p1, order: o1 }
    val e2 = { stage: s2, place: p2, order: o2 }
    val e3 = { stage: s3, place: p3, order: o3 }
    val look = queue::track(queue::nothingSeen, e1, e2, e3, guardian, closer, answer)
    all {
      queue::lastAction' = queue::Init,
      queue::m1' = e1,
      queue::m2' = e2,
      queue::m3' = e3,
      queue::accepted' = accepted,
      queue::guardian' = guardian,
      queue::atPut' = atPut,
      queue::settled' = settled,
      queue::closer' = closer,
      queue::queueClosed' = queueClosed,
      queue::answer' = answer,
      // `contractKept` allows no other value: every other field is a violation latch.
      queue::seen' = { ...queue::nothingSeen, closed: look.closed, drained: look.drained, queued: look.queued },
    }
  }

  action init = any {
    all { isAnywhere' = false, queue::init },
    all { isAnywhere' = true, anywhere },
  }

  action step = all { isAnywhere, facts, queue::invariant, isAnywhere' = false, queue::step }

  // The contract, which every start keeps as well, and `isAnywhere or (facts and queue::invariant)`.
  // The checker takes the parts of a `forall` one by one, which is quicker.
  val invariant = and {
    queue::contractKept,
    (if (isAnywhere) Set() else Set(true)).forall(_ => facts and queue::invariant),
  }
}
