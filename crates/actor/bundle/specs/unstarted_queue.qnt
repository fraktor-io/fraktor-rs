// spec-kind: impl
// #95: the mailbox of an attached actor moves what it kept to the queue that
// its guardian has built, when that queue closes on its drain, as the default
// one does (unbounded_queue.qnt).
//
// Until the guardian takes its turn, the mailbox keeps what it is sent. The
// guardian builds the real queue and moves the kept messages there
// (UnstartedQueue::build_and_move). Each part holds the mailbox's gate:
//
//   beginMove : takes all that was kept, and lets the real queue take over.
//               What is sent from here on waits behind the move.
//   offer     : puts the first message in hand on the real queue, or hands it
//               to dead letters when the mailbox has closed.
//   endMove   : puts what waits behind the move on the real queue.
//
// Between them the gate is free, because the real queue classifies each message
// outside every lock, where a function of the user may run. Pekko v2.0.0 moves
// in one step, under a lock that a sender waits for: `UnstartedCell.replaceWith`
// (actor/src/main/scala/org/apache/pekko/actor/RepointableActorRef.scala:224-250)
// and `sendMessage` (:267-290).
//
// Until the move has ended, a send and a close take the gate too, so each is
// one step here. A close drains the queue that takes the sends, which closes
// it, and takes what waits behind the move. The guardian keeps what it has in
// hand, and finds the mailbox closed at its next offer. When the close came
// first, nobody drains the real queue later, so the guardian closes it before
// it takes over. What follows the move, when a send takes no gate, is in
// mailbox_closing_queue.qnt.
//
// The messages are sent in the order of their numbers: the gate puts the sends
// of several senders in a row.
module unstarted_queue {
  // Integers and one record per message, because Apalache is slow on tagged
  // unions, maps and lists.

  // Where a message is.
  type Stage = int
  pure val Unsent: Stage = 0
  // On the queue that takes the sends.
  pure val Queued: Stage = 1
  // Taken by the guardian, and not offered to the real queue yet.
  pure val InHand: Stage = 2
  pure val BehindTheMove: Stage = 3
  pure val Handled: Stage = 4
  pure val Drained: Stage = 5
  pure val Refused: Stage = 6

  // A message and its place among those at the same stage.
  type Message = { stage: Stage, place: int }

  type Guardian = int
  pure val Waiting: Guardian = 0
  pure val Moving: Guardian = 1
  pure val Done: Guardian = 2

  type Mode = int
  pure val Normal: Mode = 0
  pure val OvertakeTheMove: Mode = 1
  pure val ForgetWhatWaits: Mode = 2
  pure val TakeOverOpen: Mode = 3
  pure val replayMode = Normal

  type Action =
    | Init
    | Send({ m: int })
    | BeginMove
    | Offer
    | EndMove
    | Close
    | Take

  var lastAction: Action
  var m1: Message
  var m2: Message
  var m3: Message
  var guardian: Guardian
  // The mailbox's status, and whether the queue that takes the sends is closed.
  var closed: bool
  var queueClosed: bool

  def howMany(stage: Stage): int =
    (if (m1.stage == stage) 1 else 0) + (if (m2.stage == stage) 1 else 0) + (if (m3.stage == stage) 1 else 0)

  def behind(stage: Stage): Message = { stage: stage, place: howMany(stage) + 1 }

  pure val refused: Message = { stage: Refused, place: 0 }
  pure val unsent: Message = { stage: Unsent, place: 0 }

  action init = all {
    lastAction' = Init,
    m1' = unsent,
    m2' = unsent,
    m3' = unsent,
    guardian' = Waiting,
    closed' = false,
    queueClosed' = false,
  }

  action messagesAre(e1: Message, e2: Message, e3: Message): bool = all { m1' = e1, m2' = e2, m3' = e3 }
  action guardianIs(phase: Guardian): bool = all { guardian' = phase, closed' = closed }

  // ---- a sender ------------------------------------------------------------

  // Until the move has ended the status turns a sender away, and afterwards
  // only the queue does.
  action send(m: int, mode: Mode): bool = {
    val refuses = if (guardian == Done) queueClosed else closed
    val sent =
      if (refuses) refused
      else if (guardian == Moving and mode != OvertakeTheMove) behind(BehindTheMove)
      else behind(Queued)
    all {
      if (m == 1) m1.stage == Unsent
      else if (m == 2) m1.stage != Unsent and m2.stage == Unsent
      else m2.stage != Unsent and m3.stage == Unsent,
      lastAction' = Send({ m: m }),
      messagesAre(if (m == 1) sent else m1, if (m == 2) sent else m2, if (m == 3) sent else m3),
      guardianIs(guardian),
      queueClosed' = queueClosed,
    }
  }

  // ---- the guardian --------------------------------------------------------

  pure def inHand(e: Message): Message = if (e.stage == Queued) { ...e, stage: InHand } else e

  action beginMove(mode: Mode): bool = all {
    guardian == Waiting,
    lastAction' = BeginMove,
    messagesAre(inHand(m1), inHand(m2), inHand(m3)),
    guardianIs(Moving),
    queueClosed' = (queueClosed and mode != TakeOverOpen),
  }

  def offered(e: Message): Message =
    if (e.stage != InHand) e
    else if (e.place > 1) { ...e, place: e.place - 1 }
    else if (closed) refused
    else behind(Queued)

  action offer = all {
    guardian == Moving,
    howMany(InHand) > 0,
    lastAction' = Offer,
    messagesAre(offered(m1), offered(m2), offered(m3)),
    guardianIs(Moving),
    queueClosed' = queueClosed,
  }

  def putBehind(e: Message, mode: Mode): Message =
    if (e.stage != BehindTheMove or mode == ForgetWhatWaits) e
    else { stage: Queued, place: howMany(Queued) + e.place }

  action endMove(mode: Mode): bool = all {
    guardian == Moving,
    howMany(InHand) == 0,
    lastAction' = EndMove,
    messagesAre(putBehind(m1, mode), putBehind(m2, mode), putBehind(m3, mode)),
    guardianIs(Done),
    queueClosed' = queueClosed,
  }

  // ---- the close and the run -----------------------------------------------

  def drained(e: Message): Message =
    if (e.stage == Queued) { ...e, stage: Drained }
    else if (e.stage == BehindTheMove) { stage: Drained, place: howMany(Queued) + e.place }
    else e

  action close = all {
    not(closed),
    lastAction' = Close,
    messagesAre(drained(m1), drained(m2), drained(m3)),
    guardian' = guardian,
    closed' = true,
    queueClosed' = true,
  }

  def taken(e: Message): Message =
    if (e.stage != Queued) e
    else if (e.place == 1) behind(Handled)
    else { ...e, place: e.place - 1 }

  // The actor starts once the move has ended.
  action takeFirst = all {
    guardian == Done,
    howMany(Queued) > 0,
    lastAction' = Take,
    messagesAre(taken(m1), taken(m2), taken(m3)),
    guardianIs(guardian),
    queueClosed' = queueClosed,
  }

  action step = any {
    {
      nondet m = 1.to(3).oneOf()
      send(m, replayMode)
    },
    {
      val left = howMany(InHand)
      if (guardian == Waiting) beginMove(replayMode)
      else if (left > 0) offer
      else endMove(replayMode)
    },
    close,
    takeFirst,
  }

  // ---- invariants ----------------------------------------------------------

  // No message gets ahead of one that was sent before it: neither on its way
  // to the actor, nor among those drained.
  pure def inOrder(earlier: Message, later: Message): bool = and {
    earlier.stage == later.stage and later.place > 0 implies earlier.place < later.place,
    later.stage == Queued implies earlier.stage != InHand and earlier.stage != BehindTheMove,
    later.stage == Handled implies earlier.stage == Handled,
    later.stage == InHand implies earlier.stage != BehindTheMove,
  }
  val firstInFirstOut = inOrder(m1, m2) and inOrder(m2, m3) and inOrder(m1, m3)

  // Nobody looks behind the move once it has ended, and nobody drains the queue
  // once more after the close.
  val nothingLeftBehind = and {
    guardian == Done implies howMany(BehindTheMove) == 0,
    closed implies howMany(Queued) == 0 and howMany(BehindTheMove) == 0,
  }

  val refusedOnlyOnceClosed = howMany(Refused) > 0 implies closed

  val theQueueClosesWithTheMailbox = queueClosed iff closed

  val invariant = all {
    firstInFirstOut,
    nothingLeftBehind,
    refusedOnlyOnceClosed,
    theQueueClosesWithTheMailbox,
  }

  // ---- runs ----------------------------------------------------------------

  pure def isAt(e: Message, stage: Stage, place: int): bool = e.stage == stage and e.place == place

  // What was kept comes first, and what was sent during the move comes behind.
  run aSendDuringTheMoveWaitsBehindItTest =
    init.then(send(1, Normal)).then(send(2, Normal)).then(beginMove(Normal)).then(offer)
      .then(send(3, Normal))
      .expect(isAt(m1, Queued, 1) and isAt(m2, InHand, 1) and isAt(m3, BehindTheMove, 1) and invariant)
      .then(offer).then(endMove(Normal))
      .expect(isAt(m1, Queued, 1) and isAt(m2, Queued, 2) and isAt(m3, Queued, 3) and invariant)
      .then(takeFirst).then(takeFirst).then(takeFirst).expect(isAt(m3, Handled, 3) and invariant)

  // The close takes what the real queue has and what waits behind the move, and
  // the guardian hands the rest to dead letters.
  run aCloseDuringTheMoveTakesWhatWaitsTest =
    init.then(send(1, Normal)).then(send(2, Normal)).then(beginMove(Normal)).then(offer)
      .then(send(3, Normal)).then(close)
      .expect(isAt(m1, Drained, 1) and isAt(m2, InHand, 1) and isAt(m3, Drained, 2) and invariant)
      .then(offer).then(endMove(Normal)).expect(m2.stage == Refused and invariant)

  run aSendAfterACloseDuringTheMoveIsRefusedTest =
    init.then(send(1, Normal)).then(beginMove(Normal)).then(close).then(send(2, Normal))
      .expect(m2.stage == Refused and invariant)
      .then(offer).then(endMove(Normal)).then(send(3, Normal))
      .expect(m1.stage == Refused and m3.stage == Refused and invariant)

  // The mailbox closed before its queue was built, which takes over closed.
  run aCloseBeforeTheMoveLeavesNothingTest =
    init.then(send(1, Normal)).then(close).then(beginMove(Normal)).then(endMove(Normal)).then(send(2, Normal))
      .expect(isAt(m1, Drained, 1) and m2.stage == Refused and invariant)

  run overtakeTheMoveTest =
    init.then(send(1, Normal)).then(beginMove(Normal)).expect(invariant).then(send(2, OvertakeTheMove))
      .expect(not(firstInFirstOut) and isAt(m1, InHand, 1) and isAt(m2, Queued, 1))

  run forgetWhatWaitsTest =
    init.then(beginMove(Normal)).then(send(1, Normal)).expect(invariant).then(endMove(ForgetWhatWaits))
      .expect(not(nothingLeftBehind) and isAt(m1, BehindTheMove, 1))

  // Nobody drains the queue of a closed mailbox again.
  run takeOverOpenTest =
    init.then(close).expect(invariant).then(beginMove(TakeOverOpen)).expect(not(theQueueClosesWithTheMailbox))
      .then(endMove(Normal)).then(send(1, Normal))
      .expect(not(nothingLeftBehind) and isAt(m1, Queued, 1))
}
