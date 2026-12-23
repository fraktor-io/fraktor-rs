// spec-kind: impl
// #95, #2528: the mailbox of an attached actor moves what it kept to the queue
// that its guardian has built, while senders send and the mailbox may close.
//
// Until the guardian takes its turn, the mailbox keeps what it is sent. The
// guardian builds the real queue and moves the kept messages there
// (UnstartedQueue::build_and_move):
//
//   beginMove : takes all that was kept, and lets the real queue take over.
//               What is sent from here on waits behind the move. Inside the
//               mailbox's gate.
//   admit     : asks the admissions to let the first message in hand on to the
//               real queue. A closing mailbox has sealed them, and the message
//               goes to dead letters.
//   putOnTheQueue : the real queue takes the message. Nobody holds the gate.
//   endMove   : puts what waits behind the move on the real queue, and lets the
//               sends go there without the gate, unless the mailbox has closed.
//               Inside the gate.
//
// Until the move has ended a send takes the gate too, so it is one step here. A
// close is two steps: it turns the status closed inside the gate, and drains
// the queue after it has left the gate and no message is between admit and
// putOnTheQueue. The guardian and a sender may take their steps in between.
// What follows the move, when a send takes no gate, is in mailbox_closing_queue.qnt.
//
// The real queue may be the user's, and it may send a system message to its own
// mailbox from any call. The queue here does so whenever the guardian puts a
// message on it and whenever it is drained. That takes no gate since #2439, but
// a normal message does until the move has ended. So the queue is sure of an
// answer only if nobody holds the gate around the call (#2528).
//
// Pekko v2.0.0:
// - `UnstartedCell.replaceWith` moves the kept messages in one step
//   (actor/src/main/scala/org/apache/pekko/actor/RepointableActorRef.scala:224-250),
//   under a lock that `sendMessage` (:267-290) and `sendSystemMessage`
//   (:292-303) wait for. The lock is reentrant (:214), so a queue that sends a
//   system message from inside `enqueue` gets through, and the move takes the
//   message along (:244-245).
// - `Mailbox.cleanUp` drains a closed mailbox outside every lock
//   (actor/src/main/scala/org/apache/pekko/dispatch/Mailbox.scala:354-370).
//
// Changed on purpose: the kernel has no reentrant lock, so the move leaves the
// gate for each message, and what is sent meanwhile waits behind the move. The
// admissions, which the close waits for, have no counterpart in Pekko.
//
// Not as in Pekko yet: endMove calls the real queue inside the gate, so a queue
// that sends a normal message to its own mailbox there gets no answer. The queue
// here stays silent in that step. #2439 removes the gate.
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
  // The queue waits for a gate that its caller holds.
  pure val NoAnswer: Answer = 3

  type Mode = int
  pure val Normal: Mode = 0
  pure val OvertakeTheMove: Mode = 1
  pure val ForgetWhatWaits: Mode = 2
  pure val SettleOnceClosed: Mode = 3
  pure val PutInsideTheGate: Mode = 4
  pure val replayMode = Normal

  type Action =
    | Init
    | Send({ m: int })
    | BeginMove
    | Admit
    | Put
    | EndMove
    | Close
    | Drain
    | Take

  var lastAction: Action
  var m1: Message
  var m2: Message
  var m3: Message
  var guardian: Guardian
  // Whether the guardian is about to put the first message in hand on the queue.
  var admitted: bool
  // Whether a send goes straight to the real queue, without the gate.
  var settled: bool
  var closer: Closer
  // Whether the queue that takes the sends has been drained, which closes it.
  var queueClosed: bool
  var answer: Answer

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
    admitted' = false,
    settled' = false,
    closer' = Open,
    queueClosed' = false,
    answer' = NotAsked,
  }

  action messagesAre(e1: Message, e2: Message, e3: Message): bool = all { m1' = e1, m2' = e2, m3' = e3 }
  action guardianIs(phase: Guardian): bool = all { guardian' = phase, settled' = settled }
  action closerKeeps = all { closer' = closer, queueClosed' = queueClosed }

  // ---- a sender ------------------------------------------------------------

  // Until the move has ended the status turns a sender away, and afterwards
  // only the drained queue does.
  action send(m: int, mode: Mode): bool = {
    val refuses = if (settled) queueClosed else closer != Open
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
      admitted' = admitted,
      answer' = answer,
      closerKeeps,
    }
  }

  // ---- the guardian --------------------------------------------------------

  pure def inHand(e: Message): Message = if (e.stage == Queued) { ...e, stage: InHand } else e

  action beginMove = all {
    guardian == Waiting,
    lastAction' = BeginMove,
    messagesAre(inHand(m1), inHand(m2), inHand(m3)),
    guardianIs(Moving),
    admitted' = admitted,
    answer' = answer,
    closer' = closer,
    queueClosed' = false,
  }

  // The first message in hand becomes `first`, and the others move up.
  pure def handsOver(e: Message, first: Message): Message =
    if (e.stage != InHand) e
    else if (e.place > 1) { ...e, place: e.place - 1 }
    else first

  action admit = all {
    guardian == Moving,
    howMany(InHand) > 0,
    not(admitted),
    lastAction' = Admit,
    admitted' = (closer == Open),
    if (closer == Open) messagesAre(m1, m2, m3)
    else messagesAre(handsOver(m1, refused), handsOver(m2, refused), handsOver(m3, refused)),
    guardianIs(Moving),
    answer' = answer,
    closerKeeps,
  }

  action putOnTheQueue(mode: Mode): bool = {
    val last = behind(Queued)
    all {
      admitted,
      lastAction' = Put,
      admitted' = false,
      messagesAre(handsOver(m1, last), handsOver(m2, last), handsOver(m3, last)),
      answer' = if (mode == PutInsideTheGate) NoAnswer else if (closer == Open) Taken else TurnedAway,
      guardianIs(Moving),
      closerKeeps,
    }
  }

  def putBehind(e: Message, mode: Mode): Message =
    if (e.stage != BehindTheMove or mode == ForgetWhatWaits) e
    else { stage: Queued, place: howMany(Queued) + e.place }

  // Once the status is closed, the drain takes what waits behind the move, and
  // the status goes on turning the senders away: the drain may be over, and
  // nobody would look at the real queue again.
  action endMove(mode: Mode): bool = {
    val settles = closer == Open or mode == SettleOnceClosed
    all {
      guardian == Moving,
      howMany(InHand) == 0,
      lastAction' = EndMove,
      if (settles) messagesAre(putBehind(m1, mode), putBehind(m2, mode), putBehind(m3, mode))
      else messagesAre(m1, m2, m3),
      guardian' = Done,
      settled' = settles,
      admitted' = admitted,
      answer' = answer,
      closerKeeps,
    }
  }

  // ---- the close and the run -----------------------------------------------

  action close = all {
    closer == Open,
    lastAction' = Close,
    closer' = Closing,
    queueClosed' = queueClosed,
    messagesAre(m1, m2, m3),
    guardianIs(guardian),
    admitted' = admitted,
    answer' = answer,
  }

  def drained(e: Message): Message =
    if (e.stage == Queued) { ...e, stage: Drained }
    else if (e.stage == BehindTheMove) { stage: Drained, place: howMany(Queued) + e.place }
    else e

  // The drain waits for an admitted message to reach the queue.
  action drain = all {
    closer == Closing,
    not(admitted),
    lastAction' = Drain,
    closer' = Closed,
    queueClosed' = true,
    messagesAre(drained(m1), drained(m2), drained(m3)),
    guardianIs(guardian),
    admitted' = admitted,
    answer' = TurnedAway,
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
    admitted' = admitted,
    answer' = answer,
    closerKeeps,
  }

  action step = any {
    {
      nondet m = 1.to(3).oneOf()
      send(m, replayMode)
    },
    {
      val left = howMany(InHand)
      if (guardian == Waiting) beginMove
      else if (admitted) putOnTheQueue(replayMode)
      else if (left > 0) admit
      else endMove(replayMode)
    },
    if (closer == Open) close else drain,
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
    settled implies howMany(BehindTheMove) == 0,
    closer == Closed implies howMany(Queued) == 0 and howMany(BehindTheMove) == 0,
  }

  val refusedOnlyOnceClosed = howMany(Refused) > 0 implies closer != Open

  // The mailbox answers its own queue, whoever called the queue.
  val theQueueGetsAnAnswer = answer != NoAnswer

  val invariant = all {
    firstInFirstOut,
    nothingLeftBehind,
    refusedOnlyOnceClosed,
    theQueueGetsAnAnswer,
  }

  // ---- runs ----------------------------------------------------------------

  pure def isAt(e: Message, stage: Stage, place: int): bool = e.stage == stage and e.place == place

  // What was kept comes first, and what was sent during the move comes behind.
  run aSendDuringTheMoveWaitsBehindItTest =
    init.then(send(1, Normal)).then(send(2, Normal)).then(beginMove).then(admit).then(putOnTheQueue(Normal))
      .then(send(3, Normal))
      .expect(isAt(m1, Queued, 1) and isAt(m2, InHand, 1) and isAt(m3, BehindTheMove, 1) and invariant)
      .then(admit).then(putOnTheQueue(Normal)).then(endMove(Normal))
      .expect(isAt(m1, Queued, 1) and isAt(m2, Queued, 2) and isAt(m3, Queued, 3) and invariant)
      .then(takeFirst).then(takeFirst).then(takeFirst).expect(isAt(m3, Handled, 3) and invariant)

  // The drain takes what the real queue has and what waits behind the move, and
  // the guardian hands the rest to dead letters.
  run aCloseDuringTheMoveTakesWhatWaitsTest =
    init.then(send(1, Normal)).then(send(2, Normal)).then(beginMove).then(admit).then(putOnTheQueue(Normal))
      .then(send(3, Normal)).then(close).then(drain)
      .expect(isAt(m1, Drained, 1) and isAt(m2, InHand, 1) and isAt(m3, Drained, 2) and invariant)
      .then(admit).then(endMove(Normal)).expect(m2.stage == Refused and invariant)

  // The move ends between the two steps of a close, and leaves what waits
  // behind it to the drain.
  run aMoveThatEndsDuringTheCloseTest =
    init.then(beginMove).then(send(1, Normal)).then(close).then(endMove(Normal))
      .expect(isAt(m1, BehindTheMove, 1) and not(settled) and invariant)
      .then(send(2, Normal)).then(drain).expect(isAt(m1, Drained, 1) and m2.stage == Refused and invariant)

  run aSendAfterACloseDuringTheMoveIsRefusedTest =
    init.then(send(1, Normal)).then(beginMove).then(close).then(send(2, Normal))
      .expect(m2.stage == Refused and invariant)
      .then(admit).then(drain).then(endMove(Normal)).then(send(3, Normal))
      .expect(m1.stage == Refused and m3.stage == Refused and invariant)

  // The drain waits for a message on its way to the real queue, and the queue
  // that calls its mailbox back meanwhile is turned away.
  run aCloseWaitsForAnAdmittedMessageTest =
    init.then(send(1, Normal)).then(beginMove).then(admit).then(close).then(putOnTheQueue(Normal))
      .expect(answer == TurnedAway and isAt(m1, Queued, 1) and invariant)
      .then(drain).expect(isAt(m1, Drained, 1) and invariant)

  run theDrainPassesNoAdmittedMessageTest =
    init.then(send(1, Normal)).then(beginMove).then(admit).then(close).then(drain).fail()

  // The mailbox closed before its queue was built, which never takes over.
  run aCloseBeforeTheMoveLeavesNothingTest =
    init.then(send(1, Normal)).then(close).then(drain).then(beginMove).then(endMove(Normal)).then(send(2, Normal))
      .expect(isAt(m1, Drained, 1) and m2.stage == Refused and invariant)

  // The guardian takes what was kept before the drain does.
  run aMoveThatBeginsDuringTheCloseTest =
    init.then(send(1, Normal)).then(close).then(beginMove).then(drain).then(admit).then(endMove(Normal))
      .then(send(2, Normal)).expect(m1.stage == Refused and m2.stage == Refused and invariant)

  run overtakeTheMoveTest =
    init.then(send(1, Normal)).then(beginMove).expect(invariant).then(send(2, OvertakeTheMove))
      .expect(not(firstInFirstOut) and isAt(m1, InHand, 1) and isAt(m2, Queued, 1))

  run forgetWhatWaitsTest =
    init.then(beginMove).then(send(1, Normal)).expect(invariant).then(endMove(ForgetWhatWaits))
      .expect(not(nothingLeftBehind) and isAt(m1, BehindTheMove, 1))

  // Nobody drains the queue of a closed mailbox again.
  run settleOnceClosedTest =
    init.then(close).then(drain).then(beginMove).then(endMove(SettleOnceClosed)).expect(invariant)
      .then(send(1, Normal)).expect(not(nothingLeftBehind) and isAt(m1, Queued, 1))

  // The guardian held the gate around the queue before #2528.
  run putInsideTheGateTest =
    init.then(send(1, Normal)).then(beginMove).then(admit).expect(invariant).then(putOnTheQueue(PutInsideTheGate))
      .expect(not(theQueueGetsAnAnswer) and isAt(m1, Queued, 1))
}
