// spec-kind: impl
// #2325, #2528: a sender of a normal message puts it on the queue of a mailbox
// without the mailbox's gate, and a close drains what the queue holds.
//
// This is how a mailbox treats a queue that would still take a message after
// its drain, as a queue of the user does. The default queue closes on its
// drain, and mailbox_closing_queue is the model of a send to that one (#95).
//
// One word holds the seal and the count of admitted senders. A sender is
// admitted by one compare-and-set only while the word is unsealed (announce),
// puts its message on the queue, and retires. A sender that comes after the
// seal is turned away without being counted. A close seals the word inside the
// gate, leaves the gate, waits until the senders admitted before the seal have
// retired, and then drains the queue.
//
// s1 sends (Mailbox::enqueue). s2 is the actor, which puts a stashed message
// ahead of the others (Mailbox::enqueue_first). The actor does so inside a run.
// The model does not tie s2 to the run, so it allows more orders than the code.
//
// The queue here sends a system message to its own mailbox whenever a message
// is put on it and whenever it is drained. The mailbox takes the message, or
// turns it away once closed. That takes no gate since #2439, but a run that the
// message starts on the same thread does. So the queue is sure of an answer
// only if nobody holds the gate around the call, and if a close does not hold
// it while it waits for the sender that is inside the queue (#2528).
//
// Pekko v2.0.0 calls the queue outside every lock:
// - `Mailbox.enqueue` (actor/src/main/scala/org/apache/pekko/dispatch/Mailbox.scala:106)
// - `StashSupport.enqueueFirst` (actor/src/main/scala/org/apache/pekko/actor/Stash.scala:270-277)
// - `Mailbox.becomeClosed` and `cleanUp` (Mailbox.scala:199-211, :354-370): a
//   closed mailbox turns a message away, and what was queued before the close
//   goes to dead letters.
// - `systemEnqueue` (Mailbox.scala:500-512) puts a system message on a list with
//   a compare-and-set.
//
// Changed on purpose: the count and the wait. Pekko's close waits for nobody,
// and a message that reaches the queue after `cleanUp` is garbage. Here it has
// to reach dead letters. The gate has no counterpart in Pekko; #2439 removes it.
//
// After each send the sender reserves the mailbox: it reads whether a run
// would have work and sets the scheduled bit, and only the reservation that
// turned the bit on hands a run out. The run takes messages while the
// mailbox is open, lowers the bit when it ends, and then reserves the
// mailbox again for what is left (Mailbox.scala:262-276, MailboxRun::run).
//
// Every sender sends one message, named after it. A message ends handled by
// the run, drained by the close, or refused to dead letters, once.
module mailbox_send_admission {
  // Integer encodings for phases and fates (0-based) to avoid tagged-union
  // Variant SMT overhead across 8-9 Apalache BMC steps.
  type SenderPhase = int
  pure val Idle: SenderPhase = 0
  pure val Admitted: SenderPhase = 1
  pure val Pushed: SenderPhase = 2
  pure val Reserving: SenderPhase = 3
  pure val Done: SenderPhase = 4
  pure val Refused: SenderPhase = 5

  type CloserPhase = int
  pure val Open: CloserPhase = 0
  pure val Sealed: CloserPhase = 1
  pure val Drained: CloserPhase = 2

  type RunnerPhase = int
  pure val Waiting: RunnerPhase = 0
  pure val Running: RunnerPhase = 1
  pure val Rescheduling: RunnerPhase = 2

  // Where a sender's message is.
  type Fate = int
  pure val Unsent: Fate = 0
  pure val Queued: Fate = 1
  pure val Handled: Fate = 2
  pure val DrainedOut: Fate = 3
  pure val DeadLetter: Fate = 4

  pure val SENDERS = Set("s1", "s2")
  type Mode = int
  pure val Normal: Mode = 0
  pure val DrainEarly: Mode = 1
  pure val SkipCount: Mode = 2
  pure val CountRefusal: Mode = 3
  pure val KeepQueue: Mode = 4
  pure val SkipReschedule: Mode = 5
  pure val DoubleReserve: Mode = 6
  pure val WaitInsideTheGate: Mode = 7
  pure val PutFirstInsideTheGate: Mode = 8

  // What the mailbox said to the last system message of its own queue.
  type Answer = int
  pure val NotAsked: Answer = 0
  pure val Taken: Answer = 1
  pure val TurnedAway: Answer = 2
  // The queue waits for a gate that somebody holds until it is done.
  pure val NoAnswer: Answer = 3

  type Action =
    | Init
    | Announce({ s: str })
    | Push({ s: str })
    | Retire({ s: str })
    | Reserve({ s: str })
    | StartRun
    | TakeMessage
    | EndRun
    | RescheduleRun
    | Seal
    | Drain
  pure val replayMode = Normal

  var lastAction: Action
  var closed: bool
  var announced: int
  // The count when the word was sealed (ghost).
  var sealedAt: int
  // Flat bounded queue (at most 2 messages, one per sender: 0 = empty, 1 = "s1", 2 = "s2")
  // and per-sender scalars to avoid dynamic Map/List SMT blowup in Apalache.
  var qLen: int
  var q0: int
  var q1: int
  var s1Phase: SenderPhase
  var s2Phase: SenderPhase
  var s1Fate: Fate
  var s2Fate: Fate
  var closer: CloserPhase
  var scheduled: bool
  // Runs handed out and not yet started.
  var pendingRuns: int
  var runner: RunnerPhase
  var answer: Answer

  pure def senderId(s: str): int = if (s == "s1") 1 else 2
  pure def senderName(id: int): str = if (id == 1) "s1" else "s2"
  def phaseOf(s: str): SenderPhase = if (s == "s1") s1Phase else s2Phase

  // Derived views for tests; step and invariants operate directly on flat scalars.
  val queue: List[str] =
    if (qLen == 0) List()
    else if (qLen == 1) List(senderName(q0))
    else List(senderName(q0), senderName(q1))
  val senders: str -> SenderPhase = Map("s1" -> s1Phase, "s2" -> s2Phase)
  val fate: str -> Fate = Map("s1" -> s1Fate, "s2" -> s2Fate)

  action init = all {
    lastAction' = Init,
    closed' = false,
    announced' = 0,
    sealedAt' = 0,
    qLen' = 0,
    q0' = 0,
    q1' = 0,
    s1Phase' = Idle,
    s2Phase' = Idle,
    s1Fate' = Unsent,
    s2Fate' = Unsent,
    closer' = Open,
    scheduled' = false,
    pendingRuns' = 0,
    runner' = Waiting,
    answer' = NotAsked,
  }

  action unchangedRun = all { scheduled' = scheduled, pendingRuns' = pendingRuns, runner' = runner }
  action unchangedCloser = all { closed' = closed, closer' = closer, sealedAt' = sealedAt }
  action unchangedQueue = all { qLen' = qLen, q0' = q0, q1' = q1 }
  action unchangedSenders = all { s1Phase' = s1Phase, s2Phase' = s2Phase }
  action unchangedFates = all { s1Fate' = s1Fate, s2Fate' = s2Fate }

  pure def hasWork(isClosed: bool, len: int, isScheduled: bool): bool =
    not(isClosed) and len > 0 and not(isScheduled)

  // ---- a sender ------------------------------------------------------------

  // One compare-and-set: a sealed word turns the sender away uncounted, and
  // it hands its message to dead letters; an unsealed one counts it.
  action announce(sender: str, mode: Mode): bool = {
    val isS1 = sender == "s1"
    val curPhase = if (isS1) s1Phase else s2Phase
    val nextPhase = if (closed) Refused else Admitted
    all {
      curPhase == Idle,
      lastAction' = Announce({ s: sender }),
      answer' = answer,
      announced' = if (closed) (if (mode == CountRefusal and announced == 0) announced + 1 else announced)
        else (if (mode == SkipCount) announced else announced + 1),
      s1Phase' = if (isS1) nextPhase else s1Phase,
      s2Phase' = if (isS1) s2Phase else nextPhase,
      s1Fate' = if (closed and isS1) DeadLetter else s1Fate,
      s2Fate' = if (closed and not(isS1)) DeadLetter else s2Fate,
      unchangedQueue, unchangedRun, unchangedCloser,
    }
  }

  // s2 puts its message ahead of what is queued.
  action push(sender: str, mode: Mode): bool = {
    val stuck = (mode == WaitInsideTheGate and closed) or (mode == PutFirstInsideTheGate and sender == "s2")
    val isS1 = sender == "s1"
    val curPhase = if (isS1) s1Phase else s2Phase
    val id = senderId(sender)
    all {
      curPhase == Admitted,
      lastAction' = Push({ s: sender }),
      qLen' = qLen + 1,
      q0' = if (qLen == 0 or not(isS1)) id else q0,
      q1' = if (qLen == 1) (if (isS1) id else q0) else q1,
      answer' = if (stuck) NoAnswer else if (closed) TurnedAway else Taken,
      s1Fate' = if (isS1) Queued else s1Fate,
      s2Fate' = if (isS1) s2Fate else Queued,
      s1Phase' = if (isS1) Pushed else s1Phase,
      s2Phase' = if (isS1) s2Phase else Pushed,
      announced' = announced,
      unchangedRun, unchangedCloser,
    }
  }

  action retire(sender: str): bool = {
    val isS1 = sender == "s1"
    val curPhase = if (isS1) s1Phase else s2Phase
    all {
      curPhase == Pushed,
      lastAction' = Retire({ s: sender }),
      answer' = answer,
      announced' = announced - 1,
      s1Phase' = if (isS1) Reserving else s1Phase,
      s2Phase' = if (isS1) s2Phase else Reserving,
      unchangedQueue, unchangedFates,
      unchangedRun, unchangedCloser,
    }
  }

  // The reservation: an open mailbox whose queue holds a message, with the
  // scheduled bit down, hands out one run.
  action reserve(sender: str, mode: Mode): bool = {
    val isS1 = sender == "s1"
    val curPhase = if (isS1) s1Phase else s2Phase
    val handsOut = hasWork(closed, qLen, scheduled) or
      (mode == DoubleReserve and not(closed) and pendingRuns == 1 and qLen > 0)
    all {
      curPhase == Reserving,
      lastAction' = Reserve({ s: sender }),
      answer' = answer,
      s1Phase' = if (isS1) Done else s1Phase,
      s2Phase' = if (isS1) s2Phase else Done,
      scheduled' = if (handsOut) true else scheduled,
      pendingRuns' = if (handsOut) pendingRuns + 1 else pendingRuns,
      runner' = runner,
      announced' = announced, unchangedQueue, unchangedFates,
      unchangedCloser,
    }
  }

  // ---- the run ------------------------------------------------------------

  action startRun = all {
    runner == Waiting,
    pendingRuns > 0,
    lastAction' = StartRun,
    answer' = answer,
    runner' = Running,
    pendingRuns' = pendingRuns - 1,
    scheduled' = scheduled,
    announced' = announced, unchangedQueue, unchangedSenders, unchangedFates,
    unchangedCloser,
  }

  action takeMessage = all {
    runner == Running,
    not(closed),
    qLen > 0,
    lastAction' = TakeMessage,
    answer' = answer,
    s1Fate' = if (q0 == 1) Handled else s1Fate,
    s2Fate' = if (q0 == 2) Handled else s2Fate,
    qLen' = qLen - 1,
    q0' = if (qLen == 2) q1 else 0,
    q1' = 0,
    announced' = announced, unchangedSenders,
    unchangedRun, unchangedCloser,
  }

  // The end of a run lowers the scheduled bit (setAsIdle).
  action endRun = all {
    runner == Running,
    lastAction' = EndRun,
    answer' = answer,
    runner' = Rescheduling,
    scheduled' = false,
    pendingRuns' = pendingRuns,
    announced' = announced, unchangedQueue, unchangedSenders, unchangedFates,
    unchangedCloser,
  }

  // and then reserves the mailbox again when work is left
  // (registerForExecution after setAsIdle).
  action rescheduleRun(mode: Mode): bool = {
    val handsOut = mode != SkipReschedule and hasWork(closed, qLen, scheduled)
    all {
      runner == Rescheduling,
      lastAction' = RescheduleRun,
      answer' = answer,
      runner' = Waiting,
      scheduled' = if (handsOut) true else scheduled,
      pendingRuns' = if (handsOut) pendingRuns + 1 else pendingRuns,
      announced' = announced, unchangedQueue, unchangedSenders, unchangedFates,
      unchangedCloser,
    }
  }

  // ---- the close ----------------------------------------------------------

  action seal = all {
    closer == Open,
    lastAction' = Seal,
    answer' = answer,
    closed' = true,
    closer' = Sealed,
    sealedAt' = announced,
    announced' = announced, unchangedQueue, unchangedSenders, unchangedFates,
    unchangedRun,
  }

  // The drain waits until every sender admitted before the seal has retired.
  action drain(mode: Mode): bool = {
    val keep = mode == KeepQueue and qLen == 1 and q0 == 1
    all {
      closer == Sealed,
      announced == 0 or (mode == DrainEarly and announced == 1),
      lastAction' = Drain,
      answer' = TurnedAway,
      closer' = Drained,
      s1Fate' = if (not(keep) and s1Fate == Queued) DrainedOut else s1Fate,
      s2Fate' = if (not(keep) and s2Fate == Queued) DrainedOut else s2Fate,
      qLen' = if (keep) qLen else 0,
      q0' = if (keep) q0 else 0,
      q1' = if (keep) q1 else 0,
      closed' = closed, sealedAt' = sealedAt,
      announced' = announced, unchangedSenders,
      unchangedRun,
    }
  }

  // Role-grouped `step` branches preserving all traced actions while keeping
  // Apalache's top-level disjunctions to 3 role choices.
  action step = any {
    {
      nondet sender = SENDERS.oneOf()
      val phase = phaseOf(sender)
      if (phase == Idle) announce(sender, replayMode)
      else if (phase == Admitted) push(sender, replayMode)
      else if (phase == Pushed) retire(sender)
      else reserve(sender, replayMode)
    },
    {
      nondet take = Set(true, false).oneOf()
      if (runner == Waiting) all { not(take), startRun }
      else if (runner == Running and take) takeMessage
      else if (runner == Running) endRun
      else all { not(take), rescheduleRun(replayMode) }
    },
    if (closer == Open) seal else drain(replayMode),
  }

  // ---- invariants ----------------------------------------------------------

  pure def onTheWay(phase: SenderPhase): bool = phase == Admitted or phase == Pushed

  pure def beforeThePush(phase: SenderPhase): bool = phase == Idle or phase == Admitted

  pure def willReserve(phase: SenderPhase): bool = phase == Admitted or phase == Pushed or phase == Reserving

  // The count is the number of senders between their admission and their
  // retirement.
  val announcedCounted =
    announced == (if (onTheWay(s1Phase)) 1 else 0) + (if (onTheWay(s2Phase)) 1 else 0)

  // No sender is counted after the seal: the close waits only for those
  // admitted before it, however many come after.
  val noAdmissionAfterSeal = closer != Open implies announced <= sealedAt

  val drainWaitsForRetirement = closer == Drained implies announced == 0

  // No message reaches the queue after the drain.
  val nothingQueuedAfterDrain = closer == Drained implies qLen == 0

  // A message that left its sender is in exactly one place: the queue (as
  // many entries as queued messages), handled by the run, drained by the
  // close, or refused to dead letters; one that has not is nowhere.
  val noMessageLost = all {
    beforeThePush(s1Phase) iff s1Fate == Unsent,
    beforeThePush(s2Phase) iff s2Fate == Unsent,
    s1Phase == Refused iff s1Fate == DeadLetter,
    s2Phase == Refused iff s2Fate == DeadLetter,
    qLen == (if (s1Fate == Queued) 1 else 0) + (if (s2Fate == Queued) 1 else 0),
  }

  // A refused message never reached the queue, and the mailbox was closed.
  val refusedOnlyWhenClosed = (s1Fate == DeadLetter or s2Fate == DeadLetter) implies closed

  // At most one run is handed out at a time, and the scheduled bit is up
  // exactly while one is.
  val oneRunAtATime = all {
    pendingRuns + (if (runner == Running) 1 else 0) <= 1,
    scheduled iff (pendingRuns > 0 or runner == Running),
  }

  // A message left in an open mailbox always has someone who will run it: a
  // run handed out, the run still going, or a sender that will reserve.
  val noStrandedMessage =
    (not(closed) and qLen > 0 and pendingRuns == 0 and runner == Waiting) implies
      (willReserve(s1Phase) or willReserve(s2Phase))

  // The mailbox answers its own queue, whoever called the queue.
  val theQueueGetsAnAnswer = answer != NoAnswer

  val invariant = all {
    announcedCounted,
    noAdmissionAfterSeal,
    drainWaitsForRetirement,
    nothingQueuedAfterDrain,
    noMessageLost,
    refusedOnlyWhenClosed,
    oneRunAtATime,
    noStrandedMessage,
    theQueueGetsAnAnswer,
  }

  // ---- runs ---------------------------------------------------------------

  // A sender admitted before the close puts its message on the queue, and the
  // drain waits for it and takes it.
  run drainWaitsForAnAdmittedSenderTest =
    init.then(announce("s1", Normal)).then(seal)
      .then(drain(Normal)).fail()

  run drainTakesTheMessageOfAnAdmittedSenderTest =
    init.then(announce("s1", Normal)).then(seal).then(push("s1", Normal)).then(retire("s1")).then(drain(Normal))
      .expect(fate.get("s1") == DrainedOut and queue.length() == 0 and invariant)

  // A sender after the close is turned away uncounted, so the close waits for
  // nobody but the senders admitted before it.
  run aSenderAfterTheCloseIsRefusedUncountedTest =
    init.then(announce("s1", Normal)).then(seal).then(announce("s2", Normal))
      .expect(fate.get("s2") == DeadLetter and announced == 1 and sealedAt == 1 and invariant)

  // The queue calls its mailbox back while the close waits for the sender that
  // is inside the queue, and is turned away.
  run aQueueCallsBackWhileTheCloseWaitsTest =
    init.then(announce("s1", Normal)).then(seal).then(push("s1", Normal))
      .expect(answer == TurnedAway and invariant)
      .then(retire("s1")).then(drain(Normal)).expect(fate.get("s1") == DrainedOut and invariant)

  // The actor puts a message ahead of the queued one, and the queue calls the
  // mailbox back meanwhile.
  run theActorPutsItsMessageFirstTest =
    init.then(announce("s1", Normal)).then(push("s1", Normal)).then(retire("s1"))
      .then(announce("s2", Normal)).then(push("s2", Normal))
      .expect(answer == Taken and queue == List("s2", "s1") and invariant)

  run theDrainTakesWhatTheActorPutFirstTest =
    init.then(announce("s2", Normal)).then(seal).then(push("s2", Normal)).then(retire("s2")).then(drain(Normal))
      .then(announce("s1", Normal))
      .expect(fate.get("s2") == DrainedOut and fate.get("s1") == DeadLetter and invariant)

  // Two senders race to reserve; one run is handed out.
  run racingSendersHandOutOneRunTest =
    init.then(announce("s1", Normal)).then(push("s1", Normal)).then(retire("s1"))
      .then(announce("s2", Normal)).then(push("s2", Normal)).then(retire("s2"))
      .then(reserve("s1", Normal)).then(reserve("s2", Normal))
      .expect(pendingRuns == 1 and scheduled and invariant)

  // The run takes the messages in the order they reached the queue.
  run theRunTakesMessagesInOrderTest =
    init.then(announce("s2", Normal)).then(push("s2", Normal)).then(retire("s2")).then(reserve("s2", Normal))
      .then(announce("s1", Normal)).then(push("s1", Normal)).then(retire("s1"))
      .then(startRun).then(takeMessage)
      .expect(fate.get("s2") == Handled and queue == List("s1") and invariant)

  // A message that arrives while the run still holds the bit is picked up by
  // the run's own reservation after it ends (review of PR #2366).
  run theEndOfARunReservesForTheRestTest =
    init.then(announce("s1", Normal)).then(push("s1", Normal)).then(retire("s1")).then(reserve("s1", Normal))
      .then(startRun).then(takeMessage)
      .then(announce("s2", Normal)).then(push("s2", Normal)).then(retire("s2")).then(reserve("s2", Normal))
      .then(endRun).then(rescheduleRun(Normal))
      .expect(scheduled and pendingRuns == 1 and queue == List("s2") and invariant)

  // A sender that reserves between the end of the run and its reservation
  // takes the run itself, and the run's own reservation loses.
  run aSenderBetweenTheEndAndTheReservationTakesTheRunTest =
    init.then(announce("s1", Normal)).then(push("s1", Normal)).then(retire("s1")).then(reserve("s1", Normal))
      .then(startRun).then(takeMessage)
      .then(announce("s2", Normal)).then(push("s2", Normal)).then(retire("s2"))
      .then(endRun).then(reserve("s2", Normal)).then(rescheduleRun(Normal))
      .expect(scheduled and pendingRuns == 1 and runner == Waiting and invariant)

  // A closed mailbox hands its run nothing; the queued message is drained.
  run aClosedMailboxHandsTheRunNothingTest =
    init.then(announce("s1", Normal)).then(push("s1", Normal)).then(retire("s1")).then(reserve("s1", Normal))
      .then(seal).then(startRun).then(takeMessage).fail()

  run drainEarlyTest =
    init.then(announce("s1", Normal)).then(seal).expect(invariant)
      .then(drain(DrainEarly))
      .expect(not(drainWaitsForRetirement) and closer == Drained and announced == 1)

  run skipCountTest =
    init.then(announce("s1", SkipCount))
      .expect(not(announcedCounted) and announced == 0 and senders.get("s1") == Admitted)

  run countRefusalTest =
    init.then(seal).expect(invariant).then(announce("s1", CountRefusal))
      .expect(not(noAdmissionAfterSeal) and announced == 1 and senders.get("s1") == Refused)

  run keepQueueTest =
    init.then(announce("s1", Normal)).then(push("s1", Normal)).then(retire("s1")).then(seal).expect(invariant)
      .then(drain(KeepQueue))
      .expect(not(nothingQueuedAfterDrain) and queue == List("s1"))

  run skipRescheduleTest =
    init.then(announce("s1", Normal)).then(push("s1", Normal)).then(retire("s1")).then(reserve("s1", Normal))
      .then(startRun).then(takeMessage)
      .then(announce("s2", Normal)).then(push("s2", Normal)).then(retire("s2")).then(reserve("s2", Normal))
      .then(endRun).expect(invariant).then(rescheduleRun(SkipReschedule))
      .expect(not(noStrandedMessage) and not(scheduled) and pendingRuns == 0 and queue == List("s2"))

  run doubleReserveTest =
    init.then(announce("s1", Normal)).then(push("s1", Normal)).then(retire("s1"))
      .then(announce("s2", Normal)).then(push("s2", Normal)).then(retire("s2"))
      .then(reserve("s1", Normal)).expect(invariant).then(reserve("s2", DoubleReserve))
      .expect(not(oneRunAtATime) and scheduled and pendingRuns == 2)

  // The close waited inside the gate before #2528.
  run waitInsideTheGateTest =
    init.then(announce("s1", Normal)).then(seal).expect(invariant).then(push("s1", WaitInsideTheGate))
      .expect(not(theQueueGetsAnAnswer) and announced == 1)

  // enqueue_first ran inside the gate before #2528.
  run putFirstInsideTheGateTest =
    init.then(announce("s2", Normal)).expect(invariant).then(push("s2", PutFirstInsideTheGate))
      .expect(not(theQueueGetsAnAnswer) and queue == List("s2"))
}
