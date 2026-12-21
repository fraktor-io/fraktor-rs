// spec-kind: impl
// #2325: a sender of a normal message puts it on the queue of a mailbox
// without the mailbox's gate, and a close drains what the queue holds.
//
// Pekko v2.0.0's `Mailbox.enqueue` takes no lock
// (actor/src/main/scala/org/apache/pekko/dispatch/Mailbox.scala:106); a
// closed mailbox turns a message away, and what was queued before the close
// goes to dead letters with `cleanUp` (Mailbox.scala:199-, :354-). Here one
// word holds the seal and the count of admitted senders. A sender is
// admitted by one compare-and-set only while the word is unsealed (announce),
// puts its message on the queue, and retires. A sender that comes after the
// seal is turned away without being counted. A close seals the word, waits
// until the senders admitted before the seal have retired, and then drains
// the queue.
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

  pure def senderId(s: str): int = if (s == "s1") 1 else 2
  pure def senderName(id: int): str = if (id == 1) "s1" else "s2"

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
      announced' = if (closed) (if (mode == CountRefusal and announced == 0) announced + 1 else announced)
        else (if (mode == SkipCount) announced else announced + 1),
      s1Phase' = if (isS1) nextPhase else s1Phase,
      s2Phase' = if (isS1) s2Phase else nextPhase,
      s1Fate' = if (closed and isS1) DeadLetter else s1Fate,
      s2Fate' = if (closed and not(isS1)) DeadLetter else s2Fate,
      unchangedQueue, unchangedRun, unchangedCloser,
    }
  }

  action push(sender: str): bool = {
    val isS1 = sender == "s1"
    val curPhase = if (isS1) s1Phase else s2Phase
    val id = senderId(sender)
    all {
      curPhase == Admitted,
      lastAction' = Push({ s: sender }),
      qLen' = qLen + 1,
      q0' = if (qLen == 0) id else q0,
      q1' = if (qLen == 1) id else q1,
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

  // Unified role transitions for `step`: each role's phase uniquely selects its
  // enabled action (only `Running` chooses between `TakeMessage` and `EndRun`),
  // preserving the exact transition relation while cutting Apalache transitions
  // from 13 to 3.
  action senderStep(mode: Mode): bool = {
    nondet sid = Set(1, 2).oneOf()
    val isS1 = sid == 1
    val sender = if (isS1) "s1" else "s2"
    val curPhase = if (isS1) s1Phase else s2Phase
    val curFate = if (isS1) s1Fate else s2Fate
    val isAnnounce = curPhase == Idle
    val isPush = curPhase == Admitted
    val isRetire = curPhase == Pushed
    val isReserve = curPhase == Reserving
    val handsOut = isReserve and (hasWork(closed, qLen, scheduled) or
      (mode == DoubleReserve and not(closed) and pendingRuns == 1 and qLen > 0))
    val nextPhase =
      if (isAnnounce) (if (closed) Refused else Admitted)
      else if (isPush) Pushed
      else if (isRetire) Reserving
      else Done
    val nextFate =
      if (isAnnounce and closed) DeadLetter
      else if (isPush) Queued
      else curFate
    all {
      curPhase != Done,
      curPhase != Refused,
      lastAction' =
        if (isAnnounce) Announce({ s: sender })
        else if (isPush) Push({ s: sender })
        else if (isRetire) Retire({ s: sender })
        else Reserve({ s: sender }),
      announced' =
        if (isAnnounce) (
          if (closed) (if (mode == CountRefusal and announced == 0) announced + 1 else announced)
          else (if (mode == SkipCount) announced else announced + 1)
        ) else if (isRetire) announced - 1
        else announced,
      qLen' = if (isPush) qLen + 1 else qLen,
      q0' = if (isPush and qLen == 0) sid else q0,
      q1' = if (isPush and qLen == 1) sid else q1,
      s1Phase' = if (isS1) nextPhase else s1Phase,
      s2Phase' = if (isS1) s2Phase else nextPhase,
      s1Fate' = if (isS1) nextFate else s1Fate,
      s2Fate' = if (isS1) s2Fate else nextFate,
      scheduled' = if (handsOut) true else scheduled,
      pendingRuns' = if (handsOut) pendingRuns + 1 else pendingRuns,
      runner' = runner,
      unchangedCloser,
    }
  }

  action runnerStep(mode: Mode): bool = {
    nondet take = Set(true, false).oneOf()
    val isStart = runner == Waiting
    val isTake = runner == Running and take
    val isEnd = runner == Running and not(take)
    val isResched = runner == Rescheduling
    val handsOut = isResched and mode != SkipReschedule and hasWork(closed, qLen, scheduled)
    all {
      (isStart and not(take) and pendingRuns > 0)
        or (isTake and not(closed) and qLen > 0)
        or isEnd
        or (isResched and not(take)),
      lastAction' =
        if (isStart) StartRun
        else if (isTake) TakeMessage
        else if (isEnd) EndRun
        else RescheduleRun,
      runner' =
        if (isStart) Running
        else if (isTake) Running
        else if (isEnd) Rescheduling
        else Waiting,
      pendingRuns' =
        if (isStart) pendingRuns - 1
        else if (handsOut) pendingRuns + 1
        else pendingRuns,
      scheduled' =
        if (isEnd) false
        else if (handsOut) true
        else scheduled,
      s1Fate' = if (isTake and q0 == 1) Handled else s1Fate,
      s2Fate' = if (isTake and q0 == 2) Handled else s2Fate,
      qLen' = if (isTake) qLen - 1 else qLen,
      q0' = if (isTake) (if (qLen == 2) q1 else 0) else q0,
      q1' = if (isTake) 0 else q1,
      announced' = announced,
      unchangedSenders,
      unchangedCloser,
    }
  }

  action closerStep(mode: Mode): bool = {
    val isSeal = closer == Open
    val keep = not(isSeal) and mode == KeepQueue and qLen == 1 and q0 == 1
    all {
      isSeal or (closer == Sealed and (announced == 0 or (mode == DrainEarly and announced == 1))),
      lastAction' = if (isSeal) Seal else Drain,
      closed' = true,
      closer' = if (isSeal) Sealed else Drained,
      sealedAt' = if (isSeal) announced else sealedAt,
      s1Fate' = if (not(isSeal) and not(keep) and s1Fate == Queued) DrainedOut else s1Fate,
      s2Fate' = if (not(isSeal) and not(keep) and s2Fate == Queued) DrainedOut else s2Fate,
      qLen' = if (isSeal or keep) qLen else 0,
      q0' = if (isSeal or keep) q0 else 0,
      q1' = if (isSeal or keep) q1 else 0,
      announced' = announced,
      unchangedSenders,
      unchangedRun,
    }
  }

  action step = any {
    senderStep(replayMode),
    runnerStep(replayMode),
    closerStep(replayMode),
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

  val invariant = all {
    announcedCounted,
    noAdmissionAfterSeal,
    drainWaitsForRetirement,
    nothingQueuedAfterDrain,
    noMessageLost,
    refusedOnlyWhenClosed,
    oneRunAtATime,
    noStrandedMessage,
  }

  // ---- runs ---------------------------------------------------------------

  // A sender admitted before the close puts its message on the queue, and the
  // drain waits for it and takes it.
  run drainWaitsForAnAdmittedSenderTest =
    init.then(announce("s1", Normal)).then(seal)
      .then(drain(Normal)).fail()

  run drainTakesTheMessageOfAnAdmittedSenderTest =
    init.then(announce("s1", Normal)).then(seal).then(push("s1")).then(retire("s1")).then(drain(Normal))
      .expect(fate.get("s1") == DrainedOut and queue.length() == 0 and invariant)

  // A sender after the close is turned away uncounted, so the close waits for
  // nobody but the senders admitted before it.
  run aSenderAfterTheCloseIsRefusedUncountedTest =
    init.then(announce("s1", Normal)).then(seal).then(announce("s2", Normal))
      .expect(fate.get("s2") == DeadLetter and announced == 1 and sealedAt == 1 and invariant)

  // Two senders race to reserve; one run is handed out.
  run racingSendersHandOutOneRunTest =
    init.then(announce("s1", Normal)).then(push("s1")).then(retire("s1"))
      .then(announce("s2", Normal)).then(push("s2")).then(retire("s2"))
      .then(reserve("s1", Normal)).then(reserve("s2", Normal))
      .expect(pendingRuns == 1 and scheduled and invariant)

  // The run takes the messages in the order they reached the queue.
  run theRunTakesMessagesInOrderTest =
    init.then(announce("s1", Normal)).then(push("s1")).then(retire("s1")).then(reserve("s1", Normal))
      .then(announce("s2", Normal)).then(push("s2")).then(retire("s2"))
      .then(startRun).then(takeMessage)
      .expect(fate.get("s1") == Handled and queue == List("s2") and invariant)

  // A message that arrives while the run still holds the bit is picked up by
  // the run's own reservation after it ends (review of PR #2366).
  run theEndOfARunReservesForTheRestTest =
    init.then(announce("s1", Normal)).then(push("s1")).then(retire("s1")).then(reserve("s1", Normal))
      .then(startRun).then(takeMessage)
      .then(announce("s2", Normal)).then(push("s2")).then(retire("s2")).then(reserve("s2", Normal))
      .then(endRun).then(rescheduleRun(Normal))
      .expect(scheduled and pendingRuns == 1 and queue == List("s2") and invariant)

  // A sender that reserves between the end of the run and its reservation
  // takes the run itself, and the run's own reservation loses.
  run aSenderBetweenTheEndAndTheReservationTakesTheRunTest =
    init.then(announce("s1", Normal)).then(push("s1")).then(retire("s1")).then(reserve("s1", Normal))
      .then(startRun).then(takeMessage)
      .then(announce("s2", Normal)).then(push("s2")).then(retire("s2"))
      .then(endRun).then(reserve("s2", Normal)).then(rescheduleRun(Normal))
      .expect(scheduled and pendingRuns == 1 and runner == Waiting and invariant)

  // A closed mailbox hands its run nothing; the queued message is drained.
  run aClosedMailboxHandsTheRunNothingTest =
    init.then(announce("s1", Normal)).then(push("s1")).then(retire("s1")).then(reserve("s1", Normal))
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
    init.then(announce("s1", Normal)).then(push("s1")).then(retire("s1")).then(seal).expect(invariant)
      .then(drain(KeepQueue))
      .expect(not(nothingQueuedAfterDrain) and queue == List("s1"))

  run skipRescheduleTest =
    init.then(announce("s1", Normal)).then(push("s1")).then(retire("s1")).then(reserve("s1", Normal))
      .then(startRun).then(takeMessage)
      .then(announce("s2", Normal)).then(push("s2")).then(retire("s2")).then(reserve("s2", Normal))
      .then(endRun).expect(invariant).then(rescheduleRun(SkipReschedule))
      .expect(not(noStrandedMessage) and not(scheduled) and pendingRuns == 0 and queue == List("s2"))

  run doubleReserveTest =
    init.then(announce("s1", Normal)).then(push("s1")).then(retire("s1"))
      .then(announce("s2", Normal)).then(push("s2")).then(retire("s2"))
      .then(reserve("s1", Normal)).expect(invariant).then(reserve("s2", DoubleReserve))
      .expect(not(oneRunAtATime) and scheduled and pendingRuns == 2)
}
