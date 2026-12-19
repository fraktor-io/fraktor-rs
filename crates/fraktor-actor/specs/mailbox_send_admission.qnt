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
  type SenderPhase = Idle | Admitted | Pushed | Reserving | Done | Refused
  type CloserPhase = Open | Sealed | Drained
  type RunnerPhase = Waiting | Running | Rescheduling
  // Where a sender's message is.
  type Fate = Unsent | Queued | Handled | DrainedOut | DeadLetter

  pure val SENDERS = Set("s1", "s2")
  type Mode = Normal | DrainEarly | SkipCount | CountRefusal | KeepQueue | SkipReschedule | DoubleReserve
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
  var queue: List[str]
  var senders: str -> SenderPhase
  var fate: str -> Fate
  var closer: CloserPhase
  var scheduled: bool
  // Runs handed out and not yet started.
  var pendingRuns: int
  var runner: RunnerPhase

  action init = all {
    lastAction' = Init,
    closed' = false,
    announced' = 0,
    sealedAt' = 0,
    queue' = List(),
    senders' = SENDERS.mapBy(_ => Idle),
    fate' = SENDERS.mapBy(_ => Unsent),
    closer' = Open,
    scheduled' = false,
    pendingRuns' = 0,
    runner' = Waiting,
  }

  action unchangedRun = all { scheduled' = scheduled, pendingRuns' = pendingRuns, runner' = runner }
  action unchangedCloser = all { closed' = closed, closer' = closer, sealedAt' = sealedAt }

  pure def hasWork(isClosed: bool, q: List[str], isScheduled: bool): bool =
    not(isClosed) and q.length() > 0 and not(isScheduled)

  // ---- a sender ------------------------------------------------------------

  // One compare-and-set: a sealed word turns the sender away uncounted, and
  // it hands its message to dead letters; an unsealed one counts it.
  action announce(sender: str, mode: Mode): bool = all {
    senders.get(sender) == Idle,
    lastAction' = Announce({ s: sender }),
    if (closed) all {
      announced' = if (mode == CountRefusal and announced == 0) announced + 1 else announced,
      senders' = senders.set(sender, Refused),
      fate' = fate.set(sender, DeadLetter),
    } else all {
      announced' = if (mode == SkipCount) announced else announced + 1,
      senders' = senders.set(sender, Admitted),
      fate' = fate,
    },
    queue' = queue,
    unchangedRun, unchangedCloser,
  }

  action push(sender: str): bool = all {
    senders.get(sender) == Admitted,
    lastAction' = Push({ s: sender }),
    queue' = queue.append(sender),
    fate' = fate.set(sender, Queued),
    senders' = senders.set(sender, Pushed),
    announced' = announced,
    unchangedRun, unchangedCloser,
  }

  action retire(sender: str): bool = all {
    senders.get(sender) == Pushed,
    lastAction' = Retire({ s: sender }),
    announced' = announced - 1,
    senders' = senders.set(sender, Reserving),
    queue' = queue, fate' = fate,
    unchangedRun, unchangedCloser,
  }

  // The reservation: an open mailbox whose queue holds a message, with the
  // scheduled bit down, hands out one run.
  action reserve(sender: str, mode: Mode): bool = all {
    senders.get(sender) == Reserving,
    lastAction' = Reserve({ s: sender }),
    senders' = senders.set(sender, Done),
    if (hasWork(closed, queue, scheduled) or
        (mode == DoubleReserve and not(closed) and pendingRuns == 1 and queue.length() > 0)) all {
      scheduled' = true,
      pendingRuns' = pendingRuns + 1,
      runner' = runner,
    } else unchangedRun,
    announced' = announced, queue' = queue, fate' = fate,
    unchangedCloser,
  }

  // ---- the run ------------------------------------------------------------

  action startRun = all {
    runner == Waiting,
    pendingRuns > 0,
    lastAction' = StartRun,
    runner' = Running,
    pendingRuns' = pendingRuns - 1,
    scheduled' = scheduled,
    announced' = announced, queue' = queue, senders' = senders, fate' = fate,
    unchangedCloser,
  }

  action takeMessage = all {
    runner == Running,
    not(closed),
    queue.length() > 0,
    lastAction' = TakeMessage,
    fate' = fate.set(queue.head(), Handled),
    queue' = queue.tail(),
    announced' = announced, senders' = senders,
    unchangedRun, unchangedCloser,
  }

  // The end of a run lowers the scheduled bit (setAsIdle).
  action endRun = all {
    runner == Running,
    lastAction' = EndRun,
    runner' = Rescheduling,
    scheduled' = false,
    pendingRuns' = pendingRuns,
    announced' = announced, queue' = queue, senders' = senders, fate' = fate,
    unchangedCloser,
  }

  // and then reserves the mailbox again when work is left
  // (registerForExecution after setAsIdle).
  action rescheduleRun(mode: Mode): bool = all {
    runner == Rescheduling,
    lastAction' = RescheduleRun,
    runner' = Waiting,
    if (mode != SkipReschedule and hasWork(closed, queue, scheduled)) all {
      scheduled' = true,
      pendingRuns' = pendingRuns + 1,
    } else all {
      scheduled' = scheduled,
      pendingRuns' = pendingRuns,
    },
    announced' = announced, queue' = queue, senders' = senders, fate' = fate,
    unchangedCloser,
  }

  // ---- the close ----------------------------------------------------------

  action seal = all {
    closer == Open,
    lastAction' = Seal,
    closed' = true,
    closer' = Sealed,
    sealedAt' = announced,
    announced' = announced, queue' = queue, senders' = senders, fate' = fate,
    unchangedRun,
  }

  // The drain waits until every sender admitted before the seal has retired.
  action drain(mode: Mode): bool = all {
    closer == Sealed,
    announced == 0 or (mode == DrainEarly and announced == 1),
    lastAction' = Drain,
    closer' = Drained,
    fate' = if (mode == KeepQueue and queue == List("s1")) fate
      else SENDERS.mapBy(s => if (fate.get(s) == Queued) DrainedOut else fate.get(s)),
    queue' = if (mode == KeepQueue and queue == List("s1")) queue else List(),
    closed' = closed, sealedAt' = sealedAt,
    announced' = announced, senders' = senders,
    unchangedRun,
  }

  action step = {
    nondet sender = SENDERS.oneOf()
    any {
      announce(sender, replayMode), push(sender), retire(sender), reserve(sender, replayMode), startRun,
      takeMessage, endRun, rescheduleRun(replayMode), seal, drain(replayMode),
    }
  }

  // ---- invariants ----------------------------------------------------------

  pure def onTheWay(phase: SenderPhase): bool = phase == Admitted or phase == Pushed

  pure def beforeThePush(phase: SenderPhase): bool = phase == Idle or phase == Admitted

  // The count is the number of senders between their admission and their
  // retirement.
  val announcedCounted =
    announced == SENDERS.fold(0, (n, s) => if (onTheWay(senders.get(s))) n + 1 else n)

  // No sender is counted after the seal: the close waits only for those
  // admitted before it, however many come after.
  val noAdmissionAfterSeal = closer != Open implies announced <= sealedAt

  val drainWaitsForRetirement = closer == Drained implies announced == 0

  // No message reaches the queue after the drain.
  val nothingQueuedAfterDrain = closer == Drained implies queue.length() == 0

  // A message that left its sender is in exactly one place: the queue (as
  // many entries as queued messages), handled by the run, drained by the
  // close, or refused to dead letters; one that has not is nowhere.
  val noMessageLost = all {
    SENDERS.forall(s => beforeThePush(senders.get(s)) iff fate.get(s) == Unsent),
    SENDERS.forall(s => senders.get(s) == Refused iff fate.get(s) == DeadLetter),
    queue.length() == SENDERS.fold(0, (n, s) => if (fate.get(s) == Queued) n + 1 else n),
  }

  // A refused message never reached the queue, and the mailbox was closed.
  val refusedOnlyWhenClosed = SENDERS.exists(s => fate.get(s) == DeadLetter) implies closed

  // At most one run is handed out at a time, and the scheduled bit is up
  // exactly while one is.
  val oneRunAtATime = all {
    pendingRuns + (if (runner == Running) 1 else 0) <= 1,
    scheduled iff (pendingRuns > 0 or runner == Running),
  }

  // A message left in an open mailbox always has someone who will run it: a
  // run handed out, the run still going, or a sender that will reserve.
  val noStrandedMessage =
    (not(closed) and queue.length() > 0 and pendingRuns == 0 and runner == Waiting) implies
      SENDERS.exists(s => senders.get(s) == Admitted or senders.get(s) == Pushed or senders.get(s) == Reserving)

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
