// spec-kind: impl
// #95: a send to a mailbox whose queue closes on its drain, as the default
// queue does (unbounded_queue.qnt).
//
// A close turns the mailbox's status closed and then drains its queue, both
// inside the gate. A send takes no gate: it hands its message to the queue
// whatever the status says. A message that reaches the queue before the drain
// is taken by the drain, and a sender that comes after the drain gets its
// message back; both go to dead letters. So the mailbox neither counts its
// senders nor waits for them. It does both for a queue that would still take
// a message after its drain (mailbox_send_admission.qnt).
//
// In Pekko v2.0.0 a send does not look at the status either: a closed mailbox
// drains its queue to dead letters with `cleanUp`, and later sends go to the
// dead letter mailbox
// (actor/src/main/scala/org/apache/pekko/dispatch/Mailbox.scala:106, :354-370).
//
// After each send the sender reserves the mailbox: it reads whether a run
// would have work and sets the scheduled bit, and only the reservation that
// turned the bit on hands a run out. The run takes messages while the mailbox
// is open, lowers the bit when it ends, and then reserves the mailbox again
// for what is left (Mailbox.scala:262-272, MailboxRun::run).
//
// An attached actor waits for its guardian, which builds the queue and starts
// the actor (build). Until then a send takes the gate, where it looks at the
// status, and the mailbox runs nothing. The mailbox may close before its queue
// is built. Nobody drains that queue later, so it takes over closed.
//
// Every sender sends one message, named after it. A message ends handled by
// the run, drained by the close, or refused to dead letters, once.
module mailbox_closing_queue {
  // Integers and one record per sender, because Apalache is slow on tagged
  // unions, maps and lists.
  type SenderPhase = int
  pure val Idle: SenderPhase = 0
  pure val Reserving: SenderPhase = 1
  pure val Done: SenderPhase = 2

  // Where a message is.
  type Stage = int
  pure val Unsent: Stage = 0
  pure val Queued: Stage = 1
  pure val Handled: Stage = 2
  pure val Drained: Stage = 3
  pure val Refused: Stage = 4

  // A sender and its message.
  type Sender = {
    phase: SenderPhase,
    stage: Stage,
    // The place of the message on the queue, among those handled, or among
    // those drained.
    place: int,
    // Its place among all that reached the queue (ghost).
    arrival: int,
  }

  type CloserPhase = int
  pure val Open: CloserPhase = 0
  // The status is closed and the queue is not drained yet.
  pure val Closing: CloserPhase = 1
  pure val Closed: CloserPhase = 2

  type RunnerPhase = int
  pure val Waiting: RunnerPhase = 0
  pure val Running: RunnerPhase = 1
  pure val Rescheduling: RunnerPhase = 2

  type Mode = int
  pure val Normal: Mode = 0
  pure val AcceptAfterTheDrain: Mode = 1
  pure val RefuseOnceClosed: Mode = 2
  pure val SkipTheDrain: Mode = 3
  pure val SkipReschedule: Mode = 4
  pure val BuildOpen: Mode = 5
  pure val replayMode = Normal

  pure val SENDERS = Set("s1", "s2")

  type Action =
    | Init({ attached: bool })
    | Build
    | Send({ s: str })
    | Reserve({ s: str })
    | StartRun
    | TakeMessage
    | EndRun
    | RescheduleRun
    | Close
    | Drain

  var lastAction: Action
  var s1: Sender
  var s2: Sender
  // Whether the actor's queue is built and the actor started.
  var built: bool
  var closer: CloserPhase
  // Whether the queue that takes the sends is closed.
  var queueClosed: bool
  var scheduled: bool
  // Runs handed out and not yet started.
  var pendingRuns: int
  var runner: RunnerPhase

  def sender(s: str): Sender = if (s == "s1") s1 else s2

  def howMany(stage: Stage): int = (if (s1.stage == stage) 1 else 0) + (if (s2.stage == stage) 1 else 0)

  pure val idle: Sender = { phase: Idle, stage: Unsent, place: 0, arrival: 0 }

  action initWith(attached: bool): bool = all {
    lastAction' = Init({ attached: attached }),
    s1' = idle,
    s2' = idle,
    built' = not(attached),
    closer' = Open,
    queueClosed' = false,
    scheduled' = false,
    pendingRuns' = 0,
    runner' = Waiting,
  }

  action init = {
    nondet attached = Set(false, true).oneOf()
    initWith(attached)
  }

  action senderSets(s: str, e: Sender): bool = all {
    s1' = if (s == "s1") e else s1,
    s2' = if (s == "s2") e else s2,
  }

  action sendersKeep = all { s1' = s1, s2' = s2 }
  action runKeeps = all { scheduled' = scheduled, pendingRuns' = pendingRuns, runner' = runner }
  action mailboxKeeps = all { built' = built, closer' = closer, queueClosed' = queueClosed }

  // The reservation: a started, open mailbox whose queue holds a message, with
  // the scheduled bit down, hands out one run.
  action reserveIf(starts: bool): bool = {
    val handsOut = starts and closer == Open and howMany(Queued) > 0 and not(scheduled)
    all {
      scheduled' = (scheduled or handsOut),
      pendingRuns' = if (handsOut) pendingRuns + 1 else pendingRuns,
    }
  }

  // ---- the guardian --------------------------------------------------------

  // What was kept moves to the queue, in order, and the mailbox is reserved
  // for it. A queue built after the close is closed before a sender sees it.
  action build(mode: Mode): bool = all {
    not(built),
    lastAction' = Build,
    built' = true,
    queueClosed' = (queueClosed and mode != BuildOpen),
    reserveIf(true),
    runner' = runner,
    closer' = closer,
    sendersKeep,
  }

  // ---- a sender ------------------------------------------------------------

  // Before the queue is built the status turns a sender away, and afterwards
  // only the queue does.
  action send(s: str, mode: Mode): bool = {
    val refuses =
      if (not(built)) closer != Open
      else (queueClosed and mode != AcceptAfterTheDrain) or (closer == Closing and mode == RefuseOnceClosed)
    val arrived = howMany(Queued) + howMany(Handled) + howMany(Drained)
    all {
      sender(s).phase == Idle,
      lastAction' = Send({ s: s }),
      senderSets(s,
        if (refuses) { ...sender(s), phase: Done, stage: Refused }
        else { phase: Reserving, stage: Queued, place: howMany(Queued) + 1, arrival: arrived + 1 }),
      mailboxKeeps,
      runKeeps,
    }
  }

  action reserve(s: str): bool = all {
    sender(s).phase == Reserving,
    lastAction' = Reserve({ s: s }),
    senderSets(s, { ...sender(s), phase: Done }),
    reserveIf(built),
    runner' = runner,
    mailboxKeeps,
  }

  // ---- the run -------------------------------------------------------------

  action startRun = all {
    runner == Waiting,
    pendingRuns > 0,
    lastAction' = StartRun,
    runner' = Running,
    pendingRuns' = pendingRuns - 1,
    scheduled' = scheduled,
    mailboxKeeps,
    sendersKeep,
  }

  def taken(e: Sender): Sender =
    if (e.stage != Queued) e
    else if (e.place == 1) { ...e, stage: Handled, place: howMany(Handled) + 1 }
    else { ...e, place: e.place - 1 }

  action takeMessage = all {
    runner == Running,
    closer == Open,
    howMany(Queued) > 0,
    lastAction' = TakeMessage,
    s1' = taken(s1),
    s2' = taken(s2),
    mailboxKeeps,
    runKeeps,
  }

  // The end of a run lowers the scheduled bit (setAsIdle).
  action endRun = all {
    runner == Running,
    lastAction' = EndRun,
    runner' = Rescheduling,
    scheduled' = false,
    pendingRuns' = pendingRuns,
    mailboxKeeps,
    sendersKeep,
  }

  // and then reserves the mailbox again when work is left
  // (registerForExecution after setAsIdle).
  action rescheduleRun(mode: Mode): bool = all {
    runner == Rescheduling,
    lastAction' = RescheduleRun,
    runner' = Waiting,
    reserveIf(mode != SkipReschedule),
    mailboxKeeps,
    sendersKeep,
  }

  // ---- the close -----------------------------------------------------------

  pure def drained(e: Sender, mode: Mode): Sender =
    if (e.stage != Queued or mode == SkipTheDrain) e else { ...e, stage: Drained }

  // A send that takes no gate may come between the two steps of a close. One
  // that takes it may not, so a close before the queue is built is one step.
  action close = all {
    closer == Open,
    lastAction' = Close,
    built' = built,
    closer' = if (built) Closing else Closed,
    queueClosed' = not(built),
    s1' = if (built) s1 else drained(s1, Normal),
    s2' = if (built) s2 else drained(s2, Normal),
    runKeeps,
  }

  // The drain waits for nobody.
  action drain(mode: Mode): bool = all {
    closer == Closing,
    lastAction' = Drain,
    built' = built,
    closer' = Closed,
    queueClosed' = true,
    s1' = drained(s1, mode),
    s2' = drained(s2, mode),
    runKeeps,
  }

  action step = any {
    {
      nondet s = SENDERS.oneOf()
      val phase = sender(s).phase
      if (phase == Idle) send(s, replayMode) else reserve(s)
    },
    startRun,
    takeMessage,
    if (runner == Running) endRun else rescheduleRun(replayMode),
    if (closer == Open) close else drain(replayMode),
    build(replayMode),
  }

  // ---- invariants ----------------------------------------------------------

  // Every message that reached the queue is handled, drained, or still queued,
  // once and in the order of arrival.
  def inOrder(e: Sender): bool =
    if (e.stage == Handled) e.arrival == e.place
    else if (e.stage == Drained) e.arrival == howMany(Handled) + e.place
    else if (e.stage == Queued) e.arrival == howMany(Handled) + howMany(Drained) + e.place
    else e.arrival == 0
  val firstInFirstOut = inOrder(s1) and inOrder(s2)

  val nothingQueuedAfterTheDrain = closer == Closed implies howMany(Queued) == 0

  // The queue turns a sender away, not the status.
  val refusedOnlyAfterTheDrain = howMany(Refused) > 0 implies closer == Closed

  // At most one run is handed out at a time, and the scheduled bit is up
  // exactly while one is.
  val oneRunAtATime = and {
    pendingRuns + (if (runner == Running) 1 else 0) <= 1,
    scheduled iff (pendingRuns > 0 or runner == Running),
  }

  // A message on the queue of a started, open mailbox always has someone who
  // will run it: a run handed out, the run still going, or a sender that will
  // reserve.
  val noStrandedMessage =
    (built and closer == Open and howMany(Queued) > 0 and pendingRuns == 0 and runner == Waiting) implies
      (s1.phase == Reserving or s2.phase == Reserving)

  val invariant = all {
    firstInFirstOut,
    nothingQueuedAfterTheDrain,
    refusedOnlyAfterTheDrain,
    oneRunAtATime,
    noStrandedMessage,
  }

  // ---- runs ----------------------------------------------------------------

  pure def isAt(e: Sender, stage: Stage, place: int): bool = e.stage == stage and e.place == place

  // A send between the two steps of a close reaches the queue, and the drain
  // takes its message.
  run aSendDuringTheCloseIsDrainedTest =
    initWith(false).then(send("s1", Normal)).then(close).then(send("s2", Normal)).then(drain(Normal))
      .expect(isAt(s1, Drained, 1) and isAt(s2, Drained, 2) and s2.phase == Reserving and invariant)
      .then(reserve("s2")).expect(pendingRuns == 0 and invariant)

  run aSendAfterTheDrainIsRefusedTest =
    initWith(false).then(close).then(drain(Normal)).then(send("s1", Normal))
      .expect(s1.stage == Refused and howMany(Queued) == 0 and invariant)

  // A message that arrives while the run still holds the bit is picked up by
  // the run's own reservation after it ends.
  run theEndOfARunReservesForTheRestTest =
    initWith(false).then(send("s1", Normal)).then(reserve("s1")).then(startRun).then(takeMessage)
      .then(send("s2", Normal)).then(reserve("s2")).then(endRun).then(rescheduleRun(Normal))
      .expect(scheduled and pendingRuns == 1 and isAt(s2, Queued, 1) and invariant)

  // A closed mailbox hands its run nothing; the drain takes what is queued.
  run aClosedMailboxHandsTheRunNothingTest =
    initWith(false).then(send("s1", Normal)).then(reserve("s1")).then(startRun).then(close).then(takeMessage).fail()

  // What was kept until the queue was built comes first, and starting the
  // actor hands out the run for it.
  run theBuiltQueueTakesWhatWasKeptTest =
    initWith(true).then(send("s1", Normal)).then(reserve("s1")).expect(pendingRuns == 0 and invariant)
      .then(build(Normal)).expect(pendingRuns == 1).then(send("s2", Normal)).then(startRun).then(takeMessage)
      .expect(isAt(s1, Handled, 1) and isAt(s2, Queued, 1) and invariant)

  run aQueueBuiltAfterTheCloseTakesNothingTest =
    initWith(true).then(send("s1", Normal)).then(close).then(build(Normal)).then(send("s2", Normal))
      .expect(isAt(s1, Drained, 1) and s2.stage == Refused and invariant)

  run acceptAfterTheDrainTest =
    initWith(false).then(close).then(drain(Normal)).expect(invariant).then(send("s1", AcceptAfterTheDrain))
      .expect(not(nothingQueuedAfterTheDrain) and isAt(s1, Queued, 1))

  run refuseOnceClosedTest =
    initWith(false).then(close).expect(invariant).then(send("s1", RefuseOnceClosed))
      .expect(not(refusedOnlyAfterTheDrain) and s1.stage == Refused)

  run skipTheDrainTest =
    initWith(false).then(send("s1", Normal)).then(close).expect(invariant).then(drain(SkipTheDrain))
      .expect(not(nothingQueuedAfterTheDrain) and isAt(s1, Queued, 1))

  run skipRescheduleTest =
    initWith(false).then(send("s1", Normal)).then(reserve("s1")).then(startRun).then(takeMessage)
      .then(send("s2", Normal)).then(reserve("s2")).then(endRun).expect(invariant)
      .then(rescheduleRun(SkipReschedule))
      .expect(not(noStrandedMessage) and pendingRuns == 0 and isAt(s2, Queued, 1))

  run buildOpenTest =
    initWith(true).then(close).then(build(BuildOpen)).expect(invariant).then(send("s1", Normal))
      .expect(not(nothingQueuedAfterTheDrain) and isAt(s1, Queued, 1))
}
