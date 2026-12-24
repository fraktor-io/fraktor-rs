// SPDX-License-Identifier: Apache-2.0
// spec-kind: impl
// #95, #2528, #2439: a send to a mailbox whose queue closes on its drain, as
// the default queue does (`unbounded_queue.qnt`).
//
// A close turns the mailbox's status closed atomically and then drains its
// queue without holding any mailbox lock. A send takes no mailbox lock: it
// hands its message to the queue whatever the status says. A message that
// reaches the queue before the drain is taken by the drain, and a sender that
// comes after the drain gets its message back; both go to dead letters. So the
// mailbox needs neither a post-drain check nor a second drain for this queue.
// It uses both for a queue that does not close on its drain
// (`mailbox_send_admission.qnt`).
//
// A sender that gets its message back looks at the status, because a bounded
// queue also hands a message back when it is full, and then its sender waits
// for room. The status closes before the queue does, so no sender waits for
// room in a drained queue. The status never opens again, so the send and this
// look are one step here.
//
// The queue may be the user's, and its drain may send a system message to its
// own mailbox, as it does here. The mailbox is closed and turns the message
// away immediately, because the mailbox holds no lock around any queue call.
//
// In Pekko v2.0.0 (commit 9fbd2283b1cf701c90a1223bf621942c191db61f) a send
// does not look at the status either: a closed mailbox drains its queue to
// dead letters with `cleanUp`, outside every lock, and later sends go to the
// dead letter mailbox (`actor/src/main/scala/org/apache/pekko/dispatch/Mailbox.scala:106`,
// `:354-370`, `:542-550`). A system message to a closed mailbox goes to dead
// letters too (`:500-512`).
//
// Changed on purpose: the model is stricter than Pekko for a sender that read
// the mailbox before the close. In Pekko its message can reach the old queue
// after the drain, and then nobody reads it (`AbstractDispatcher.scala:279-285`,
// `Dispatcher.scala:80-84`). Here the queue closes on its drain and hands the
// envelope back to the sender
// (`docs/pekko-differences/2412-late-send-to-closing-mailbox.yaml`,
// `docs/pekko-differences/2412-message-queue-closes-on-drain.yaml`).
//
// After each send the sender reserves the mailbox: it reads whether a run
// would have work and sets the scheduled bit, and only the reservation that
// turned the bit on hands a run out (one step here, two in
// `mailbox_scheduling.qnt`). The run lowers the bit when it ends, and then
// reserves the mailbox again for what is left (`Mailbox.scala:262-272`,
// `MailboxRun::run`).
//
// Before each message the run looks at the status (`lookAtTheStatus`), and
// then it takes what the queue hands it (`takeMessage`). A close may come
// between the two, so a run may take one message after the status has closed,
// and no more. Pekko's run does the same (`Mailbox.scala:283-284`).
//
// An attached actor waits for its guardian, which builds the queue and starts
// the actor (one step here; its parts are in `unstarted_queue.qnt`). Until
// then a send checks the status, and the mailbox runs nothing. The mailbox may
// close before its queue is built. Nobody drains that queue later, so `settled`
// stays false and the status turns later sends away. What was kept goes to
// dead letters: the drain takes it, or the guardian hands it back if it comes
// between the two steps of the close.
//
// Every sender sends one message, named after it. A message ends handled by
// the run, drained by the close, or refused to dead letters, once.
module mailbox_closing_queue {
  import mailbox_queue_rules as contract from "../boundary/mailbox_queue_boundary"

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
  // The status let the run take a message.
  pure val Taking: RunnerPhase = 2
  pure val Rescheduling: RunnerPhase = 3

  // What the mailbox said to the system message that its queue sent from inside
  // the drain. The numbers are those of `mailbox_send_admission.qnt`, where an
  // open mailbox takes the message (1).
  type Answer = int
  pure val NotAsked: Answer = 0
  pure val TurnedAway: Answer = 2
  // The queue waits for a lock that its caller holds.
  pure val NoAnswer: Answer = 3

  type Mode = int
  pure val Normal: Mode = 0
  pure val AcceptAfterTheDrain: Mode = 1
  pure val RefuseOnceClosed: Mode = 2
  pure val SkipTheDrain: Mode = 3
  pure val SkipReschedule: Mode = 4
  pure val BuildOpen: Mode = 5
  pure val TakeFromAClosedMailbox: Mode = 6
  pure val WaitForRoomOnceRefused: Mode = 7
  pure val DrainInsideTheGate: Mode = 8
  pure val replayMode = Normal

  pure val SENDERS = Set("s1", "s2")

  type Action =
    | Init({ attached: bool })
    | Build
    | Send({ s: str })
    | Reserve({ s: str })
    | StartRun
    | LookAtTheStatus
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
  // Whether a send goes directly to the real queue.
  var settled: bool
  var closer: CloserPhase
  // Whether the queue that takes the sends is closed.
  var queueClosed: bool
  var answer: Answer
  var scheduled: bool
  // Runs handed out and not yet started.
  var pendingRuns: int
  var runner: RunnerPhase
  // Whether a sender was told that the queue is full.
  var waitsForRoom: bool
  // How many messages the run took from a mailbox whose status had closed
  // (ghost).
  var takenOnceClosed: int
  var seen: contract::Contract

  def sender(s: str): Sender = if (s == "s1") s1 else s2

  pure def countStage(e1: Sender, e2: Sender, stage: Stage): int =
    (if (e1.stage == stage) 1 else 0) + (if (e2.stage == stage) 1 else 0)

  def howMany(stage: Stage): int = countStage(s1, s2, stage)

  pure val idle: Sender = { phase: Idle, stage: Unsent, place: 0, arrival: 0 }

  pure def senderInOrder(e: Sender, e1: Sender, e2: Sender): bool =
    if (e.stage == Handled) e.arrival == e.place
    else if (e.stage == Drained) e.arrival == countStage(e1, e2, Handled) + e.place
    else if (e.stage == Queued) e.arrival == countStage(e1, e2, Handled) + countStage(e1, e2, Drained) + e.place
    else e.arrival == 0

  pure def track(
    c: contract::Contract,
    e1: Sender,
    e2: Sender,
    nextSettled: bool,
    nextCloser: CloserPhase,
    nextAnswer: Answer,
    nextPending: int,
    nextRunner: RunnerPhase,
  ): contract::Contract = {
    val runs = nextPending + (if (nextRunner == Running or nextRunner == Taking) 1 else 0)
    val queuedCount = countStage(e1, e2, Queued)
    val orderOk = senderInOrder(e1, e1, e2) and senderInOrder(e2, e1, e2)
    val refusalOk = countStage(e1, e2, Refused) > 0 implies (if (nextSettled) nextCloser == Closed else nextCloser != Open)
    val drainEmptyOk = nextCloser == Closed implies queuedCount == 0
    contract::observe(
      c,
      nextCloser != Open,
      nextCloser == Closed,
      queuedCount,
      runs,
      nextAnswer == NoAnswer,
      orderOk,
      refusalOk,
      true,
      drainEmptyOk,
    )
  }

  action initWith(attached: bool): bool = all {
    lastAction' = Init({ attached: attached }),
    s1' = idle,
    s2' = idle,
    built' = not(attached),
    settled' = not(attached),
    closer' = Open,
    queueClosed' = false,
    answer' = NotAsked,
    scheduled' = false,
    pendingRuns' = 0,
    runner' = Waiting,
    waitsForRoom' = false,
    takenOnceClosed' = 0,
    seen' = contract::fresh,
  }

  action init = {
    nondet attached = Set(false, true).oneOf()
    initWith(attached)
  }

  action sendersKeep = all { s1' = s1, s2' = s2, waitsForRoom' = waitsForRoom }
  action runnerIs(phase: RunnerPhase): bool = all { runner' = phase, takenOnceClosed' = takenOnceClosed }
  action runKeeps = all { scheduled' = scheduled, pendingRuns' = pendingRuns, runnerIs(runner) }
  action mailboxKeeps = all {
    built' = built,
    settled' = settled,
    closer' = closer,
    queueClosed' = queueClosed,
    answer' = answer,
  }

  // ---- the guardian --------------------------------------------------------

  pure def handedBack(e: Sender): Sender =
    if (e.stage != Queued) e else { ...e, stage: Refused, place: 0, arrival: 0 }

  // What was kept moves to the queue, in order, and the mailbox is reserved for
  // it. Once the status has closed, the guardian hands to dead letters what the
  // drain has not taken, and `settled` stays false.
  action build(mode: Mode): bool = {
    val nextSettled = closer == Open or mode == BuildOpen
    val e1 = if (closer == Open) s1 else handedBack(s1)
    val e2 = if (closer == Open) s2 else handedBack(s2)
    val handsOut = closer == Open and countStage(e1, e2, Queued) > 0 and not(scheduled)
    val nextPending = if (handsOut) pendingRuns + 1 else pendingRuns
    all {
      not(built),
      lastAction' = Build,
      built' = true,
      settled' = nextSettled,
      queueClosed' = false,
      s1' = e1,
      s2' = e2,
      waitsForRoom' = waitsForRoom,
      scheduled' = (scheduled or handsOut),
      pendingRuns' = nextPending,
      runnerIs(runner),
      closer' = closer,
      answer' = answer,
      seen' = track(seen, e1, e2, nextSettled, closer, answer, nextPending, runner),
    }
  }

  // ---- a sender ------------------------------------------------------------

  // Until the real queue takes over, the status turns a sender away, and
  // afterwards only the drained queue does.
  action send(s: str, mode: Mode): bool = {
    val refuses =
      if (not(settled)) closer != Open
      else (queueClosed and mode != AcceptAfterTheDrain) or (closer == Closing and mode == RefuseOnceClosed)
    val arrived = howMany(Queued) + howMany(Handled) + howMany(Drained)
    val nextS =
      if (refuses) { ...sender(s), phase: Done, stage: Refused }
      else { phase: Reserving, stage: Queued, place: howMany(Queued) + 1, arrival: arrived + 1 }
    val e1 = if (s == "s1") nextS else s1
    val e2 = if (s == "s2") nextS else s2
    all {
      sender(s).phase == Idle,
      lastAction' = Send({ s: s }),
      s1' = e1,
      s2' = e2,
      waitsForRoom' = (waitsForRoom or (refuses and (closer == Open or mode == WaitForRoomOnceRefused))),
      mailboxKeeps,
      runKeeps,
      seen' = track(seen, e1, e2, settled, closer, answer, pendingRuns, runner),
    }
  }

  action reserve(s: str): bool = {
    val nextS = { ...sender(s), phase: Done }
    val e1 = if (s == "s1") nextS else s1
    val e2 = if (s == "s2") nextS else s2
    val handsOut = built and closer == Open and howMany(Queued) > 0 and not(scheduled)
    val nextPending = if (handsOut) pendingRuns + 1 else pendingRuns
    all {
      sender(s).phase == Reserving,
      lastAction' = Reserve({ s: s }),
      s1' = e1,
      s2' = e2,
      waitsForRoom' = waitsForRoom,
      scheduled' = (scheduled or handsOut),
      pendingRuns' = nextPending,
      runnerIs(runner),
      mailboxKeeps,
      seen' = track(seen, e1, e2, settled, closer, answer, nextPending, runner),
    }
  }

  // ---- the run -------------------------------------------------------------

  action startRun = {
    val nextPending = pendingRuns - 1
    all {
      runner == Waiting,
      pendingRuns > 0,
      lastAction' = StartRun,
      runnerIs(Running),
      pendingRuns' = nextPending,
      scheduled' = scheduled,
      mailboxKeeps,
      sendersKeep,
      seen' = track(seen, s1, s2, settled, closer, answer, nextPending, Running),
    }
  }

  action lookAtTheStatus(mode: Mode): bool = all {
    runner == Running,
    closer == Open or mode == TakeFromAClosedMailbox,
    lastAction' = LookAtTheStatus,
    runnerIs(Taking),
    scheduled' = scheduled,
    pendingRuns' = pendingRuns,
    mailboxKeeps,
    sendersKeep,
    seen' = track(seen, s1, s2, settled, closer, answer, pendingRuns, Taking),
  }

  def taken(e: Sender): Sender =
    if (e.stage != Queued) e
    else if (e.place == 1) { ...e, stage: Handled, place: howMany(Handled) + 1 }
    else { ...e, place: e.place - 1 }

  // The queue may have nothing for the run, also because the close has drained
  // it since the run looked at the status.
  action takeMessage = {
    val e1 = taken(s1)
    val e2 = taken(s2)
    all {
      runner == Taking,
      lastAction' = TakeMessage,
      s1' = e1,
      s2' = e2,
      waitsForRoom' = waitsForRoom,
      runner' = Running,
      takenOnceClosed' = if (closer != Open and howMany(Queued) > 0) takenOnceClosed + 1 else takenOnceClosed,
      scheduled' = scheduled,
      pendingRuns' = pendingRuns,
      mailboxKeeps,
      seen' = track(seen, e1, e2, settled, closer, answer, pendingRuns, Running),
    }
  }

  // The end of a run lowers the scheduled bit (`setAsIdle`).
  action endRun = all {
    runner == Running,
    lastAction' = EndRun,
    runnerIs(Rescheduling),
    scheduled' = false,
    pendingRuns' = pendingRuns,
    mailboxKeeps,
    sendersKeep,
    seen' = track(seen, s1, s2, settled, closer, answer, pendingRuns, Rescheduling),
  }

  // and then reserves the mailbox again when work is left
  // (`registerForExecution` after `setAsIdle`).
  action rescheduleRun(mode: Mode): bool = {
    val handsOut = (mode != SkipReschedule) and closer == Open and howMany(Queued) > 0 and not(scheduled)
    val nextPending = if (handsOut) pendingRuns + 1 else pendingRuns
    all {
      runner == Rescheduling,
      lastAction' = RescheduleRun,
      runnerIs(Waiting),
      scheduled' = (scheduled or handsOut),
      pendingRuns' = nextPending,
      mailboxKeeps,
      sendersKeep,
      seen' = track(seen, s1, s2, settled, closer, answer, nextPending, Waiting),
    }
  }

  // ---- the close -----------------------------------------------------------

  pure def drained(e: Sender, mode: Mode): Sender =
    if (e.stage != Queued or mode == SkipTheDrain) e else { ...e, stage: Drained }

  // A sender, the run and the guardian may take their steps between the two
  // steps of a close.
  action close = all {
    closer == Open,
    lastAction' = Close,
    built' = built,
    settled' = settled,
    closer' = Closing,
    queueClosed' = queueClosed,
    answer' = answer,
    sendersKeep,
    runKeeps,
    seen' = track(seen, s1, s2, settled, Closing, answer, pendingRuns, runner),
  }

  // The drain waits for nobody.
  action drain(mode: Mode): bool = {
    val e1 = drained(s1, mode)
    val e2 = drained(s2, mode)
    val nextAnswer = if (mode == DrainInsideTheGate) NoAnswer else TurnedAway
    all {
      closer == Closing,
      lastAction' = Drain,
      built' = built,
      settled' = settled,
      closer' = Closed,
      queueClosed' = true,
      answer' = nextAnswer,
      s1' = e1,
      s2' = e2,
      waitsForRoom' = waitsForRoom,
      runKeeps,
      seen' = track(seen, e1, e2, settled, Closed, nextAnswer, pendingRuns, runner),
    }
  }

  action step = any {
    {
      nondet s = SENDERS.oneOf()
      val phase = sender(s).phase
      if (phase == Idle) send(s, replayMode) else reserve(s)
    },
    startRun,
    if (runner == Taking) takeMessage else lookAtTheStatus(replayMode),
    if (runner == Running) endRun else rescheduleRun(replayMode),
    if (closer == Open) close else drain(replayMode),
    build(replayMode),
  }

  // ---- invariants ----------------------------------------------------------

  invariant contractKept = contract::contractHolds(seen)

  // Every message that reached the queue is handled, drained, or still queued,
  // once and in the order of arrival.
  val firstInFirstOut = senderInOrder(s1, s1, s2) and senderInOrder(s2, s1, s2)

  val nothingQueuedAfterTheDrain = closer == Closed implies howMany(Queued) == 0

  // The queue turns a sender away, not the status, once sends go straight to
  // the real queue.
  val refusedOnlyAfterTheDrain =
    howMany(Refused) > 0 implies (if (settled) closer == Closed else closer != Open)

  // The mailbox answers its own queue, whoever called the queue.
  val theDrainGetsAnAnswer = answer != NoAnswer

  // A sender that waited for room in a drained queue would wait for nothing.
  val noSenderWaitsForRoom = not(waitsForRoom)

  // The run looks at the status before each message, so only the one it was
  // about to take when the status closed gets through.
  val oneMessageOnceClosed = takenOnceClosed <= 1

  // At most one run is handed out at a time, and the scheduled bit is up
  // exactly while one is.
  val runs = runner == Running or runner == Taking
  val oneRunAtATime = and {
    pendingRuns + (if (runs) 1 else 0) <= 1,
    scheduled iff (pendingRuns > 0 or runs),
  }

  // A message on the queue of a started, open mailbox always has someone who
  // will run it: a run handed out, the run still going, or a sender that will
  // reserve.
  val noStrandedMessage =
    (built and closer == Open and howMany(Queued) > 0 and pendingRuns == 0 and runner == Waiting) implies
      (s1.phase == Reserving or s2.phase == Reserving)

  val invariant = all {
    contractKept,
    firstInFirstOut,
    nothingQueuedAfterTheDrain,
    refusedOnlyAfterTheDrain,
    theDrainGetsAnAnswer,
    noSenderWaitsForRoom,
    oneMessageOnceClosed,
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
    initWith(false).then(send("s1", Normal)).then(reserve("s1")).then(startRun)
      .then(lookAtTheStatus(Normal)).then(takeMessage)
      .then(send("s2", Normal)).then(reserve("s2")).then(endRun).then(rescheduleRun(Normal))
      .expect(scheduled and pendingRuns == 1 and isAt(s2, Queued, 1) and invariant)

  // The status closes between the run's look and its take, so the run takes one
  // message more. The next look stops it, and the drain takes the rest.
  run aRunTakesOneMessageOnceTheStatusHasClosedTest =
    initWith(false).then(send("s1", Normal)).then(reserve("s1")).then(send("s2", Normal)).then(startRun)
      .then(lookAtTheStatus(Normal)).then(close).then(takeMessage)
      .expect(isAt(s1, Handled, 1) and takenOnceClosed == 1 and invariant)
      .then(drain(Normal)).expect(isAt(s2, Drained, 1) and invariant)

  run aClosedMailboxStopsTheRunTest =
    initWith(false).then(send("s1", Normal)).then(reserve("s1")).then(startRun).then(close)
      .then(lookAtTheStatus(Normal)).fail()

  // The close drains the queue between the run's look and its take, which finds
  // nothing.
  run aDrainLeavesTheRunNothingTest =
    initWith(false).then(send("s1", Normal)).then(reserve("s1")).then(startRun).then(lookAtTheStatus(Normal))
      .then(close).then(drain(Normal)).then(takeMessage)
      .expect(isAt(s1, Drained, 1) and takenOnceClosed == 0 and runner == Running and invariant)

  // What was kept until the queue was built comes first, and starting the
  // actor hands out the run for it.
  run theBuiltQueueTakesWhatWasKeptTest =
    initWith(true).then(send("s1", Normal)).then(reserve("s1")).expect(pendingRuns == 0 and invariant)
      .then(build(Normal)).expect(pendingRuns == 1).then(send("s2", Normal)).then(startRun)
      .then(lookAtTheStatus(Normal)).then(takeMessage)
      .expect(isAt(s1, Handled, 1) and isAt(s2, Queued, 1) and invariant)

  run aQueueBuiltAfterTheCloseTakesNothingTest =
    initWith(true).then(send("s1", Normal)).then(close).then(drain(Normal)).then(build(Normal))
      .then(send("s2", Normal)).expect(isAt(s1, Drained, 1) and s2.stage == Refused and invariant)

  // The guardian takes its turn between the two steps of the close.
  run aQueueBuiltDuringTheCloseHandsBackWhatWasKeptTest =
    initWith(true).then(send("s1", Normal)).then(reserve("s1")).then(close).then(build(Normal))
      .expect(s1.stage == Refused and not(settled) and pendingRuns == 0 and invariant)
      .then(send("s2", Normal)).then(drain(Normal)).expect(s2.stage == Refused and invariant)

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
    initWith(false).then(send("s1", Normal)).then(reserve("s1")).then(startRun)
      .then(lookAtTheStatus(Normal)).then(takeMessage)
      .then(send("s2", Normal)).then(reserve("s2")).then(endRun).expect(invariant)
      .then(rescheduleRun(SkipReschedule))
      .expect(not(noStrandedMessage) and pendingRuns == 0 and isAt(s2, Queued, 1))

  run buildOpenTest =
    initWith(true).then(close).then(drain(Normal)).then(build(BuildOpen)).expect(invariant).then(send("s1", Normal))
      .expect(not(nothingQueuedAfterTheDrain) and isAt(s1, Queued, 1))

  run takeFromAClosedMailboxTest =
    initWith(false).then(send("s1", Normal)).then(reserve("s1")).then(send("s2", Normal)).then(startRun).then(close)
      .then(lookAtTheStatus(TakeFromAClosedMailbox)).then(takeMessage).expect(invariant)
      .then(lookAtTheStatus(TakeFromAClosedMailbox)).then(takeMessage)
      .expect(not(oneMessageOnceClosed) and isAt(s2, Handled, 2))

  run waitForRoomOnceRefusedTest =
    initWith(false).then(close).then(drain(Normal)).expect(invariant).then(send("s1", WaitForRoomOnceRefused))
      .expect(not(noSenderWaitsForRoom) and s1.stage == Refused)

  // The close held the gate around the drain before #2528.
  run drainInsideTheGateTest =
    initWith(false).then(send("s1", Normal)).then(close).expect(invariant).then(drain(DrainInsideTheGate))
      .expect(not(theDrainGetsAnAnswer) and isAt(s1, Drained, 1))
}
