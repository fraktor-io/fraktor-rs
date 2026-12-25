// SPDX-License-Identifier: Apache-2.0
// spec-kind: impl
// #2325, #2528, #2439: a sender of a normal message puts it on the queue of a
// mailbox without holding any mailbox lock, and a close drains what the queue
// holds without waiting for senders inside a custom queue.
//
// This is how a mailbox treats a queue that does not close on its drain, as a
// custom queue of the user does. The default queue closes on its drain, and
// mailbox_closing_queue is the model of a send to that one (#95).
//
// A sender checks the closed status bit, puts its message on the queue outside
// every mailbox lock, and then checks `drained` (published with `SeqCst` after
// the close's first drain). If `drained` is already set, the sender drains any
// late envelopes from the queue itself and routes them to dead letters. A close
// sets the closed status bit, drains the queue without waiting for any sender,
// publishes `drained` (`SeqCst`), and runs a conditional second drain if a
// message arrived between the first drain and `drained = true`.
//
// s1 sends (`Mailbox::enqueue`). s2 is the actor, which puts a stashed message
// ahead of the others (`Mailbox::enqueue_first`). The actor does so inside a
// run. The model does not tie s2 to the run, so it allows more orders than the
// code.
//
// The queue here sends a system message to its own mailbox whenever a message
// is put on it and whenever it is drained. Because the mailbox holds no lock
// around any call into its queue and `close` never waits for a sender, the
// queue always gets an answer (`Taken` while open, `TurnedAway` once closed).
//
// The queue may also stop its own actor. On a calling-thread dispatcher the
// stop runs the actor at once, on the thread that is still inside the queue, so
// the sender itself closes the mailbox (`closeInside`). That close must not
// wait for the senders inside the queue, because the one it would wait for is
// its own caller. The rule needs no name for the calling context, so it holds
// on a host that names none (`no_std`) as well. Pekko's `systemDispatch` runs
// the queue of the mailbox on the caller in the same way
// (`testkit/src/main/scala/org/apache/pekko/testkit/CallingThreadDispatcher.scala:223-230`,
// `:310-336`), and its `cleanUp` waits for nobody.
//
// The queue of a balancing team goes through the same steps when the system
// ends (`BalancingTeam::end`). Pekko's `BalancingDispatcher` puts a message on
// the shared queue outside every lock and has no close of that queue to wait in
// (`dispatch/BalancingDispatcher.scala:75-90`, `:106-109`).
//
// Pekko v2.0.0 (commit 9fbd2283b1cf701c90a1223bf621942c191db61f) calls the queue
// outside every lock and never waits for senders during `cleanUp`:
// - `Mailbox.enqueue` (`actor/src/main/scala/org/apache/pekko/dispatch/Mailbox.scala:106`)
// - `StashSupport.enqueueFirst` (`actor/src/main/scala/org/apache/pekko/actor/Stash.scala:270-277`)
// - `Mailbox.becomeClosed` and `cleanUp` (`Mailbox.scala:199-211`, `:354-370`): a
//   closed mailbox turns a message away, and what was queued before the close
//   goes to dead letters.
// - `systemEnqueue` (`Mailbox.scala:500-512`) puts a system message on a list
//   with a compare-and-set.
//
// Changed on purpose: the post-drain `drained` check and second drain have no
// counterpart in Pekko. In Pekko, a message that reaches the old queue after
// `cleanUp` is never read; here it becomes a dead letter without making `close`
// wait for senders (`docs/pekko-differences/2412-late-send-to-closing-mailbox.yaml`).
//
// After each accepted send the sender reserves the mailbox: it reads whether a
// run would have work and sets the scheduled bit, and only the reservation that
// turned the bit on hands a run out. The run takes messages while the mailbox
// is open, lowers the bit when it ends, and then reserves the mailbox again for
// what is left (`Mailbox.scala:262-276`, `MailboxRun::run`).
//
// Every sender sends one message, named after it. A message ends handled by
// the run, drained by the close, or routed to dead letters, once.
module mailbox_send_admission {
  import mailbox_queue_rules as contract from "../boundary/mailbox_queue_boundary"

  // Integer encodings for phases and fates (0-based) to avoid tagged-union
  // Variant SMT overhead across 8-9 Apalache BMC steps.
  type SenderPhase = int
  pure val Idle: SenderPhase = 0
  pure val Sending: SenderPhase = 1
  pure val Pushed: SenderPhase = 2
  pure val Reserving: SenderPhase = 3
  pure val Done: SenderPhase = 4
  pure val Refused: SenderPhase = 5

  type CloserPhase = int
  pure val Open: CloserPhase = 0
  // Closed status bit is set; first drain has not run yet.
  pure val Closing: CloserPhase = 1
  // First drain finished; `drained` flag and optional second drain not run yet.
  pure val Draining: CloserPhase = 2
  // `drained` is published and the conditional second drain finished.
  pure val Closed: CloserPhase = 3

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
  pure val SkipLateDrain: Mode = 1
  pure val SkipSecondDrain: Mode = 2
  pure val SkipPreCloseCheck: Mode = 3
  pure val KeepQueue: Mode = 4
  pure val SkipReschedule: Mode = 5
  pure val DoubleReserve: Mode = 6
  pure val BlockInsideQueue: Mode = 7
  pure val PutFirstInsideTheGate: Mode = 8
  pure val WaitForTheSenderInside: Mode = 9

  // What the mailbox said to the last system message of its own queue.
  type Answer = int
  pure val NotAsked: Answer = 0
  pure val Taken: Answer = 1
  pure val TurnedAway: Answer = 2
  // The queue waits for a lock that somebody holds until it is done.
  pure val NoAnswer: Answer = 3

  type Action =
    | Init
    | CheckClosed({ s: str })
    | Push({ s: str })
    | FinishPush({ s: str })
    | Reserve({ s: str })
    | StartRun
    | TakeMessage
    | EndRun
    | RescheduleRun
    | Close
    | CloseInside({ s: str })
    | FirstDrain
    | FinishClose
  pure val replayMode = Normal

  var lastAction: Action
  var closed: bool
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
  // Ghost flag recording whether a sender entered the queue after `closed`.
  var enteredAfterClose: bool
  var seen: contract::Contract

  pure def senderId(s: str): int = if (s == "s1") 1 else 2
  pure def senderName(id: int): str = if (id == 1) "s1" else "s2"
  def phaseOf(s: str): SenderPhase = if (s == "s1") s1Phase else s2Phase

  pure def beforeThePush(phase: SenderPhase): bool = phase == Idle or phase == Sending
  pure def willReserve(phase: SenderPhase): bool = phase == Sending or phase == Pushed or phase == Reserving

  pure def track(
    c: contract::Contract,
    nextClosed: bool,
    nextCloser: CloserPhase,
    nextQLen: int,
    nextS1Phase: SenderPhase,
    nextS2Phase: SenderPhase,
    nextS1Fate: Fate,
    nextS2Fate: Fate,
    nextPending: int,
    nextRunner: RunnerPhase,
    nextAnswer: Answer,
    nextEnteredAfterClose: bool,
  ): contract::Contract = {
    val runs = nextPending + (if (nextRunner == Running) 1 else 0)
    val drainedDone = nextCloser == Closed and nextS1Phase != Pushed and nextS2Phase != Pushed
    val refusalOk = ((nextS1Fate == DeadLetter or nextS2Fate == DeadLetter) implies nextClosed) and not(nextEnteredAfterClose)
    val conservationOk = and {
      beforeThePush(nextS1Phase) iff nextS1Fate == Unsent,
      beforeThePush(nextS2Phase) iff nextS2Fate == Unsent,
      nextQLen == (if (nextS1Fate == Queued) 1 else 0) + (if (nextS2Fate == Queued) 1 else 0),
    }
    val drainEmptyOk = nextCloser == Closed implies and {
      nextS1Fate == Queued implies nextS1Phase == Pushed,
      nextS2Fate == Queued implies nextS2Phase == Pushed,
    }
    contract::observe(
      c,
      nextClosed,
      drainedDone,
      nextQLen,
      runs,
      nextAnswer == NoAnswer,
      true,
      refusalOk,
      conservationOk,
      drainEmptyOk,
    )
  }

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
    enteredAfterClose' = false,
    seen' = contract::fresh,
  }

  action unchangedRun = all { scheduled' = scheduled, pendingRuns' = pendingRuns, runner' = runner }
  action unchangedCloser = all { closed' = closed, closer' = closer }
  action unchangedQueue = all { qLen' = qLen, q0' = q0, q1' = q1 }
  action unchangedSenders = all { s1Phase' = s1Phase, s2Phase' = s2Phase }
  action unchangedFates = all { s1Fate' = s1Fate, s2Fate' = s2Fate }

  pure def hasWork(isClosed: bool, len: int, isScheduled: bool): bool =
    not(isClosed) and len > 0 and not(isScheduled)

  // ---- a sender ------------------------------------------------------------

  // Pre-enqueue status check for a non-closing queue: a closed mailbox turns
  // the sender away immediately; an open one lets it call the queue without
  // taking any lock or waiting counter.
  action checkClosed(sender: str, mode: Mode): bool = {
    val isS1 = sender == "s1"
    val curPhase = if (isS1) s1Phase else s2Phase
    val refuses = closed and mode != SkipPreCloseCheck
    val nextPhase = if (refuses) Refused else Sending
    val nextS1Phase = if (isS1) nextPhase else s1Phase
    val nextS2Phase = if (isS1) s2Phase else nextPhase
    val nextS1Fate = if (refuses and isS1) DeadLetter else s1Fate
    val nextS2Fate = if (refuses and not(isS1)) DeadLetter else s2Fate
    val nextEnteredAfterClose = enteredAfterClose or (closed and not(refuses))
    all {
      curPhase == Idle,
      lastAction' = CheckClosed({ s: sender }),
      answer' = answer,
      s1Phase' = nextS1Phase,
      s2Phase' = nextS2Phase,
      s1Fate' = nextS1Fate,
      s2Fate' = nextS2Fate,
      enteredAfterClose' = nextEnteredAfterClose,
      seen' = track(
        seen, closed, closer, qLen, nextS1Phase, nextS2Phase,
        nextS1Fate, nextS2Fate, pendingRuns, runner, answer, nextEnteredAfterClose,
      ),
      unchangedQueue, unchangedRun, unchangedCloser,
    }
  }

  // s2 puts its message ahead of what is queued. The custom queue calls back
  // into its own mailbox with a system message.
  action push(sender: str, mode: Mode): bool = {
    val stuck = (mode == BlockInsideQueue and closed) or (mode == PutFirstInsideTheGate and sender == "s2")
    val isS1 = sender == "s1"
    val curPhase = if (isS1) s1Phase else s2Phase
    val id = senderId(sender)
    val nextQLen = qLen + 1
    val nextS1Fate = if (isS1) Queued else s1Fate
    val nextS2Fate = if (isS1) s2Fate else Queued
    val nextS1Phase = if (isS1) Pushed else s1Phase
    val nextS2Phase = if (isS1) s2Phase else Pushed
    val nextAnswer = if (stuck) NoAnswer else if (closed) TurnedAway else Taken
    all {
      curPhase == Sending,
      lastAction' = Push({ s: sender }),
      qLen' = nextQLen,
      q0' = if (qLen == 0 or not(isS1)) id else q0,
      q1' = if (qLen == 1) (if (isS1) id else q0) else q1,
      answer' = nextAnswer,
      s1Fate' = nextS1Fate,
      s2Fate' = nextS2Fate,
      s1Phase' = nextS1Phase,
      s2Phase' = nextS2Phase,
      enteredAfterClose' = enteredAfterClose,
      seen' = track(
        seen, closed, closer, nextQLen, nextS1Phase, nextS2Phase,
        nextS1Fate, nextS2Fate, pendingRuns, runner, nextAnswer, enteredAfterClose,
      ),
      unchangedRun, unchangedCloser,
    }
  }

  // Post-enqueue check on a non-closing queue: after a SeqCst fence the sender
  // reads `drained`. If the close already published `drained`, the sender
  // drains any late envelopes from the queue and routes them to dead letters.
  action finishPush(sender: str, mode: Mode): bool = {
    val isS1 = sender == "s1"
    val curPhase = if (isS1) s1Phase else s2Phase
    val checksDrained = closer == Closed and mode != SkipLateDrain
    val lateDrains = checksDrained and qLen > 0
    val nextQLen = if (lateDrains) 0 else qLen
    val nextS1Fate = if (lateDrains and s1Fate == Queued) DeadLetter else s1Fate
    val nextS2Fate = if (lateDrains and s2Fate == Queued) DeadLetter else s2Fate
    val nextPhase = if (lateDrains) Refused else Reserving
    val nextS1Phase = if (isS1) nextPhase else s1Phase
    val nextS2Phase = if (isS1) s2Phase else nextPhase
    all {
      curPhase == Pushed,
      lastAction' = FinishPush({ s: sender }),
      answer' = answer,
      qLen' = nextQLen,
      q0' = if (lateDrains) 0 else q0,
      q1' = if (lateDrains) 0 else q1,
      s1Fate' = nextS1Fate,
      s2Fate' = nextS2Fate,
      s1Phase' = nextS1Phase,
      s2Phase' = nextS2Phase,
      enteredAfterClose' = enteredAfterClose,
      seen' = track(
        seen, closed, closer, nextQLen, nextS1Phase, nextS2Phase,
        nextS1Fate, nextS2Fate, pendingRuns, runner, answer, enteredAfterClose,
      ),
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
    val nextS1Phase = if (isS1) Done else s1Phase
    val nextS2Phase = if (isS1) s2Phase else Done
    val nextPending = if (handsOut) pendingRuns + 1 else pendingRuns
    all {
      curPhase == Reserving,
      lastAction' = Reserve({ s: sender }),
      answer' = answer,
      s1Phase' = nextS1Phase,
      s2Phase' = nextS2Phase,
      scheduled' = if (handsOut) true else scheduled,
      pendingRuns' = nextPending,
      runner' = runner,
      enteredAfterClose' = enteredAfterClose,
      seen' = track(
        seen, closed, closer, qLen, nextS1Phase, nextS2Phase,
        s1Fate, s2Fate, nextPending, runner, answer, enteredAfterClose,
      ),
      unchangedQueue, unchangedFates, unchangedCloser,
    }
  }

  // ---- the run ------------------------------------------------------------

  action startRun = {
    val nextPending = pendingRuns - 1
    all {
      runner == Waiting,
      pendingRuns > 0,
      lastAction' = StartRun,
      answer' = answer,
      runner' = Running,
      pendingRuns' = nextPending,
      scheduled' = scheduled,
      enteredAfterClose' = enteredAfterClose,
      seen' = track(
        seen, closed, closer, qLen, s1Phase, s2Phase,
        s1Fate, s2Fate, nextPending, Running, answer, enteredAfterClose,
      ),
      unchangedQueue, unchangedSenders, unchangedFates, unchangedCloser,
    }
  }

  action takeMessage = {
    val nextQLen = qLen - 1
    val nextS1Fate = if (q0 == 1) Handled else s1Fate
    val nextS2Fate = if (q0 == 2) Handled else s2Fate
    all {
      runner == Running,
      not(closed),
      qLen > 0,
      lastAction' = TakeMessage,
      answer' = answer,
      s1Fate' = nextS1Fate,
      s2Fate' = nextS2Fate,
      qLen' = nextQLen,
      q0' = if (qLen == 2) q1 else 0,
      q1' = 0,
      enteredAfterClose' = enteredAfterClose,
      seen' = track(
        seen, closed, closer, nextQLen, s1Phase, s2Phase,
        nextS1Fate, nextS2Fate, pendingRuns, runner, answer, enteredAfterClose,
      ),
      unchangedSenders, unchangedRun, unchangedCloser,
    }
  }

  // The end of a run lowers the scheduled bit (`setAsIdle`).
  action endRun = all {
    runner == Running,
    lastAction' = EndRun,
    answer' = answer,
    runner' = Rescheduling,
    scheduled' = false,
    pendingRuns' = pendingRuns,
    enteredAfterClose' = enteredAfterClose,
    seen' = track(
      seen, closed, closer, qLen, s1Phase, s2Phase,
      s1Fate, s2Fate, pendingRuns, Rescheduling, answer, enteredAfterClose,
    ),
    unchangedQueue, unchangedSenders, unchangedFates, unchangedCloser,
  }

  // and then reserves the mailbox again when work is left
  // (`registerForExecution` after `setAsIdle`).
  action rescheduleRun(mode: Mode): bool = {
    val handsOut = mode != SkipReschedule and hasWork(closed, qLen, scheduled)
    val nextPending = if (handsOut) pendingRuns + 1 else pendingRuns
    all {
      runner == Rescheduling,
      lastAction' = RescheduleRun,
      answer' = answer,
      runner' = Waiting,
      scheduled' = if (handsOut) true else scheduled,
      pendingRuns' = nextPending,
      enteredAfterClose' = enteredAfterClose,
      seen' = track(
        seen, closed, closer, qLen, s1Phase, s2Phase,
        s1Fate, s2Fate, nextPending, Waiting, answer, enteredAfterClose,
      ),
      unchangedQueue, unchangedSenders, unchangedFates, unchangedCloser,
    }
  }

  // ---- the close ----------------------------------------------------------

  action close = all {
    closer == Open,
    lastAction' = Close,
    answer' = answer,
    closed' = true,
    closer' = Closing,
    enteredAfterClose' = enteredAfterClose,
    seen' = track(
      seen, true, Closing, qLen, s1Phase, s2Phase,
      s1Fate, s2Fate, pendingRuns, runner, answer, enteredAfterClose,
    ),
    unchangedQueue, unchangedSenders, unchangedFates, unchangedRun,
  }

  // The queue stops its own actor before it takes the message of `sender`, and
  // the whole close runs on that thread, between two steps of the sender. The
  // sender then goes on, and its own message is late.
  action closeInside(sender: str, mode: Mode): bool = {
    val waits = mode == WaitForTheSenderInside
    val nextCloser = if (waits) Closing else Closed
    val nextQLen = if (waits) qLen else 0
    val nextS1Fate = if (not(waits) and s1Fate == Queued) DrainedOut else s1Fate
    val nextS2Fate = if (not(waits) and s2Fate == Queued) DrainedOut else s2Fate
    val nextAnswer = if (waits) NoAnswer else answer
    all {
      phaseOf(sender) == Sending,
      closer == Open,
      lastAction' = CloseInside({ s: sender }),
      answer' = nextAnswer,
      closed' = true,
      closer' = nextCloser,
      s1Fate' = nextS1Fate,
      s2Fate' = nextS2Fate,
      qLen' = nextQLen,
      q0' = if (waits) q0 else 0,
      q1' = if (waits) q1 else 0,
      enteredAfterClose' = enteredAfterClose,
      seen' = track(
        seen, true, nextCloser, nextQLen, s1Phase, s2Phase,
        nextS1Fate, nextS2Fate, pendingRuns, runner, nextAnswer, enteredAfterClose,
      ),
      unchangedSenders, unchangedRun,
    }
  }

  // First drain runs immediately without waiting for any sender inside the queue.
  // `KeepQueue` marks the message it keeps in the unused `q1`, so that the
  // second drain keeps that one too, and none that came between the drains.
  action firstDrain(mode: Mode): bool = {
    val keep = mode == KeepQueue and qLen == 1 and q0 == 1
    val nextQLen = if (keep) qLen else 0
    val nextS1Fate = if (not(keep) and s1Fate == Queued) DrainedOut else s1Fate
    val nextS2Fate = if (not(keep) and s2Fate == Queued) DrainedOut else s2Fate
    all {
      closer == Closing,
      lastAction' = FirstDrain,
      answer' = TurnedAway,
      closer' = Draining,
      closed' = closed,
      s1Fate' = nextS1Fate,
      s2Fate' = nextS2Fate,
      qLen' = nextQLen,
      q0' = if (keep) q0 else 0,
      q1' = if (keep) q0 else 0,
      enteredAfterClose' = enteredAfterClose,
      seen' = track(
        seen, closed, Draining, nextQLen, s1Phase, s2Phase,
        nextS1Fate, nextS2Fate, pendingRuns, runner, TurnedAway, enteredAfterClose,
      ),
      unchangedSenders, unchangedRun,
    }
  }

  // Publishes `drained = true` (`SeqCst`) and performs the conditional second
  // drain if any sender pushed between the first drain and `drained = true`.
  action finishClose(mode: Mode): bool = {
    val skipsSecond = (mode == SkipSecondDrain and qLen > 0) or (mode == KeepQueue and qLen == 1 and q0 == 1 and q1 == 1)
    val nextQLen = if (skipsSecond) qLen else 0
    val nextS1Fate = if (not(skipsSecond) and s1Fate == Queued) DrainedOut else s1Fate
    val nextS2Fate = if (not(skipsSecond) and s2Fate == Queued) DrainedOut else s2Fate
    all {
      closer == Draining,
      lastAction' = FinishClose,
      answer' = answer,
      closer' = Closed,
      closed' = closed,
      s1Fate' = nextS1Fate,
      s2Fate' = nextS2Fate,
      qLen' = nextQLen,
      q0' = if (skipsSecond) q0 else 0,
      q1' = if (skipsSecond) q1 else 0,
      enteredAfterClose' = enteredAfterClose,
      seen' = track(
        seen, closed, Closed, nextQLen, s1Phase, s2Phase,
        nextS1Fate, nextS2Fate, pendingRuns, runner, answer, enteredAfterClose,
      ),
      unchangedSenders, unchangedRun,
    }
  }

  // Role-grouped `step` branches preserving all traced actions while keeping
  // Apalache's top-level disjunctions to 3 role choices.
  action step = any {
    {
      nondet sender = SENDERS.oneOf()
      val phase = phaseOf(sender)
      if (phase == Idle) checkClosed(sender, replayMode)
      else if (phase == Sending) push(sender, replayMode)
      else if (phase == Pushed) finishPush(sender, replayMode)
      else reserve(sender, replayMode)
    },
    {
      nondet take = Set(true, false).oneOf()
      if (runner == Waiting) all { not(take), startRun }
      else if (runner == Running and take) takeMessage
      else if (runner == Running) endRun
      else all { not(take), rescheduleRun(replayMode) }
    },
    {
      // Another thread closes the mailbox, or a sender that is inside the queue.
      nondet closedBy = Set("another", "s1", "s2").oneOf()
      if (closer == Open and closedBy != "another") closeInside(closedBy, replayMode)
      else if (closer == Open) close
      else if (closer == Closing) firstDrain(replayMode)
      else finishClose(replayMode)
    },
  }

  // ---- invariants ----------------------------------------------------------

  invariant contractKept = contract::contractHolds(seen)

  // No new sender enters the queue once the mailbox is closed.
  val closedTurnsNewSendersAway = not(enteredAfterClose)

  // Once the close has published `drained`, no message stays on the queue once
  // its sender has run its post-enqueue check.
  val nothingStrandedAfterClose = closer == Closed implies and {
    s1Fate == Queued implies s1Phase == Pushed,
    s2Fate == Queued implies s2Phase == Pushed,
  }

  // A message that left its sender is in exactly one place: the queue (as
  // many entries as queued messages), handled by the run, drained by the
  // close, or routed to dead letters; one that has not is nowhere. A sender
  // that got envelopes back (`Refused`) is done with its own message, but what
  // it carries may be the late message of the other sender: its own one may
  // have been handled or drained before its check.
  val noMessageLost = all {
    beforeThePush(s1Phase) iff s1Fate == Unsent,
    beforeThePush(s2Phase) iff s2Fate == Unsent,
    s1Phase == Refused implies s1Fate != Queued,
    s2Phase == Refused implies s2Fate != Queued,
    qLen == (if (s1Fate == Queued) 1 else 0) + (if (s2Fate == Queued) 1 else 0),
  }

  // A dead letter occurs only when the mailbox is closed.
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
    contractKept,
    closedTurnsNewSendersAway,
    nothingStrandedAfterClose,
    noMessageLost,
    refusedOnlyWhenClosed,
    oneRunAtATime,
    noStrandedMessage,
    theQueueGetsAnAnswer,
  }

  // ---- runs ---------------------------------------------------------------

  // A close never waits for a sender held inside a custom queue: the close
  // finishes first, and the late sender drains its own envelope to dead letters.
  run closePassesAHeldSenderTest =
    init.then(checkClosed("s1", Normal)).then(close).then(firstDrain(Normal)).then(finishClose(Normal))
      .expect(closer == Closed and senders.get("s1") == Sending and invariant)
      .then(push("s1", Normal)).expect(answer == TurnedAway and queue == List("s1") and invariant)
      .then(finishPush("s1", Normal))
      .expect(fate.get("s1") == DeadLetter and queue.length() == 0 and invariant)

  // A message pushed between the first drain and `drained = true` is caught by
  // the close's conditional second drain.
  run secondDrainTakesAMessageBetweenDrainsTest =
    init.then(checkClosed("s1", Normal)).then(close).then(firstDrain(Normal))
      .then(push("s1", Normal)).then(finishPush("s1", Normal))
      .expect(closer == Draining and queue == List("s1") and invariant)
      .then(finishClose(Normal))
      .expect(closer == Closed and fate.get("s1") == DrainedOut and queue.length() == 0 and invariant)

  // A sender arriving after the close is refused immediately without touching
  // the queue.
  run aSenderAfterTheCloseIsRefusedImmediatelyTest =
    init.then(checkClosed("s1", Normal)).then(close).then(checkClosed("s2", Normal))
      .expect(fate.get("s2") == DeadLetter and senders.get("s2") == Refused and invariant)

  // The queue calls its mailbox back while the close is passing it, and is
  // turned away without blocking.
  run aQueueCallsBackWhileTheClosePassesTest =
    init.then(checkClosed("s1", Normal)).then(close).then(push("s1", Normal))
      .expect(answer == TurnedAway and invariant)
      .then(firstDrain(Normal)).then(finishClose(Normal)).then(finishPush("s1", Normal))
      .expect(fate.get("s1") == DrainedOut and queue.length() == 0 and invariant)

  // Two senders that both push after `finishClose`: the first to finish drains
  // both envelopes to dead letters, and the second sees an empty drain.
  run twoLateSendersLoseNothingAfterCloseTest =
    init.then(checkClosed("s1", Normal)).then(checkClosed("s2", Normal))
      .then(close).then(firstDrain(Normal)).then(finishClose(Normal))
      .then(push("s1", Normal)).then(push("s2", Normal))
      .then(finishPush("s1", Normal)).then(finishPush("s2", Normal))
      .expect(fate.get("s1") == DeadLetter and fate.get("s2") == DeadLetter and queue.length() == 0 and invariant)

  // The close drained the message of s1 already, and s1 then takes the late
  // message of s2 to dead letters.
  run aDrainedSenderCarriesTheLateMessageOfAnotherTest =
    init.then(checkClosed("s1", Normal)).then(checkClosed("s2", Normal)).then(push("s1", Normal))
      .then(close).then(firstDrain(Normal)).then(finishClose(Normal)).then(push("s2", Normal))
      .then(finishPush("s1", Normal))
      .expect(fate.get("s1") == DrainedOut and fate.get("s2") == DeadLetter and invariant)
      .then(finishPush("s2", Normal)).expect(queue.length() == 0 and invariant)

  // The queue stops its own actor from inside `enqueue`: the close of the
  // sender's own thread returns, and the message becomes a dead letter once.
  run aSenderClosesFromInsideItsQueueTest =
    init.then(checkClosed("s1", Normal)).then(closeInside("s1", Normal))
      .expect(closer == Closed and senders.get("s1") == Sending and invariant)
      .then(push("s1", Normal)).expect(answer == TurnedAway and queue == List("s1") and invariant)
      .then(finishPush("s1", Normal))
      .expect(fate.get("s1") == DeadLetter and queue.length() == 0 and invariant)

  // The same from inside `enqueue_first`, with a message of another sender on
  // the queue: the close drains that one, and the actor's own one is late.
  run theActorClosesFromInsideItsQueueTest =
    init.then(checkClosed("s1", Normal)).then(push("s1", Normal)).then(checkClosed("s2", Normal))
      .then(closeInside("s2", Normal))
      .expect(fate.get("s1") == DrainedOut and queue.length() == 0 and invariant)
      .then(finishPush("s1", Normal)).then(push("s2", Normal)).then(finishPush("s2", Normal))
      .expect(fate.get("s1") == DrainedOut and fate.get("s2") == DeadLetter and invariant)

  // The actor puts a message ahead of the queued one, and the queue calls the
  // mailbox back meanwhile.
  run theActorPutsItsMessageFirstTest =
    init.then(checkClosed("s1", Normal)).then(push("s1", Normal)).then(finishPush("s1", Normal))
      .then(checkClosed("s2", Normal)).then(push("s2", Normal))
      .expect(answer == Taken and queue == List("s2", "s1") and invariant)

  run theDrainTakesWhatTheActorPutFirstTest =
    init.then(checkClosed("s2", Normal)).then(close).then(push("s2", Normal))
      .then(firstDrain(Normal)).then(finishClose(Normal)).then(finishPush("s2", Normal))
      .then(checkClosed("s1", Normal))
      .expect(fate.get("s2") == DrainedOut and fate.get("s1") == DeadLetter and invariant)

  // Two senders race to reserve; one run is handed out.
  run racingSendersHandOutOneRunTest =
    init.then(checkClosed("s1", Normal)).then(push("s1", Normal)).then(finishPush("s1", Normal))
      .then(checkClosed("s2", Normal)).then(push("s2", Normal)).then(finishPush("s2", Normal))
      .then(reserve("s1", Normal)).then(reserve("s2", Normal))
      .expect(pendingRuns == 1 and scheduled and invariant)

  // The run takes the messages in the order they reached the queue.
  run theRunTakesMessagesInOrderTest =
    init.then(checkClosed("s2", Normal)).then(push("s2", Normal)).then(finishPush("s2", Normal)).then(reserve("s2", Normal))
      .then(checkClosed("s1", Normal)).then(push("s1", Normal)).then(finishPush("s1", Normal))
      .then(startRun).then(takeMessage)
      .expect(fate.get("s2") == Handled and queue == List("s1") and invariant)

  // A message that arrives while the run still holds the bit is picked up by
  // the run's own reservation after it ends (review of PR #2366).
  run theEndOfARunReservesForTheRestTest =
    init.then(checkClosed("s1", Normal)).then(push("s1", Normal)).then(finishPush("s1", Normal)).then(reserve("s1", Normal))
      .then(startRun).then(takeMessage)
      .then(checkClosed("s2", Normal)).then(push("s2", Normal)).then(finishPush("s2", Normal)).then(reserve("s2", Normal))
      .then(endRun).then(rescheduleRun(Normal))
      .expect(scheduled and pendingRuns == 1 and queue == List("s2") and invariant)

  // A sender that reserves between the end of the run and its reservation
  // takes the run itself, and the run's own reservation loses.
  run aSenderBetweenTheEndAndTheReservationTakesTheRunTest =
    init.then(checkClosed("s1", Normal)).then(push("s1", Normal)).then(finishPush("s1", Normal)).then(reserve("s1", Normal))
      .then(startRun).then(takeMessage)
      .then(checkClosed("s2", Normal)).then(push("s2", Normal)).then(finishPush("s2", Normal))
      .then(endRun).then(reserve("s2", Normal)).then(rescheduleRun(Normal))
      .expect(scheduled and pendingRuns == 1 and runner == Waiting and invariant)

  // A closed mailbox hands its run nothing; the queued message is drained.
  run aClosedMailboxHandsTheRunNothingTest =
    init.then(checkClosed("s1", Normal)).then(push("s1", Normal)).then(finishPush("s1", Normal)).then(reserve("s1", Normal))
      .then(close).then(startRun).then(takeMessage).fail()

  // ---- negative-control runs ----------------------------------------------

  run skipLateDrainTest =
    init.then(checkClosed("s1", Normal)).then(close).then(firstDrain(Normal)).then(finishClose(Normal))
      .then(push("s1", Normal)).expect(invariant)
      .then(finishPush("s1", SkipLateDrain))
      .expect(not(nothingStrandedAfterClose) and queue == List("s1"))

  run skipSecondDrainTest =
    init.then(checkClosed("s1", Normal)).then(close).then(firstDrain(Normal))
      .then(push("s1", Normal)).then(finishPush("s1", Normal)).expect(invariant)
      .then(finishClose(SkipSecondDrain))
      .expect(not(nothingStrandedAfterClose) and queue == List("s1"))

  run skipPreCloseCheckTest =
    init.then(close).expect(invariant).then(checkClosed("s1", SkipPreCloseCheck))
      .expect(not(closedTurnsNewSendersAway) and senders.get("s1") == Sending)

  run keepQueueTest =
    init.then(checkClosed("s1", Normal)).then(push("s1", Normal)).then(finishPush("s1", Normal)).then(close).expect(invariant)
      .then(firstDrain(KeepQueue)).then(finishClose(KeepQueue))
      .expect(not(nothingStrandedAfterClose) and queue == List("s1"))

  run skipRescheduleTest =
    init.then(checkClosed("s1", Normal)).then(push("s1", Normal)).then(finishPush("s1", Normal)).then(reserve("s1", Normal))
      .then(startRun).then(takeMessage)
      .then(checkClosed("s2", Normal)).then(push("s2", Normal)).then(finishPush("s2", Normal)).then(reserve("s2", Normal))
      .then(endRun).expect(invariant).then(rescheduleRun(SkipReschedule))
      .expect(not(noStrandedMessage) and not(scheduled) and pendingRuns == 0 and queue == List("s2"))

  run doubleReserveTest =
    init.then(checkClosed("s1", Normal)).then(push("s1", Normal)).then(finishPush("s1", Normal))
      .then(checkClosed("s2", Normal)).then(push("s2", Normal)).then(finishPush("s2", Normal))
      .then(reserve("s1", Normal)).expect(invariant).then(reserve("s2", DoubleReserve))
      .expect(not(oneRunAtATime) and scheduled and pendingRuns == 2)

  // A lock held around a queue call or close wait would leave the queue unanswered.
  run blockInsideQueueTest =
    init.then(checkClosed("s1", Normal)).then(close).expect(invariant).then(push("s1", BlockInsideQueue))
      .expect(not(theQueueGetsAnAnswer))

  // `close` waited for every sender inside the queue before #2439, and so for
  // its own caller (cause 6 of #2528).
  run waitForTheSenderInsideTest =
    init.then(checkClosed("s1", Normal)).expect(invariant).then(closeInside("s1", WaitForTheSenderInside))
      .expect(not(theQueueGetsAnAnswer) and closer == Closing and senders.get("s1") == Sending)

  // enqueue_first ran inside the gate before #2528.
  run putFirstInsideTheGateTest =
    init.then(checkClosed("s2", Normal)).expect(invariant).then(push("s2", PutFirstInsideTheGate))
      .expect(not(theQueueGetsAnAnswer) and queue == List("s2"))
}
