// SPDX-License-Identifier: Apache-2.0
// spec-kind: impl
// The mailbox of one actor and the dispatcher that schedules it on a pool of
// worker threads (docs/design/issue-234-multithread-executor.md, section 5).
//
// Pekko v2.0.0, actor/src/main/scala/org/apache/pekko:
// - The status word (dispatch/Mailbox.scala:47-55 and :160-230).
// - `dispatch`, `systemDispatch` and `registerForExecution`
//   (dispatch/Dispatcher.scala:80-84, :94-98 and :146-171), with
//   `canBeScheduledForExecution` (dispatch/Mailbox.scala:255-260).
// - `run`, `processMailbox` and `processAllSystemMessages`
//   (dispatch/Mailbox.scala:262-272, :277-294 and :303-347).
// - `becomeClosed` and `cleanUp` (dispatch/Mailbox.scala:199-211 and
//   :354-368), which `unregister` calls once the actor has stopped
//   (dispatch/AbstractDispatcher.scala:279-285).
// - `systemInvoke` and `invoke`, which catch every error that is not fatal
//   (actor/ActorCell.scala:490-555 and :568-585).
//
// Changed on purpose:
// - The model keeps the earlier gate steps while #2439 removed the mailbox gate
//   lock from the Rust mailbox.
// - A reservation reads the queues. In Pekko a sender passes a hint that its
//   message waits. A run may have handled the message by then, so that hint
//   asks for more runs that find nothing to do (design section 3.10).
// - One fetch_or sets the scheduled bit, also in a mailbox that has just
//   closed, where the bit means nothing. Pekko's compare-and-set leaves a
//   closed status alone.
// - After a fatal failure, the end of the system closes the mailboxes that are
//   still open (closeOutside). A mailbox and its actor refer to each other, and
//   only a close frees them. In Pekko the garbage collector does that, and only
//   the actor's own run closes its mailbox.
// - A run may end early after a message (yieldRun), which Pekko does not have.
//   The step is left from an earlier stage. No actor of the kernel asks for it
//   any more.
//
// Left out: the deadline of a run (`throughput-deadline-time`), and the
// exception that Pekko throws on to the caller when the pool has refused twice.
//
// It mirrors Pekko's Mailbox status (dispatch/Mailbox.scala: a closed bit, a
// scheduled bit and a suspend count) and the run loop of Mailbox.run with
// Dispatcher.registerForExecution. A sender enqueues and then asks the
// dispatcher to schedule the mailbox. Every reservation takes two steps, as
// in Pekko and in the kernel's MailboxStatus (design sections 3.8 and 3.10):
// it first reads whether the mailbox may be scheduled
// (Mailbox.canBeScheduledForExecution), then sets the scheduled bit with one
// fetch_or that looks at the closed and scheduled bits only (Pekko's
// shouldScheduleMask). Only the caller that turned the bit on in an open
// mailbox submits it to the pool, and the worker that takes the submission
// is the only one that runs the actor. Senders, the senders of system
// messages, the parent's decision and the end of a run all reserve this way.
// Between the two steps the work the caller saw may be gone, so a run may be
// submitted with nothing to do; Pekko has the same wasted run, and the user
// never sees it (submittedWithWorkOrStaleRead below).
//
// A run handles at most THROUGHPUT messages, applies the system messages
// itself (suspend, resume, terminate), clears the scheduled bit, and then
// asks to be scheduled again in case a message arrived while the bit was
// still set.
//
// System messages lie on a list of their own, whose front tells the run and
// every reservation whether one waits (Mailbox.hasSystemMessages). Here a
// send to that list, a look at it, and the close that takes what it holds are
// one action each. system_message_list.qnt takes them apart: a sender takes no
// lock, the run takes the whole list at once, and a mark at the front turns
// senders away after a close.
//
// Terminate stands for the whole stop of an actor that has no children: the
// run that handles it reaches finishTerminate, detaches the actor, and closes
// the mailbox (FaultHandling.finishTerminate, AbstractDispatcher.unregister).
// An actor with children stays open and suspended until its last child is
// gone; that state belongs to actor_termination.qnt (design section 5.4).
// Closing moves every normal message and every system message the mailbox
// still holds to dead letters, and a system message that arrives later goes
// there too (Mailbox.processAllSystemMessages, Mailbox.systemEnqueue). Pekko
// needs this for DeathWatch: a Watch that reaches a closed mailbox is answered
// from dead letters with a DeathWatchNotification.
//
// The gate is the one lock of the kernel's mailbox (Mailbox.gate, #1281). A
// send, and each step a run takes on the actor's slot, take it and let it go
// within one action. A system send never takes it. Since #2325 a
// normal send to a mailbox with a settled queue of its own takes no gate: it
// is admitted, and the close waits for every admitted sender before it
// drains (mailbox_send_admission.qnt), so a send is still one action against
// a close, as this model takes it. A close holds it
// across two: it takes the gate, closes the mailbox and moves out what it held
// (closeOutside, or processSystem with Terminate), and releaseGate lets the
// gate go. What the close moved out is let go of after releaseGate, outside
// the gate: the senders waiting for room are woken (wake), and the actor,
// which the close took from its slot or which the run hands back to a slot
// that has closed, is dropped (dropCell, then dropDone). A waker and the
// actor's Drop are code the mailbox does not own, and that code may call the
// same mailbox again while it runs (reenter). The kernel's lock is not
// re-entrant, so such a call made while the gate is held never returns.
// Pekko's mailbox has no lock of this kind: its status word changes by
// compare-and-set, and Mailbox.cleanUp hands what was left to dead letters
// with no lock held. The mistakes are actions that `step` leaves out:
//   wakeBugUnderLock, dropCellBugUnderLock : the close wakes the senders or
//                     drops the actor while it still holds the gate.
//
// The modes other than Fixed are the mistakes the design avoids. They are
// reached only through initWith in the runs below, so `init` (and the CI's
// `quint run --invariant=invariant`) explores the fixed mailbox only.
//   LostWakeup      : the run clears the scheduled bit and does not ask again.
//   CheckThenAct    : scheduling reads the bit and then sets it and submits
//                     without looking at what the bit was.
//   ExternalSuspend : a suspend from outside changes the count directly,
//                     while the runner may be inside `receive`.
//   LateEnqueue     : a sender checks `closed` and enqueues in two steps.
//   DropSystemOnClose : closing throws away the system messages that are left,
//                     as the first version of this model did (design review H2).
//   MessagesBeforeSystem : a run takes the next normal message without first
//                     handling the system messages that are waiting.
//   PartialDrain    : after a drain, the run starts on system messages that
//                     arrived later but takes a normal message before it has
//                     handled all of them (Devin's review on PR #236).
//   CloseDuringRun  : the executor closes the mailbox from outside while a run
//                     still holds the actor (stage 3, design section 11.11).
//   KeepQueuedRun   : closing from outside leaves the run that was already
//                     submitted in the pool (stage 3).
//   PanicKeepsScheduled : a run that unwinds puts the actor back but leaves
//                     the scheduled bit set (design 11.6 L5).
//   PanicAsRecoverable : a panic with no catcher is treated as if the system
//                     could go on: nothing owes the system's termination, so
//                     a Resume lost to the panic leaves the actor suspended for
//                     good (the first stage 3 design, design review High 1).
//   SilentSystemFailure : a system message whose handling fails under the
//                     catcher is dropped without its effect, and neither
//                     suspends the actor nor tells the parent (design review
//                     High 1).
//   RejectKeepsScheduled : a reservation the pool refused twice leaves the
//                     scheduled bit set, so the mailbox is never scheduled
//                     again (design 3.5, I15; stage 5a, #256).
//
// Stage 3 of #234 (design section 11.11) added the transitions below. From
// stage 4a (design section 11.12) the stop of an actor is the Terminate system
// message, which the actor's own run handles (OSystem(Terminate)), and
// closeOutside stands for the termination of the system only:
//   closeOutside : the system terminates (Executor::stop_all) and closes the
//                  mailbox outside every run. The system terminates between
//                  runs, never while a run holds the actor, and it takes the
//                  run that is still waiting in the pool out with it.
//   yieldRun     : a run gives the thread back right after a message whose
//                  handling left work that needs the actor in its slot (a
//                  failure, Kill); the executor does that work after the run
//                  returns (stages 3 to 4a; stage 4b makes it Failed).
//   panicInvoke, panicSystem : `receive` or a system message panics with no
//                  catcher. This is Pekko's fatal error, which escapes
//                  ActorCell.invoke: the guard does what the `finally` of
//                  Mailbox.run does (puts the actor back, clears the scheduled
//                  bit and reserves the mailbox again), the message is lost,
//                  the system messages behind it stay queued, and the
//                  system owes its termination (Pekko's uncaught exception
//                  handler terminates the system). closeOutside stands for that
//                  termination too.
//   failSystem   : a system message fails under the catcher (Pekko's NonFatal,
//                  caught for each message in systemInvoke). Its effect on
//                  the mailbox stays, the actor suspends itself and tells its
//                  parent (FaultHandling.handleInvokeFailure), and the run goes
//                  on with the rest of the system queue. Terminate never takes
//                  this path: a failing postStop is published and the stop
//                  completes (FaultHandling.finishTerminate).
//
// A run handles every waiting system message before it takes a normal message,
// at its start and again after each normal message (Mailbox.run calls
// processAllSystemMessages, then processMailbox, which calls it again after
// each message). A system message that arrives after that drain may still be
// overtaken by the one normal message taken next, but never by two. Once the
// run starts on a system message, it handles the whole queue before the next
// normal message (processAllSystemMessages loops until the queue is empty).
//
// CI runs 20 steps (scripts/quint-check-specs.sh). For deeper runs pass
// --backend=typescript: the default Rust backend can fail on this spec past
// about 25 steps with "invalid type: null, expected usize" (design 11.8 L1):
//   quint run --backend=typescript --invariant=invariant --max-steps=60 \
//     --max-samples=20000 crates/actor/kernel/specs/impl/mailbox_scheduling_impl.qnt

// The system messages of Pekko v2.0.0 without their fields (`dispatch/sysmsg/SystemMessage.scala:226-285`).
// `NoMessage` is no message but the end mark of a closed list, and is left out. The type is a module of
// its own so that system_replay_tail_impl.qnt and bubble_walker_impl.qnt import it without the state of
// this model.
module system_message_types {
  type SysMsg =
    | Create | Suspend | Resume | Recreate | Terminate | Supervise | Watch | Unwatch
    | Failed | DeathWatchNotification
}

module mailbox_scheduling {
  import system_message_types.*
  import mailbox_scheduling_rules as contract from "../boundary/mailbox_scheduling_boundary"

  pure val SENDERS = Set("s1", "s2")
  pure val WORKERS = Set("w1", "w2")
  // Who sends system messages from outside the actor (another actor or the system).
  pure val CONTROLLERS = Set("c1", "c2")
  // The parent's supervisor, which answers a failure with Resume.
  pure val PARENT = "p"
  pure val SENDS_PER_SENDER = 2
  pure val THROUGHPUT = 2
  pure val CONTROL_BUDGET = 2

  type Mode = Fixed | LostWakeup | CheckThenAct | ExternalSuspend | LateEnqueue | DropSystemOnClose
    | MessagesBeforeSystem | PartialDrain | CloseDuringRun | KeepQueuedRun
    | PanicKeepsScheduled | PanicAsRecoverable | SilentSystemFailure | RejectKeepsScheduled
  // What an outside caller asks for: a system message, or the termination of
  // the system, closeOutside (in stage 3 also the executor's synchronous stop).
  type Outside = OSystem(SysMsg) | OStop | OShutdownPool
  // mark: how many normal messages had been taken when the system message arrived.
  type SysEntry = { kind: SysMsg, mark: int }
  // SRegistering: enqueued, about to read whether the mailbox may be scheduled.
  // SFetching: read that it may, about to fetch_or the scheduled bit.
  // SChecked: under CheckThenAct, the sender saw the bit clear and will set it.
  // SEnqueuing: under LateEnqueue, the sender saw the mailbox open and will enqueue.
  type SenderPhase = SReady | SRegistering | SFetching | SChecked | SEnqueuing
  // The same two steps for a sender of system messages and for the parent.
  type RegPhase = RIdle | RReading | RFetching
  // Running, Invoking and Finishing hold the scheduled bit. Rescheduling has
  // cleared it and is about to read whether to ask again; Refetching read
  // that it should and is about to fetch_or.
  type WorkerPhase = Free | Running | Invoking | Finishing | Rescheduling | Refetching
  // DDraining: the run found a system message and is emptying the list.
  type DrainStep = DNone | DDraining
  // Where the actor is. WithRun: a run took it from its slot. Owed: a close
  // moved it out of its slot, or the run handed it back to a closed slot, and
  // nobody has dropped it yet. Dropping: its Drop is running.
  type CellAt = InSlot | WithRun | Owed | Dropping | Dropped

  type State = {
    closed: bool,
    scheduled: bool,
    suspendCount: int,
    queue: int,
    sys: List[SysEntry],
    sysBatch: List[SysEntry],
    submitted: int,
    controlLeft: int,
    pendingDecision: int,
    sent: int,
    processed: int,
    deadLettered: int,
    // System messages: sent, applied by the runner, and moved to dead letters.
    sysSent: int,
    sysProcessed: int,
    sysDeadLettered: int,
    // How many normal messages runs have taken (started handling) so far.
    started: int,
    // Ghost: suspends asked for from outside that no outside resume has answered yet.
    externalSuspendsPending: int,
    // Ghost: the submission in the pool was made by a caller that read work in
    // its first step, and the work was gone by its fetch_or.
    staleSubmission: bool,
    // A panic with no catcher has escaped a run (Pekko's fatal error). The
    // system owes its termination, which closes the mailbox.
    fatal: bool,
    // Ghost: the normal and system messages a fatal panic took with it. They
    // count in the conservation of messages, and only a fatal panic makes them.
    lostToFatal: int,
    sysLostToFatal: int,
    // A close holds the gate (#1281).
    gateHeld: bool,
    cell: CellAt,
    // The close has not yet woken the senders waiting for room.
    wakeOwed: bool,
    // Ghosts: a wake or a drop started while the gate was held, and a call
    // from that code came back to the mailbox while the gate was held.
    foreignCallUnderLock: bool,
    reentryUnderLock: bool,
    // The pool takes submissions. Once it is shut down it refuses them
    // (RejectedExecutionException; stage 5a, #256).
    poolOpen: bool,
    // Ghost: how many reservations the pool refused twice, each reported as
    // an Error on the event stream.
    rejected: int,
  }
  // drained: the run has handled every waiting system message since it last took a normal message.
  // drainMark: how many system messages had been handled when the run last saw the queue empty.
  // sawWork: in Refetching, whether the run's read found work (ghost).
  type Worker = { phase: WorkerPhase, batch: int, drained: bool, drainMark: int, drain: DrainStep, sawWork: bool }
  // sawWork: in SFetching, whether the sender's read found work (ghost).
  type Sender = { phase: SenderPhase, left: int, sawWork: bool }
  type Registrant = { phase: RegPhase, sawWork: bool }

  var mode: Mode
  var st: State
  var workers: str -> Worker
  var senders: str -> Sender
  // The controllers and the parent.
  var regs: str -> Registrant
  var seen: contract::Contract

  pure def track(c: contract::Contract, wk: str -> Worker, s: State): contract::Contract =
    contract::observe(
      c,
      WORKERS.filter(w => Set(Running, Invoking, Finishing).contains(wk.get(w).phase)).size() > 1,
      WORKERS.exists(w => wk.get(w).phase == Invoking and s.closed),
      WORKERS.exists(w => wk.get(w).phase == Invoking and s.suspendCount > 0),
      s.foreignCallUnderLock or s.reentryUnderLock,
    )

  // Mailbox.canBeScheduledForExecution: an open mailbox runs for any message,
  // a suspended one only for a system message, a closed one never.
  pure def canBeScheduled(s: State): bool =
    not(s.closed) and (if (s.suspendCount == 0) s.queue > 0 or s.sys.length() > 0 else s.sys.length() > 0)

  // Whether a reservation goes on to its fetch_or: a set scheduled bit makes
  // the fetch_or lose, so the reservation reads it first and stops there, as
  // Pekko's setAsScheduled reads the status before its compare-and-set (#2325).
  pure def mayReserve(s: State): bool = canBeScheduled(s) and not(s.scheduled)

  // What a run may do. Kept apart from canBeScheduled, so that a wrong
  // scheduling rule cannot also weaken the checks of itself.
  pure def hasWorkIn(s: State): bool =
    (s.suspendCount == 0 and s.queue > 0) or s.sys.length() > 0 or s.sysBatch.length() > 0

  // The second step of a reservation: fetch_or(SCHEDULED). The caller submits
  // only when neither the closed nor the scheduled bit was set before.
  //
  // When the pool refuses the submission, and refuses it again when it is
  // tried once more, the caller clears the bit it set and reports an Error
  // (Dispatcher.registerForExecution, Dispatcher.scala:146-172; I15).
  // RejectKeepsScheduled leaves the bit set.
  pure def fetchedOrIn(md: Mode, s: State, sawWork: bool): State =
    if (not(s.closed) and not(s.scheduled) and not(s.poolOpen))
      { ...s, scheduled: md == RejectKeepsScheduled, rejected: s.rejected + 1 }
    else if (not(s.closed) and not(s.scheduled))
      { ...s, scheduled: true, submitted: s.submitted + 1, staleSubmission: sawWork and not(hasWorkIn(s)) }
    else { ...s, scheduled: true }

  // Mailbox.release_cell: a run hands the actor back to its slot, or, when the
  // mailbox has closed, gets it back to drop outside the gate.
  pure def cellBack(s: State): CellAt = if (s.cell != WithRun) s.cell else if (s.closed) Owed else InSlot

  def gateFree: bool = not(st.gateHeld)

  def fetchedOr(s: State, sawWork: bool): State = fetchedOrIn(mode, s, sawWork)

  def phaseOf(w: str): WorkerPhase = workers.get(w).phase
  def countIn(phases: Set[WorkerPhase]): int = WORKERS.filter(w => phases.contains(phaseOf(w))).size()
  def active: int = countIn(Set(Running, Invoking, Finishing))
  def canInvoke(w: str): bool =
    not(st.closed) and st.suspendCount == 0 and st.queue > 0 and workers.get(w).batch < THROUGHPUT
  def hasWork: bool = hasWorkIn(st)
  def someoneWillRegister: bool =
    SENDERS.exists(s => Set(SRegistering, SFetching, SChecked, SEnqueuing).contains(senders.get(s).phase))
      or regs.keys().exists(r => regs.get(r).phase != RIdle)
      or countIn(Set(Rescheduling, Refetching)) > 0

  // ---- invariants --------------------------------------------------------

  // One actor is never run by two threads at once.
  val atMostOneRunner = active <= 1
  // The mailbox is in the pool at most once, and the scheduled bit says
  // exactly whether it is in the pool or being run.
  val scheduledMatchesTheRun =
    st.submitted + active <= 1 and (not(st.closed) implies (st.scheduled == (st.submitted + active == 1)))
  // An open mailbox with work is scheduled, or somebody is about to schedule
  // it, or the pool refuses to run it: the message then waits, and the refusal
  // was reported (I15).
  val noStrandedMessage =
    (not(st.closed) and not(st.scheduled) and hasWork) implies (someoneWillRegister or not(st.poolOpen))
  // I15: a reservation the pool refused leaves the scheduled bit down, so the
  // mailbox can be scheduled again. scheduledMatchesTheRun covers it; this
  // names the case for the runs below.
  val refusedLeavesTheBitDown = (st.rejected > 0 and st.submitted + active == 0 and not(st.closed)) implies not(st.scheduled)
  // `receive` never runs while the actor is suspended or after it is closed.
  val noInvokeWhileSuspended = WORKERS.forall(w => phaseOf(w) == Invoking implies st.suspendCount == 0)
  val noInvokeAfterClose = WORKERS.forall(w => phaseOf(w) == Invoking implies not(st.closed))
  // A closed mailbox holds nothing: what it held went to dead letters.
  val closedHoldsNothing = st.closed implies (st.queue == 0 and st.sys.length() == 0 and st.sysBatch.length() == 0)
  // A run hands back the thread after THROUGHPUT messages.
  val throughputRespected = WORKERS.forall(w => workers.get(w).batch <= THROUGHPUT)
  // Every message sent is processed, queued, being handled, or a dead letter.
  val messagesConserved =
    st.sent == st.processed + st.queue + st.deadLettered + countIn(Set(Invoking))
      + SENDERS.filter(s => senders.get(s).phase == SEnqueuing).size() + st.lostToFatal

  // Every system message sent is applied, still queued, in the active local
  // batch, a dead letter, or lost to a fatal panic.
  val systemMessagesConserved =
    st.sysSent == st.sysProcessed + st.sys.length() + st.sysBatch.length() + st.sysDeadLettered + st.sysLostToFatal
  // Only a fatal panic loses a message. A failure under the catcher handles
  // the message it failed on (failInvoke, failSystem) and loses nothing.
  val lossOnlyWhenFatal = (st.lostToFatal > 0 or st.sysLostToFatal > 0) implies st.fatal
  // I13 before stage 2: a submitted mailbox always has something its run may
  // do. The two-step reservation breaks it in a way Pekko allows (design
  // section 3.10), so it is not part of `invariant`; staleReadSubmitsARunTest
  // shows the case.
  val submittedOnlyWithWork = st.submitted > 0 implies (not(st.closed) and hasWork)
  // I13: a submitted mailbox has something its run may do, unless the caller
  // that submitted it read work in its first step and the work was gone by its
  // fetch_or. A suspended actor is never submitted for normal messages alone.
  val submittedWithWorkOrStaleRead = st.submitted > 0 implies (not(st.closed) and (hasWork or st.staleSubmission))
  // When nothing is in flight (no sender between its steps, no run, no
  // submission, no decision owed by the parent, no termination owed after a
  // fatal panic), an open mailbox has handled everything it may handle, and it
  // is suspended only if somebody asked for it. A failure under the catcher is
  // in flight until the parent has answered it, so it is no exception. After a
  // fatal panic the system promises only to terminate, as Pekko does: the
  // mailbox is not settled until it is closed.
  def settled: bool =
    SENDERS.forall(s => senders.get(s).phase == SReady) and countIn(Set(Free)) == WORKERS.size()
      and regs.keys().forall(r => regs.get(r).phase == RIdle)
      and st.submitted == 0 and st.pendingDecision == 0
      and (not(st.fatal) or st.closed)
  val settledMeansIdle =
    (settled and not(st.closed) and st.poolOpen) implies
      (st.sys.length() == 0 and st.sysBatch.length() == 0 and (st.suspendCount == 0 implies st.queue == 0)
        and (st.suspendCount > 0 implies st.externalSuspendsPending > 0))
  // A system message is overtaken by at most one normal message: the one a run
  // took right after its last drain, before the system message arrived.
  val systemBeforeNormal = st.sysBatch.concat(st.sys).foldl(true, (ok, e) => ok and st.started <= e.mark + 1)
  // No system message is handled between the drain and the normal message
  // taken after it: once the run starts on the system messages again, it has
  // to drain them all before the next normal message.
  val noSystemSinceDrain =
    WORKERS.forall(w => phaseOf(w) == Invoking implies st.sysProcessed == workers.get(w).drainMark)

  // A wake and a drop run outside the gate. The replay cannot see the gate,
  // so only the spec keeps these two (wakeUnderTheLockTest, dropUnderTheLockTest).
  val noForeignCallUnderLock = not(st.foreignCallUnderLock)
  // Nothing comes back to the mailbox while the gate is held.
  val noReentryUnderLock = not(st.reentryUnderLock)
  // An open mailbox keeps the actor: in its slot or with the run.
  val openMailboxKeepsTheActor = not(st.closed) implies Set(InSlot, WithRun).contains(st.cell)

  invariant contractKept = contract::contractHolds(seen)

  val invariant = contractKept and atMostOneRunner and scheduledMatchesTheRun and noStrandedMessage and noInvokeWhileSuspended
    and noInvokeAfterClose and closedHoldsNothing and throughputRespected and messagesConserved
    and systemMessagesConserved and submittedWithWorkOrStaleRead and settledMeansIdle and systemBeforeNormal
    and noSystemSinceDrain and lossOnlyWhenFatal
    and noForeignCallUnderLock and noReentryUnderLock and openMailboxKeepsTheActor and refusedLeavesTheBitDown

  // ---- initial states ----------------------------------------------------

  action initWith(md: Mode): bool = all {
    mode' = md,
    st' = {
      closed: false, scheduled: false, suspendCount: 0, queue: 0, sys: [], sysBatch: [], submitted: 0,
      controlLeft: CONTROL_BUDGET, pendingDecision: 0, sent: 0, processed: 0, deadLettered: 0,
      sysSent: 0, sysProcessed: 0, sysDeadLettered: 0, started: 0, externalSuspendsPending: 0,
      staleSubmission: false, fatal: false, lostToFatal: 0, sysLostToFatal: 0,
      gateHeld: false, cell: InSlot, wakeOwed: false, foreignCallUnderLock: false, reentryUnderLock: false,
      poolOpen: true, rejected: 0,
    },
    workers' = WORKERS.mapBy(_ => { phase: Free, batch: 0, drained: false, drainMark: 0, drain: DNone, sawWork: false }),
    senders' = SENDERS.mapBy(_ => { phase: SReady, left: SENDS_PER_SENDER, sawWork: false }),
    regs' = CONTROLLERS.union(Set(PARENT)).mapBy(_ => { phase: RIdle, sawWork: false }),
    seen' = contract::fresh,
  }

  action init = initWith(Fixed)

  // ---- senders -----------------------------------------------------------

  action setSender(s: str, phase: SenderPhase, left: int, sawWork: bool, after: State): bool = all {
    senders' = senders.set(s, { phase: phase, left: left, sawWork: sawWork }),
    st' = after,
    workers' = workers,
    regs' = regs,
    mode' = mode,
    seen' = track(seen, workers, after),
  }

  // ActorRef.tell. The fixed mailbox checks `closed` and enqueues under one
  // lock, so a message to a closed mailbox goes to dead letters instead.
  action send(s: str): bool = {
    val sd = senders.get(s)
    all {
      sd.phase == SReady,
      sd.left > 0,
      gateFree,
      if (st.closed)
        setSender(s, SReady, sd.left - 1, false, { ...st, sent: st.sent + 1, deadLettered: st.deadLettered + 1 })
      else if (mode == LateEnqueue) setSender(s, SEnqueuing, sd.left - 1, false, { ...st, sent: st.sent + 1 })
      else setSender(s, SRegistering, sd.left - 1, false, { ...st, sent: st.sent + 1, queue: st.queue + 1 }),
    }
  }

  // LateEnqueue only: the second half of a send, which no longer looks at `closed`.
  action enqueueLate(s: str): bool = all {
    senders.get(s).phase == SEnqueuing,
    setSender(s, SRegistering, senders.get(s).left, false, { ...st, queue: st.queue + 1 }),
  }

  // registerForExecution after the enqueue, first step: canBeScheduledForExecution.
  action register(s: str): bool = all {
    senders.get(s).phase == SRegistering,
    if (mode == CheckThenAct)
      setSender(s, if (canBeScheduled(st) and not(st.scheduled)) SChecked else SReady, senders.get(s).left, false, st)
    else if (mayReserve(st)) setSender(s, SFetching, senders.get(s).left, hasWork, st)
    else setSender(s, SReady, senders.get(s).left, false, st),
  }

  // Second step: setAsScheduled as one fetch_or.
  action fetchOr(s: str): bool = all {
    senders.get(s).phase == SFetching,
    setSender(s, SReady, senders.get(s).left, false, fetchedOr(st, senders.get(s).sawWork)),
  }

  // CheckThenAct only: set the bit and submit, without looking at what it was.
  action act(s: str): bool = all {
    senders.get(s).phase == SChecked,
    setSender(s, SReady, senders.get(s).left, false, { ...st, scheduled: true, submitted: st.submitted + 1 }),
  }

  // ---- control (another actor, the system, or the parent) ----------------

  action setState(after: State): bool = all {
    st' = after,
    workers' = workers,
    senders' = senders,
    regs' = regs,
    mode' = mode,
    seen' = track(seen, workers, after),
  }

  action setReg(r: str, phase: RegPhase, sawWork: bool, after: State): bool = all {
    regs' = regs.set(r, { phase: phase, sawWork: sawWork }),
    st' = after,
    workers' = workers,
    senders' = senders,
    mode' = mode,
    seen' = track(seen, workers, after),
  }

  // systemEnqueue, which does not wait for a close that holds the gate; then
  // registerForExecution in two steps (regRead, regFetchOr). A system message
  // to a closed mailbox is a dead letter (Mailbox.systemEnqueue hands it to the
  // dead-letter mailbox). Under ExternalSuspend a suspend changes the count
  // directly instead of going through the runner.
  action control(c: str, k: SysMsg): bool = all {
    regs.get(c).phase == RIdle,
    st.controlLeft > 0,
    val spent = {
      ...st,
      controlLeft: st.controlLeft - 1,
      sysSent: st.sysSent + 1,
      externalSuspendsPending:
        if (k == Suspend) st.externalSuspendsPending + 1
        else if (k == Resume and st.externalSuspendsPending > 0) st.externalSuspendsPending - 1
        else st.externalSuspendsPending,
    }
    if (st.closed)
      setState(if (mode == DropSystemOnClose) spent else { ...spent, sysDeadLettered: spent.sysDeadLettered + 1 })
    else if (mode == ExternalSuspend and k == Suspend)
      setState({ ...spent, suspendCount: spent.suspendCount + 1, sysProcessed: spent.sysProcessed + 1 })
    else setReg(c, RReading, false, { ...spent, sys: spent.sys.append({ kind: k, mark: st.started }) }),
  }

  // The parent's supervisor decides to resume the failed child.
  action decide: bool = all {
    st.pendingDecision > 0,
    not(st.closed),
    regs.get(PARENT).phase == RIdle,
    setReg(PARENT, RReading, false, {
      ...st,
      pendingDecision: st.pendingDecision - 1,
      sys: st.sys.append({ kind: Resume, mark: st.started }),
      sysSent: st.sysSent + 1,
    }),
  }

  action regRead(r: str): bool = all {
    regs.get(r).phase == RReading,
    if (mayReserve(st)) setReg(r, RFetching, hasWork, st) else setReg(r, RIdle, false, st),
  }

  action regFetchOr(r: str): bool = all {
    regs.get(r).phase == RFetching,
    setReg(r, RIdle, false, fetchedOr(st, regs.get(r).sawWork)),
  }

  // ---- workers -----------------------------------------------------------

  action setWorkerTo(w: str, wk: Worker, after: State): bool = {
    val nextWorkers = workers.set(w, wk)
    all {
      workers' = nextWorkers,
      st' = after,
      senders' = senders,
      regs' = regs,
      mode' = mode,
      seen' = track(seen, nextWorkers, after),
    }
  }

  action setWorker(w: str, phase: WorkerPhase, batch: int, after: State): bool =
    setWorkerTo(w, { ...workers.get(w), phase: phase, batch: batch }, after)

  // A pool thread takes the submitted mailbox and starts Mailbox.run.
  action take(w: str): bool = all {
    phaseOf(w) == Free,
    st.submitted > 0,
    gateFree,
    setWorkerTo(
      w,
      { ...workers.get(w), phase: Running, batch: 0, drained: false, drain: DNone },
      { ...st, submitted: st.submitted - 1, staleSubmission: false, cell: if (st.cell == InSlot) WithRun else st.cell },
    ),
  }

  // A system message waits: take the whole atomic list into the worker's local
  // batch (`self.system.take().reversed()`). Starting on the system messages
  // cancels the earlier drain: the run has to see both batch and list empty
  // once more before it takes a normal message.
  action beginDrain(w: str): bool = {
    val wk = workers.get(w)
    all {
      phaseOf(w) == Running,
      not(st.closed),
      st.sys.length() > 0,
      st.sysBatch.length() == 0,
      wk.drain == DNone,
      setWorkerTo(
        w,
        { ...wk, drain: DDraining, drained: mode == PartialDrain and wk.drained },
        { ...st, sysBatch: st.sys, sys: [] },
      ),
    }
  }

  // processAllSystemMessages, one message at a time from the local batch,
  // refilling from `st.sys` when the batch is empty. Terminate closes the
  // mailbox and moves what remains (both the local batch tail and any newer
  // arrivals on `st.sys`, plus normal messages) to dead letters.
  action processSystem(w: str): bool = {
    val activeBatch = if (st.sysBatch.length() > 0) st.sysBatch else st.sys
    val activeSys = if (st.sysBatch.length() > 0) st.sys else []
    all {
      phaseOf(w) == Running,
      not(st.closed),
      workers.get(w).drain == DDraining,
      activeBatch.length() > 0,
      val rest = { ...st, sysBatch: activeBatch.tail(), sys: activeSys, sysProcessed: st.sysProcessed + 1 }
      val after = match activeBatch.head().kind {
        | Suspend => { ...rest, suspendCount: rest.suspendCount + 1 }
        | Resume => { ...rest, suspendCount: if (rest.suspendCount > 0) rest.suspendCount - 1 else 0 }
        | Terminate => {
            ...rest,
            closed: true,
            scheduled: false,
            gateHeld: true,
            wakeOwed: true,
            queue: 0,
            sys: [],
            sysBatch: [],
            deadLettered: rest.deadLettered + rest.queue,
            sysDeadLettered:
              if (mode == DropSystemOnClose) rest.sysDeadLettered
              else rest.sysDeadLettered + rest.sysBatch.length() + rest.sys.length(),
          }
        // Nobody sends these here (`outside`, `decide`). They change neither the count nor the status.
        | Create => rest
        | Recreate => rest
        | Supervise => rest
        | Watch => rest
        | Unwatch => rest
        | Failed => rest
        | DeathWatchNotification => rest
      }
      setWorker(w, Running, workers.get(w).batch, after),
    }
  }

  // The run finds no system message in its local batch or on the atomic list,
  // so it may take a normal message.
  action drainDone(w: str): bool = {
    val wk = workers.get(w)
    all {
      phaseOf(w) == Running,
      not(st.closed),
      not(wk.drained),
      st.sysBatch.length() == 0,
      st.sys.length() == 0,
      setWorkerTo(w, { ...wk, drain: DNone, drained: true, drainMark: st.sysProcessed }, st),
    }
  }

  // processMailbox: dequeue one message and hand it to `receive`. The fixed run
  // takes it only right after a drain; MessagesBeforeSystem does not wait.
  action startInvoke(w: str): bool = all {
    phaseOf(w) == Running,
    canInvoke(w),
    workers.get(w).drained or mode == MessagesBeforeSystem,
    setWorkerTo(w, { ...workers.get(w), phase: Invoking, drained: false }, { ...st, queue: st.queue - 1, started: st.started + 1 }),
  }

  action endInvoke(w: str): bool = all {
    phaseOf(w) == Invoking,
    setWorker(w, Running, workers.get(w).batch + 1, { ...st, processed: st.processed + 1 }),
  }

  // `receive` failed: the actor suspends itself and tells its parent
  // (FaultHandling.handleInvokeFailure), and the run goes on with what is left.
  action failInvoke(w: str): bool = all {
    phaseOf(w) == Invoking,
    setWorker(w, Running, workers.get(w).batch + 1, {
      ...st,
      processed: st.processed + 1,
      suspendCount: st.suspendCount + 1,
      pendingDecision: st.pendingDecision + 1,
    }),
  }

  // The run has nothing more it may do: no system message waits and no drain
  // is under way, and no message can be handled (none queued, suspended, or
  // the budget is spent).
  action decideFinish(w: str): bool = all {
    phaseOf(w) == Running,
    gateFree,
    st.closed or (not(canInvoke(w)) and st.sys.length() == 0 and st.sysBatch.length() == 0 and workers.get(w).drain == DNone),
    setWorker(w, Finishing, workers.get(w).batch, st),
  }

  // setAsIdle. The fixed run asks to be scheduled again; LostWakeup does not.
  action finishIdle(w: str): bool = all {
    phaseOf(w) == Finishing,
    gateFree,
    setWorkerTo(
      w,
      { ...workers.get(w), phase: if (mode == LostWakeup) Free else Rescheduling, batch: 0, drained: false, drain: DNone },
      { ...st, scheduled: false, cell: cellBack(st) },
    ),
  }

  // registerForExecution(this, false, false) at the end of Mailbox.run, first
  // step: canBeScheduledForExecution.
  action finishRegister(w: str): bool = all {
    phaseOf(w) == Rescheduling,
    if (mayReserve(st)) setWorkerTo(w, { ...workers.get(w), phase: Refetching, sawWork: hasWork }, st)
    else setWorkerTo(w, { ...workers.get(w), phase: Free, sawWork: false }, st),
  }

  // Second step: fetch_or. A win is RunOutcome::Again in the kernel.
  action finishFetchOr(w: str): bool = all {
    phaseOf(w) == Refetching,
    setWorkerTo(w, { ...workers.get(w), phase: Free, sawWork: false }, fetchedOr(st, workers.get(w).sawWork)),
  }

  // ---- stage 3 (design section 11.11) ------------------------------------

  // The termination of the system (Executor::stop_all), which is also what a
  // fatal panic owes, and in stage 3 the executor's synchronous stop: it
  // closes the mailbox outside every run, moves what the mailbox held to dead
  // letters, and takes the run still waiting in the pool out of the pool. It
  // never closes a mailbox a worker holds (the system terminates between runs;
  // design 11.11.5 and 11.12); CloseDuringRun does, and KeepQueuedRun leaves
  // the waiting run in the pool.
  action closeOutside: bool = all {
    not(st.closed),
    gateFree,
    mode == CloseDuringRun or countIn(Set(Free)) == WORKERS.size(),
    setState({
      ...st,
      closed: true,
      gateHeld: true,
      wakeOwed: true,
      cell: if (st.cell == InSlot) Owed else st.cell,
      queue: 0,
      sys: [],
      sysBatch: [],
      deadLettered: st.deadLettered + st.queue,
      sysDeadLettered: st.sysDeadLettered + st.sys.length() + st.sysBatch.length(),
      submitted: if (mode == KeepQueuedRun) st.submitted else 0,
      staleSubmission: if (mode == KeepQueuedRun) st.staleSubmission else false,
    }),
  }

  // The run ends early after a message whose handling left work for the
  // executor that needs the actor back in its slot. It ends the way a run that
  // spent its throughput does: with no system message waiting and no drain
  // under way.
  action yieldRun(w: str): bool = all {
    phaseOf(w) == Running,
    not(st.closed),
    workers.get(w).batch > 0,
    st.sys.length() == 0,
    st.sysBatch.length() == 0,
    workers.get(w).drain == DNone,
    setWorker(w, Finishing, workers.get(w).batch, st),
  }

  // The guard of MailboxRun::run when the run unwinds, which is the `finally`
  // of Pekko's Mailbox.run: the actor goes back, and the scheduled bit comes
  // down before the mailbox is reserved again (finishRegister). The panic had
  // no catcher, so it is fatal and the system owes its termination (design
  // 11.11.2). PanicKeepsScheduled leaves the bit set and the thread gone;
  // PanicAsRecoverable goes on as if nothing had happened.
  action unwind(w: str, after: State): bool = setWorkerTo(
    w,
    {
      ...workers.get(w),
      phase: if (mode == PanicKeepsScheduled) Free else Rescheduling,
      batch: 0,
      drained: false,
      drain: DNone,
    },
    {
      ...after,
      cell: cellBack(after),
      scheduled: if (mode == PanicKeepsScheduled) after.scheduled else false,
      fatal: after.fatal or mode != PanicAsRecoverable,
    },
  )

  // `receive` panics with no catcher: the message it was handling is lost.
  action panicInvoke(w: str): bool = all {
    phaseOf(w) == Invoking,
    gateFree,
    unwind(w, { ...st, lostToFatal: st.lostToFatal + 1 }),
  }

  // A system message panics with no catcher while the run empties the system
  // queue: that message and the remaining messages of the taken local batch
  // are lost (`Mailbox.scala:305-318`), while any newer arrivals on `st.sys`
  // stay queued for the next run.
  action panicSystem(w: str): bool = {
    val activeBatch = if (st.sysBatch.length() > 0) st.sysBatch else st.sys
    val activeSys = if (st.sysBatch.length() > 0) st.sys else []
    all {
      phaseOf(w) == Running,
      not(st.closed),
      workers.get(w).drain == DDraining,
      activeBatch.length() > 0,
      unwind(w, { ...st, sysBatch: [], sys: activeSys, sysLostToFatal: st.sysLostToFatal + activeBatch.length() }),
    }
  }

  // A system message fails under the catcher (systemInvoke catches each one).
  // Its effect on the mailbox stays, then the actor suspends itself and asks
  // its parent, as failInvoke does, and the drain goes on. Terminate is left
  // out: a failing postStop is published and the stop completes, which is
  // processSystem. SilentSystemFailure drops the message instead.
  action failSystem(w: str): bool = {
    val activeBatch = if (st.sysBatch.length() > 0) st.sysBatch else st.sys
    val activeSys = if (st.sysBatch.length() > 0) st.sys else []
    all {
      phaseOf(w) == Running,
      not(st.closed),
      workers.get(w).drain == DDraining,
      activeBatch.length() > 0,
      activeBatch.head().kind != Terminate,
      val rest = { ...st, sysBatch: activeBatch.tail(), sys: activeSys, sysProcessed: st.sysProcessed + 1 }
      val applied = match activeBatch.head().kind {
        | Suspend => rest.suspendCount + 1
        | Resume => if (rest.suspendCount > 0) rest.suspendCount - 1 else 0
        | _ => rest.suspendCount
      }
      val after =
        if (mode == SilentSystemFailure) rest
        else { ...rest, suspendCount: applied + 1, pendingDecision: rest.pendingDecision + 1 }
      setWorker(w, Running, workers.get(w).batch, after),
    }
  }

  // ---- the gate of a close (#1281) ----------------------------------------

  // The close lets the gate go: Mailbox::close returns what it moved out.
  action releaseGate: bool = all {
    st.gateHeld,
    setState({ ...st, gateHeld: false }),
  }

  // A wake or the start of a drop: code the mailbox does not own. It records
  // whether the gate was still held when it started.
  pure def foreignCall(s: State): State = { ...s, foreignCallUnderLock: s.foreignCallUnderLock or s.gateHeld }

  // Mailbox::close wakes the senders that wait for room in the drained queue,
  // after it has let the gate go; each finds the mailbox closed.
  action wake: bool = all {
    st.wakeOwed,
    gateFree,
    setState({ ...foreignCall(st), wakeOwed: false }),
  }

  // The caller of close, or the guard of the run, drops the actor it got back.
  action dropCell: bool = all {
    st.cell == Owed,
    gateFree,
    setState({ ...foreignCall(st), cell: Dropping }),
  }

  // The actor's Drop sends to its own mailbox. The send takes the gate, so it
  // records whether the gate was held; the mailbox is closed, and the message
  // is a dead letter.
  action reenter: bool = all {
    st.cell == Dropping,
    setState({
      ...st,
      sent: st.sent + 1,
      deadLettered: st.deadLettered + 1,
      reentryUnderLock: st.reentryUnderLock or st.gateHeld,
    }),
  }

  action dropDone: bool = all {
    st.cell == Dropping,
    setState({ ...st, cell: Dropped }),
  }

  // The mistakes, which `step` leaves out: the close wakes the senders or
  // drops the actor before it lets the gate go.
  action wakeBugUnderLock: bool = all {
    st.wakeOwed,
    st.gateHeld,
    setState({ ...foreignCall(st), wakeOwed: false }),
  }

  action dropCellBugUnderLock: bool = all {
    st.cell == Owed,
    st.gateHeld,
    setState({ ...foreignCall(st), cell: Dropping }),
  }

  // The termination is one of the outside operations, not a branch of its
  // own: as its own branch it was enabled at every step of an open mailbox with
  // no run, closed the mailbox early in most traces, and halved the average
  // length of a trace (design 11.11.10).
  action outside(c: str, op: Outside): bool = match op {
    | OSystem(k) => control(c, k)
    | OStop => closeOutside
    | OShutdownPool => shutdownPool
  }

  // The pool stops taking submissions (ExecutorService.shutdown). A run
  // already in the pool or running still finishes; later reservations are
  // refused.
  action shutdownPool: bool = all {
    st.poolOpen,
    setState({ ...st, poolOpen: false }),
  }

  action step = {
    nondet s = SENDERS.oneOf()
    nondet w = WORKERS.oneOf()
    nondet c = CONTROLLERS.oneOf()
    nondet r = CONTROLLERS.union(Set(PARENT)).oneOf()
    nondet op = Set(OSystem(Suspend), OSystem(Resume), OSystem(Terminate), OStop, OShutdownPool).oneOf()
    any {
      send(s), enqueueLate(s), register(s), fetchOr(s), act(s),
      outside(c, op), decide, regRead(r), regFetchOr(r),
      take(w), beginDrain(w), processSystem(w), drainDone(w), startInvoke(w), endInvoke(w),
      failInvoke(w), decideFinish(w), finishIdle(w), finishRegister(w), finishFetchOr(w),
      yieldRun(w), panicInvoke(w), panicSystem(w), failSystem(w),
      releaseGate, wake, dropCell, reenter, dropDone,
    }
  }

  // ---- runs: the fixed mailbox -------------------------------------------

  // A message that arrives while the run is finishing is picked up by the
  // run's own second registration.
  run lateMessageIsRescheduledTest =
    initWith(Fixed).then(send("s1")).then(register("s1")).then(fetchOr("s1")).then(take("w1"))
      .then(drainDone("w1")).then(startInvoke("w1")).then(endInvoke("w1")).then(decideFinish("w1"))
      .then(send("s2")).then(register("s2"))
      .then(finishIdle("w1")).then(finishRegister("w1")).then(finishFetchOr("w1"))
      .expect(st.scheduled and st.submitted == 1 and noStrandedMessage)

  // Two senders race to schedule; the fetch_or lets one submission through.
  run racingSendersSubmitOnceTest =
    initWith(Fixed).then(send("s1")).then(send("s2")).then(register("s1")).then(register("s2"))
      .then(fetchOr("s1")).then(fetchOr("s2"))
      .expect(st.submitted == 1 and st.scheduled)

  run secondWorkerFindsNothingToTakeTest =
    initWith(Fixed).then(send("s1")).then(send("s2")).then(register("s1")).then(register("s2"))
      .then(fetchOr("s2")).then(fetchOr("s1")).then(take("w1")).then(take("w2")).fail()

  // A sender reads work, the running actor handles it, and the sender's
  // fetch_or then submits a run with nothing to do. Pekko allows this; the
  // I13 of the first version of this model did not (design section 3.10).
  // Both senders read before either sets the bit, as a sender that reads the
  // bit set stops there (#2325).
  run staleReadSubmitsARunTest =
    initWith(Fixed).then(send("s1")).then(send("s2")).then(register("s1")).then(register("s2"))
      .then(fetchOr("s1")).then(take("w1"))
      .then(drainDone("w1")).then(startInvoke("w1")).then(endInvoke("w1"))
      .then(drainDone("w1")).then(startInvoke("w1")).then(endInvoke("w1"))
      .then(decideFinish("w1")).then(finishIdle("w1")).then(finishRegister("w1"))
      .then(fetchOr("s2"))
      .expect(st.submitted == 1 and not(hasWork) and st.staleSubmission
        and submittedWithWorkOrStaleRead and not(submittedOnlyWithWork) and invariant)

  // After THROUGHPUT messages the run must hand the thread back.
  run throughputYieldsTheThreadTest =
    initWith(Fixed).then(send("s1")).then(register("s1")).then(fetchOr("s1"))
      .then(send("s1")).then(register("s1"))
      .then(send("s2")).then(register("s2")).then(take("w1"))
      .then(drainDone("w1")).then(startInvoke("w1")).then(endInvoke("w1")).then(drainDone("w1")).then(startInvoke("w1")).then(endInvoke("w1"))
      .then(drainDone("w1")).then(startInvoke("w1")).fail()

  run throughputReschedulesTheRestTest =
    initWith(Fixed).then(send("s1")).then(register("s1")).then(fetchOr("s1"))
      .then(send("s1")).then(register("s1"))
      .then(send("s2")).then(register("s2")).then(take("w1"))
      .then(drainDone("w1")).then(startInvoke("w1")).then(endInvoke("w1")).then(drainDone("w1")).then(startInvoke("w1")).then(endInvoke("w1"))
      .then(decideFinish("w1")).then(finishIdle("w1")).then(finishRegister("w1")).then(finishFetchOr("w1"))
      .then(take("w2")).then(drainDone("w2")).then(startInvoke("w2")).then(endInvoke("w2"))
      .expect(st.processed == 3 and st.queue == 0)

  // A suspend from outside waits for the runner; `receive` is not interrupted.
  run suspendWaitsForTheRunnerTest =
    initWith(Fixed).then(send("s1")).then(register("s1")).then(fetchOr("s1")).then(take("w1"))
      .then(drainDone("w1")).then(startInvoke("w1")).then(control("c1", Suspend))
      .expect(st.suspendCount == 0 and noInvokeWhileSuspended)

  run suspendedActorHandlesNoMessageTest =
    initWith(Fixed).then(control("c1", Suspend)).then(regRead("c1")).then(regFetchOr("c1")).then(take("w1"))
      .then(beginDrain("w1")).then(processSystem("w1"))
      .then(send("s1")).then(register("s1")).then(drainDone("w1")).then(startInvoke("w1")).fail()

  // A failure suspends the actor until the parent's Resume arrives.
  run failureWaitsForTheParentTest =
    initWith(Fixed).then(send("s1")).then(register("s1")).then(fetchOr("s1"))
      .then(send("s1")).then(register("s1"))
      .then(take("w1")).then(drainDone("w1")).then(startInvoke("w1")).then(failInvoke("w1"))
      .then(decideFinish("w1")).then(finishIdle("w1")).then(finishRegister("w1"))
      .expect(not(st.scheduled) and st.queue == 1 and noStrandedMessage)

  run resumeAfterFailureHandlesTheRestTest =
    initWith(Fixed).then(send("s1")).then(register("s1")).then(fetchOr("s1"))
      .then(send("s1")).then(register("s1"))
      .then(take("w1")).then(drainDone("w1")).then(startInvoke("w1")).then(failInvoke("w1"))
      .then(decideFinish("w1")).then(finishIdle("w1")).then(finishRegister("w1"))
      .then(decide).then(regRead(PARENT)).then(regFetchOr(PARENT))
      .then(take("w2")).then(beginDrain("w2")).then(processSystem("w2")).then(drainDone("w2"))
      .then(startInvoke("w2")).then(endInvoke("w2"))
      .expect(st.processed == 2 and st.queue == 0 and st.suspendCount == 0)

  // A message to a closed mailbox is a dead letter.
  run sendAfterCloseIsADeadLetterTest =
    initWith(Fixed).then(send("s1")).then(register("s1")).then(fetchOr("s1")).then(take("w1"))
      .then(control("c1", Terminate)).then(beginDrain("w1")).then(processSystem("w1")).then(releaseGate)
      .then(send("s2"))
      .expect(st.closed and st.deadLettered == 2 and closedHoldsNothing and messagesConserved)

  // The system messages behind Terminate, such as a Watch, go to dead letters
  // with the rest, so the watcher still hears that the actor is gone.
  run remainingSystemMessagesAreDeadLettersTest =
    initWith(Fixed).then(control("c1", Terminate)).then(control("c2", Resume))
      .then(regRead("c1")).then(regFetchOr("c1")).then(take("w1")).then(beginDrain("w1")).then(processSystem("w1"))
      .expect(st.closed and st.sysDeadLettered == 1 and systemMessagesConserved)

  run systemMessageAfterCloseIsADeadLetterTest =
    initWith(Fixed).then(control("c1", Terminate)).then(regRead("c1")).then(regFetchOr("c1")).then(take("w1"))
      .then(beginDrain("w1")).then(processSystem("w1")).then(releaseGate).then(control("c2", Suspend))
      .expect(st.sysDeadLettered == 1 and systemMessagesConserved and closedHoldsNothing)

  // An outside suspend followed by an outside resume lets the actor go on.
  run externalSuspendThenResumeHandlesTheMessageTest =
    initWith(Fixed).then(control("c1", Suspend)).then(regRead("c1")).then(regFetchOr("c1")).then(take("w1"))
      .then(beginDrain("w1")).then(processSystem("w1"))
      .then(send("s1")).then(register("s1")).then(control("c2", Resume)).then(processSystem("w1"))
      .then(drainDone("w1")).then(startInvoke("w1")).then(endInvoke("w1"))
      .expect(st.processed == 1 and st.suspendCount == 0 and st.externalSuspendsPending == 0)

  // A system message that arrives during a run is handled before the next
  // normal message.
  run systemMessageGoesBeforeTheNextMessageTest =
    initWith(Fixed).then(send("s1")).then(register("s1")).then(fetchOr("s1"))
      .then(send("s1")).then(register("s1"))
      .then(take("w1")).then(control("c1", Resume)).then(drainDone("w1")).fail()

  // A system message that arrives while the run empties the list is still
  // handled in the same drain.
  run systemMessageDuringTheDrainIsHandledTest =
    initWith(Fixed).then(send("s1")).then(register("s1")).then(fetchOr("s1")).then(take("w1"))
      .then(control("c1", Resume)).then(beginDrain("w1")).then(processSystem("w1"))
      .then(control("c2", Resume)).then(processSystem("w1")).then(drainDone("w1"))
      .expect(st.sys.length() == 0 and st.sysProcessed == 2 and invariant)

  // A system message to a mailbox whose close still holds the gate is a dead
  // letter at once.
  run systemMessageDoesNotWaitForTheGateTest =
    initWith(Fixed).then(closeOutside).then(control("c1", Suspend))
      .expect(st.gateHeld and st.sysDeadLettered == 1 and invariant)

  // A system message that arrives after the drain may be overtaken by one
  // normal message, but once the run starts on it, the run drains the whole
  // queue before the next normal message (Devin's review on PR #236).
  run startedDrainIsFinishedBeforeTheNextMessageTest =
    initWith(Fixed).then(send("s1")).then(register("s1")).then(fetchOr("s1")).then(take("w1")).then(drainDone("w1"))
      .then(control("c1", Resume)).then(control("c2", Suspend)).then(beginDrain("w1")).then(processSystem("w1"))
      .then(startInvoke("w1")).fail()

  // ---- runs: stage 3 ------------------------------------------------------

  // The executor stops an actor whose run waits in the pool: the run goes
  // with the stop, and what the mailbox held goes to dead letters.
  run closeOutsideTakesTheWaitingRunTest =
    initWith(Fixed).then(send("s1")).then(register("s1")).then(fetchOr("s1")).then(send("s2"))
      .then(closeOutside)
      .expect(st.closed and st.submitted == 0 and st.deadLettered == 2 and invariant)

  // The executor does not close the mailbox of a run in progress.
  run closeOutsideWaitsForTheRunTest =
    initWith(Fixed).then(send("s1")).then(register("s1")).then(fetchOr("s1")).then(take("w1"))
      .then(closeOutside).fail()

  // A run that ends early after a message is reserved again for the rest.
  run yieldedRunReschedulesTheRestTest =
    initWith(Fixed).then(send("s1")).then(register("s1")).then(fetchOr("s1"))
      .then(send("s1")).then(register("s1"))
      .then(take("w1")).then(drainDone("w1")).then(startInvoke("w1")).then(endInvoke("w1"))
      .then(yieldRun("w1")).then(finishIdle("w1")).then(finishRegister("w1")).then(finishFetchOr("w1"))
      .expect(st.submitted == 1 and st.scheduled and st.queue == 1 and invariant)

  // A panic with no catcher out of `receive` loses its message and leaves the
  // mailbox reserved for what is left, and the system owes its termination.
  run panicInReceiveReschedulesTheRestTest =
    initWith(Fixed).then(send("s1")).then(register("s1")).then(fetchOr("s1"))
      .then(send("s1")).then(register("s1"))
      .then(take("w1")).then(drainDone("w1")).then(startInvoke("w1")).then(panicInvoke("w1"))
      .then(finishRegister("w1")).then(finishFetchOr("w1"))
      .expect(st.submitted == 1 and st.scheduled and st.lostToFatal == 1 and st.queue == 1 and st.fatal and invariant)

  // A panic in the middle of the system messages drops the remainder of the
  // taken batch, matching Pekko (`Mailbox.scala:305-318`), while leaving newer
  // arrivals queued on `st.sys` for the next run.
  run panicInTheDrainDropsTheRestOfTheBatchTest =
    initWith(Fixed).then(control("c1", Resume)).then(control("c2", Suspend)).then(regRead("c1")).then(regFetchOr("c1"))
      .then(take("w1")).then(beginDrain("w1")).then(panicSystem("w1"))
      .then(finishRegister("w1"))
      .expect(st.sys.length() == 0 and st.sysBatch.length() == 0 and st.sysLostToFatal == 2 and st.submitted == 0 and st.fatal and invariant)

  run panicInTheDrainKeepsNewerArrivalsTest =
    initWith(Fixed).then(control("c1", Suspend)).then(regRead("c1")).then(regFetchOr("c1"))
      .then(take("w1")).then(beginDrain("w1"))
      .then(control("c2", Resume)).then(panicSystem("w1"))
      .then(finishRegister("w1")).then(finishFetchOr("w1"))
      .expect(st.sysBatch.length() == 0 and st.sys.length() == 1 and st.sysLostToFatal == 1 and st.submitted == 1 and st.scheduled and st.fatal and invariant)

  // A Resume lost to a panic with no catcher leaves the actor suspended, but
  // the mailbox is not settled: the system owes its termination, which closes
  // it (design review High 1).
  run fatalPanicOwesTheTerminationTest =
    initWith(Fixed).then(control("c1", Suspend)).then(control("c2", Resume))
      .then(regRead("c1")).then(regFetchOr("c1")).then(regRead("c2"))
      .then(take("w1")).then(beginDrain("w1")).then(processSystem("w1")).then(panicSystem("w1"))
      .then(finishRegister("w1"))
      .expect(st.fatal and st.suspendCount == 1 and st.sysLostToFatal == 1 and not(settled) and invariant)
      .then(closeOutside)
      .expect(st.closed and settled and invariant)

  // A Resume that fails under the catcher keeps its effect, and the failure
  // suspends the actor and asks the parent, whose Resume lets it go on.
  run failedSystemMessageAsksTheParentTest =
    initWith(Fixed).then(control("c1", Suspend)).then(control("c2", Resume))
      .then(regRead("c1")).then(regFetchOr("c1")).then(regRead("c2"))
      .then(take("w1")).then(beginDrain("w1")).then(processSystem("w1")).then(failSystem("w1"))
      .then(drainDone("w1")).then(decideFinish("w1")).then(finishIdle("w1")).then(finishRegister("w1"))
      .expect(st.suspendCount == 1 and st.pendingDecision == 1 and not(settled) and invariant)
      .then(decide).then(regRead(PARENT)).then(regFetchOr(PARENT))
      .then(take("w2")).then(beginDrain("w2")).then(processSystem("w2")).then(drainDone("w2"))
      .then(decideFinish("w2")).then(finishIdle("w2")).then(finishRegister("w2"))
      .expect(st.suspendCount == 0 and settled and invariant)

  // ---- runs: the gate of a close (#1281) ---------------------------------

  // The end of the system takes the actor out of its slot under the gate,
  // and wakes the senders and drops the actor after it lets the gate go. The
  // actor's Drop sends to its own mailbox and meets a closed one.
  run closeOutsideDropsTheActorOutsideTheGateTest =
    initWith(Fixed).then(send("s1")).then(register("s1")).then(fetchOr("s1"))
      .then(closeOutside)
      .expect(st.gateHeld and st.cell == Owed and st.wakeOwed and invariant)
      .then(dropCell).fail()

  run closeOutsideLetsGoOfTheGateFirstTest =
    initWith(Fixed).then(send("s1")).then(register("s1")).then(fetchOr("s1"))
      .then(closeOutside).then(releaseGate).then(wake).then(dropCell).then(reenter).then(dropDone)
      .expect(st.cell == Dropped and not(st.wakeOwed) and st.deadLettered == 2 and invariant)

  // A run that handles Terminate closes the mailbox with the actor in its
  // hands; it hands the actor back to the closed slot after the gate is free,
  // and gets it back to drop.
  run terminateInTheRunDropsTheActorAtTheEndTest =
    initWith(Fixed).then(control("c1", Terminate)).then(regRead("c1")).then(regFetchOr("c1")).then(take("w1"))
      .then(beginDrain("w1")).then(processSystem("w1"))
      .expect(st.gateHeld and st.cell == WithRun and invariant)
      .then(releaseGate).then(decideFinish("w1")).then(finishIdle("w1"))
      .expect(st.cell == Owed and invariant)
      .then(dropCell).then(reenter).then(dropDone).then(wake)
      .expect(st.cell == Dropped and invariant)

  // The run does not go on while the close it made still holds the gate.
  run theRunWaitsForTheGateTest =
    initWith(Fixed).then(control("c1", Terminate)).then(regRead("c1")).then(regFetchOr("c1")).then(take("w1"))
      .then(beginDrain("w1")).then(processSystem("w1")).then(decideFinish("w1")).fail()

  // The mistakes: a wake or a drop under the gate, and a Drop that calls the
  // mailbox again while the gate is held, which never returns in the kernel.
  run wakeUnderTheLockTest =
    initWith(Fixed).then(closeOutside).then(wakeBugUnderLock)
      .expect(not(noForeignCallUnderLock) and not(invariant))

  run dropUnderTheLockTest =
    initWith(Fixed).then(closeOutside).then(dropCellBugUnderLock)
      .expect(not(noForeignCallUnderLock) and not(invariant))
      .then(reenter)
      .expect(not(noReentryUnderLock) and not(invariant))

  // ---- runs: the mistakes (negative controls) ----------------------------

  run closeDuringRunInvokesAClosedActorTest =
    initWith(CloseDuringRun).then(send("s1")).then(register("s1")).then(fetchOr("s1")).then(take("w1"))
      .then(drainDone("w1")).then(startInvoke("w1")).then(closeOutside)
      .expect(not(noInvokeAfterClose))

  run keepQueuedRunSubmitsAClosedMailboxTest =
    initWith(KeepQueuedRun).then(send("s1")).then(register("s1")).then(fetchOr("s1")).then(closeOutside)
      .expect(not(submittedWithWorkOrStaleRead))

  run panicKeepsTheBitAndStrandsTheMailboxTest =
    initWith(PanicKeepsScheduled).then(send("s1")).then(register("s1")).then(fetchOr("s1"))
      .then(send("s1")).then(register("s1"))
      .then(take("w1")).then(drainDone("w1")).then(startInvoke("w1")).then(panicInvoke("w1"))
      .expect(not(scheduledMatchesTheRun))

  run panicAsRecoverableLosesAResumeTest =
    initWith(PanicAsRecoverable).then(control("c1", Suspend)).then(control("c2", Resume))
      .then(regRead("c1")).then(regFetchOr("c1")).then(regRead("c2"))
      .then(take("w1")).then(beginDrain("w1")).then(processSystem("w1")).then(panicSystem("w1"))
      .then(finishRegister("w1"))
      .expect(settled and st.suspendCount == 1 and not(settledMeansIdle) and not(lossOnlyWhenFatal))

  run silentSystemFailureLeavesTheActorSuspendedTest =
    initWith(SilentSystemFailure).then(control("c1", Suspend)).then(control("c2", Resume))
      .then(regRead("c1")).then(regFetchOr("c1")).then(regRead("c2"))
      .then(take("w1")).then(beginDrain("w1")).then(processSystem("w1")).then(failSystem("w1"))
      .then(drainDone("w1")).then(decideFinish("w1")).then(finishIdle("w1")).then(finishRegister("w1"))
      .expect(settled and st.suspendCount == 1 and not(settledMeansIdle))

  run partialDrainLetsAMessageOvertakeTest =
    initWith(PartialDrain).then(send("s1")).then(register("s1")).then(fetchOr("s1")).then(take("w1")).then(drainDone("w1"))
      .then(control("c1", Resume)).then(control("c2", Suspend)).then(beginDrain("w1")).then(processSystem("w1"))
      .then(startInvoke("w1"))
      .expect(st.sysBatch.length() + st.sys.length() == 1 and not(noSystemSinceDrain))

  run messagesBeforeSystemOvertakesTest =
    initWith(MessagesBeforeSystem).then(send("s1")).then(register("s1")).then(fetchOr("s1"))
      .then(send("s1")).then(register("s1"))
      .then(take("w1")).then(control("c1", Resume)).then(startInvoke("w1")).then(endInvoke("w1"))
      .then(startInvoke("w1"))
      .expect(not(systemBeforeNormal))

  run dropSystemOnCloseLosesAWatchTest =
    initWith(DropSystemOnClose).then(control("c1", Terminate)).then(control("c2", Resume))
      .then(regRead("c1")).then(regFetchOr("c1")).then(take("w1")).then(beginDrain("w1")).then(processSystem("w1"))
      .expect(not(systemMessagesConserved))

  run lostWakeupStrandsAMessageTest =
    initWith(LostWakeup).then(send("s1")).then(register("s1")).then(fetchOr("s1")).then(take("w1"))
      .then(drainDone("w1")).then(startInvoke("w1")).then(endInvoke("w1")).then(decideFinish("w1"))
      .then(send("s2")).then(register("s2")).then(finishIdle("w1"))
      .expect(not(noStrandedMessage))

  run checkThenActRunsTheActorTwiceTest =
    initWith(CheckThenAct).then(send("s1")).then(send("s2")).then(register("s1")).then(register("s2"))
      .then(act("s1")).then(act("s2")).then(take("w1")).then(take("w2"))
      .expect(not(atMostOneRunner) and not(scheduledMatchesTheRun))

  run externalSuspendInterruptsReceiveTest =
    initWith(ExternalSuspend).then(send("s1")).then(register("s1")).then(fetchOr("s1")).then(take("w1"))
      .then(drainDone("w1")).then(startInvoke("w1")).then(control("c1", Suspend))
      .expect(not(noInvokeWhileSuspended))

  run lateEnqueueLeavesAMessageInAClosedMailboxTest =
    initWith(LateEnqueue).then(send("s1")).then(enqueueLate("s1")).then(register("s1")).then(fetchOr("s1")).then(take("w1"))
      .then(control("c1", Terminate)).then(send("s2")).then(beginDrain("w1")).then(processSystem("w1"))
      .then(enqueueLate("s2"))
      .expect(not(closedHoldsNothing))

  // ---- stage 5a (#256): the pool refuses a reservation -----------------

  // A sender's reservation that the shut-down pool refuses twice clears the
  // scheduled bit and is reported; the message waits in the mailbox (I15).
  run aRefusedReservationClearsTheBitTest =
    initWith(Fixed).then(shutdownPool).then(send("s1")).then(register("s1")).then(fetchOr("s1"))
      .expect(not(st.scheduled) and st.submitted == 0 and st.rejected == 1 and st.queue == 1 and invariant)
      .then(send("s1")).then(register("s1")).then(fetchOr("s1"))
      .expect(not(st.scheduled) and st.rejected == 2 and st.queue == 2 and invariant)

  // A run already in the pool when it shuts down still runs, and its own
  // reservation for the message left behind is refused with the bit cleared:
  // RunOutcome::Again handed to a pool that refuses it.
  run theRunsOwnReservationIsRefusedTest =
    initWith(Fixed).then(send("s1")).then(register("s1")).then(fetchOr("s1")).then(shutdownPool).then(take("w1"))
      .then(drainDone("w1")).then(startInvoke("w1")).then(endInvoke("w1")).then(decideFinish("w1"))
      .then(send("s2")).then(register("s2"))
      .then(finishIdle("w1")).then(finishRegister("w1")).then(finishFetchOr("w1"))
      .expect(not(st.scheduled) and st.rejected == 1 and st.queue == 1 and st.processed == 1 and invariant)

  // The broken version keeps the bit set after the refusal, and no later
  // send can schedule the mailbox again.
  run rejectKeepsScheduledStrandsTheMailboxTest =
    initWith(RejectKeepsScheduled).then(shutdownPool).then(send("s1")).then(register("s1")).then(fetchOr("s1"))
      .expect(st.scheduled and st.submitted == 0 and not(scheduledMatchesTheRun) and not(refusedLeavesTheBitDown))
}
