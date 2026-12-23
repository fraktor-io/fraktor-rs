// SPDX-License-Identifier: Apache-2.0
// spec-kind: impl
//
// Copyright (c) 2026 fraktor-rs contributors
//
// Clean-room model of two threads that run the actors of a system by hand
// while its end is reserved (#2322, #2532), or while a failed delivery asks for
// a fatal shutdown (#2532).
//
// The end is reserved once a guardian has stopped
// (`SharedTables::reserve_termination`), and starts after the work queued
// before it has run. The decision (`advance_end_once`,
// `TerminationSettleDecision::decide`) reads the count of live work
// (`ReservationTracker::live`, #2480) and the run frames, and starts the end
// when it finds neither:
//
// - A task counts from the moment it is queued until its run is over. A drive
//   takes it off the list (`ManualExecutor::pop`) and enters its run frame in a
//   later section of another lock (`SharedTables::run_task`), so in between it
//   is in neither place, but it counts. With `decidesByList` the decision reads
//   the list in place of the count, as it did before #2322. A decision of the
//   other thread that falls between the two then finds nothing, and the end
//   starts before the task has run.
// - A thread that sends to an actor tries for the scheduled bit of its mailbox
//   (`Mailbox::try_schedule`). Whoever has the bit runs the actor, and everybody
//   else leaves a message to that run. So a thread first takes a place in the
//   count and then tries for the bit. With `countsAfterTheBit` it wins the bit
//   first. A settle between the two then starts the end over a run that others
//   have left messages to.
// - A thread that loses the bit gives its place back. A settle can have found
//   that place and have left the end to the thread. It must not run the work of
//   the system, so it hands the end on (`ManualExecutor::hand_end_on`): it leaves
//   an empty internal task, and whoever takes the task settles. With
//   `losesInSilence` it does nothing, and then nobody starts the end.
// - A thread that sends to an actor of the calling-thread dispatcher runs that
//   actor itself (`run_on_calling_thread`), and its runs never enter the list.
//   A message that comes after a run has looked for the last time gives the
//   thread the next run in its hand (`drain_calling_thread`). The thread leaves
//   its frame, and settles before it enters the next one. With `decidesByList`
//   this settle starts the end over the run it holds, as it did before #2532.
// - A drive that finds no task never counts as a run. With `lookInFrame` it
//   looks for the task in a run frame, as a ticket does, but does not settle
//   after it. The settle of the other thread can fall into that frame and is
//   turned away, and then nobody starts the end.
//
// A delivery that fails outside every actor ends the system without a look at
// the work (`request_fatal_termination`). While the other thread runs an actor,
// the request stays, and the settle behind that run drives the shutdown
// (`finish_fatal_termination`). The thread that settles can have the next run of
// its own actor in hand, and only this run can stop the actor. So the thread
// goes on with the run and does not wait until nothing counts. With
// `waitsForTheCount` it waits, as `terminate_and_run` does for the runs of other
// threads, and waits for itself.
//
// The code of Pekko v2.0.0 that this follows is below
// `pekko/actor/src/main/scala/org/apache/pekko`:
//   actor/ActorRefProvider.scala:345-376 : `SystemGuardian` receives the
//       `Terminated` of the user guardian and ends the system.
//   actor/dungeon/FaultHandling.scala:247-276 : `finishTerminate`, an actor
//       leaves its dispatcher in its own run, and tells its parent and its
//       watchers after that.
//   testkit/CallingThreadDispatcher.scala:232-246, 258-338 (below
//       `pekko/testkit/src/main/scala/org/apache/pekko`) : `dispatch` and
//       `runQueue`, a send handles what it sent before it returns.
//   dispatch/AbstractDispatcher.scala:279-285 : `unregister`, the only place
//       that closes the mailbox of an actor.
//   dispatch/Dispatcher.scala:146-171 : `registerForExecution`, a mailbox that
//       wins its scheduled bit goes to the executor.
//   dispatch/Mailbox.scala:216-225, 262-272 : `setAsScheduled`, and `run`, one
//       run of one mailbox.
//   dispatch/AbstractDispatcher.scala:208-218, 262, 287-295 : a dispatcher
//       counts a task from before its hand-over to the end of its run, and
//       shuts its executor down only when it counts nothing.
//   actor/ActorSystem.scala:875-897, 1120-1135 : a fatal error calls
//       `terminate`, which tells the guardian and returns without a wait.
//
// Deliberate changes. In Pekko nobody decides from outside that the actors have
// no work left. The end reaches each actor as a message, and the actor closes
// its mailbox in its own run, so the end cannot pass a mailbox that a thread has
// in hand. The nearest decision is the shutdown of an executor. It counts a task
// without a gap, as `live` does here for the whole system, but Pekko calls its
// look at the count racy, and a dispatcher that is used again gets a new
// executor. Pekko has no counterpart for these states.
//   the list (`listed`) : a host without threads drives its system by hand, so
//       the runs wait in a list instead of an executor.
//   a send that returns early (`keepRun`) : each mailbox has one queue here, not
//       one for each sending thread, so the thread that runs the actor handles
//       the message of another one
//       (`docs/pekko-differences/2613-calling-thread-one-queue.yaml`).
//   the reservation (`reserved`) : the guardians have no mailbox here. A flag
//       stands for the `Terminated` that waits for `SystemGuardian`.
//   the count of live work (`live`) and the run frames (`activeRuns`) : the end
//       stops the actors from the thread that settles last, so it must not start
//       while work is left or an actor runs.
//   a place before the bit (`COUNTED`), and an end that is handed on (`LOST`,
//       `handedOn`) : Pekko counts no runs of mailboxes, so a thread that loses
//       the bit has nothing to give back there.
//   the thread that drives a shutdown (`fatal`) : nobody else drives a system
//       without an executor, so the thread runs the stops of the actors itself.
//       It does not wait for a run in hand, as `terminate` does not.
//
// Between the request and the shutdown the model allows less than the code. Only
// the thread that runs an actor moves there, nothing waits in the list, and
// nobody sends from outside. In the code
// - the thread that drives the shutdown asks the actors to stop, and then runs
//   what waits in the list (`finish_fatal_termination`, `drive_end_while`). It
//   waits for run frames, not for the count. So it can return while another
//   thread has a task in hand and no frame yet. That thread then runs the task
//   and moves the end on (#2612).
// - another call that finds no run active closes the system at once. What waits
//   in the list then does not run (`finish_fatal_if_idle`, #2612).
// - a run can wait for the mailbox that the driving thread still holds.
//   `reserved_end_waits_test.rs` has that case.
// The model stops where the shutdown begins, so it shows none of these. No
// promise below is about the work that a shutdown finds.
//
// The three Rust-specific transitions:
// - in-flight: a task that has left the list and has no run frame yet
//   (`HOLDING`) is the window of the bug, and so are the next run of a thread
//   that runs its own actor (`KEEPING`) and a run that has the bit and is not in
//   the list yet (`WON`). Only the count sees them.
// - an unrun `Drop`: a run that unwinds leaves its frame from the guard's
//   `Drop`, in the section `leaveRun` stands for. `failDelivery` is such a run,
//   and has left nothing behind when its thread is back. A task that is taken
//   after the system has closed is dropped without a run, and then no end is
//   left to start.
// - re-entry: a drive nested in a run counts on top of that run, so the end
//   waits for the outer one (`run_end_attention.qnt`).
//
// `quint verify` checks `reserved_end_waits_induction`, at the end of this file.
// It starts from every good state (`isGood`) and takes one step, so it covers
// traces of any length.

module reserved_end_waits {
  // What a thread does. Integers, because Apalache is slow on tagged unions.
  type Doing = int
  pure val IDLE: Doing = 0
  // It has a task and no run frame yet.
  pure val HOLDING: Doing = 1
  // `lookInFrame`: it looks at the empty list in a run frame.
  pure val LOOKING: Doing = 2
  pure val RUNNING: Doing = 3
  // It has left its run frame and still settles.
  pure val SETTLING: Doing = 4
  // It runs an actor of the calling-thread dispatcher.
  pure val RUNNING_OWN: Doing = 5
  // It has left the frame of such a run with the next one in hand, and still
  // settles.
  pure val KEEPING: Doing = 6
  // `waitsForTheCount`: it drives a fatal shutdown and waits until nothing
  // counts, with the next run of its own actor in hand.
  pure val WAITING: Doing = 7
  // It sends from outside every run. Its place counts, and it still has to try
  // for the bit.
  pure val COUNTED: Doing = 8
  // It has the bit, and with it a run that is not in the list yet.
  pure val WON: Doing = 9
  // It has lost the bit and has given its place back.
  pure val LOST: Doing = 10
  // `countsAfterTheBit`: it has the bit, and its run does not count yet.
  pure val UNCOUNTED: Doing = 11

  type System = {
    mode: str,
    // The tasks that were queued, that wait in the list, and that have run.
    queued: int,
    listed: int,
    ran: int,
    // The places in the count of live work: one for each task, and one for each
    // thread that tries for a bit.
    live: int,
    activeRuns: int,
    doing1: Doing,
    doing2: Doing,
    reserved: bool,
    // An empty internal task waits for the next thread that settles.
    handedOn: bool,
    // A failed delivery has asked for a fatal shutdown that nobody drives yet.
    fatal: bool,
    // Whether the end has started, and whether a reserved one did so before
    // every task that was queued had run.
    ending: bool,
    early: bool,
  }

  type Action =
    | Init
    | QueueTask
    | TakeTask({ t: int })
    | EnterFrame({ t: int })
    | LookInFrame({ t: int })
    | LeaveEmptyList({ t: int })
    | SendAndRun({ t: int })
    | KeepRun({ t: int })
    | RunOnward({ t: int })
    | ReserveEnd({ t: int })
    | LeaveRun({ t: int })
    | Settle({ t: int })
    | DriveEmptyList({ t: int })
    | FailDelivery({ t: int })
    | TakePlace({ t: int })
    | WinBit({ t: int })
    | LoseBit({ t: int })
    | ListRun({ t: int })
    | HandEndOn({ t: int })
    | TakeHandedEnd({ t: int })
    | WinBitFirst({ t: int })
    | CountLate({ t: int })
    | Stutter

  var s: System
  var lastAction: Action

  pure val MAX_TASKS = 2

  pure def doing(sys: System, t: int): Doing = if (t == 1) sys.doing1 else sys.doing2

  pure def doingNow(sys: System, t: int, now: Doing): System =
    if (t == 1) { ...sys, doing1: now } else { ...sys, doing2: now }

  pure def other(t: int): int = 3 - t

  pure def runs(now: Doing): bool = now == RUNNING or now == RUNNING_OWN

  pure def counts(now: Doing): int = if (runs(now) or now == LOOKING) 1 else 0

  pure def holds(now: Doing): int =
    if (runs(now) or Set(HOLDING, KEEPING, WAITING, WON, UNCOUNTED).contains(now)) 1 else 0

  pure def tries(now: Doing): int = if (now == COUNTED) 1 else 0

  pure def start(mode: str): System = {
    mode: mode,
    queued: 0,
    listed: 0,
    ran: 0,
    live: 0,
    activeRuns: 0,
    doing1: IDLE,
    doing2: IDLE,
    reserved: false,
    handedOn: false,
    fatal: false,
    ending: false,
    early: false,
  }

  pure def beginsShutdown(sys: System): bool = sys.fatal and sys.activeRuns == 0

  // One section of the executor's lock. A shutdown that a failed delivery asked
  // for begins when no run is active. A reserved end starts, and drops its
  // reservation, when the section finds no live work either.
  pure def decide(sys: System): System = {
    val left = if (sys.mode == "decidesByList") sys.listed else sys.live
    if (beginsShutdown(sys)) { ...sys, reserved: false, fatal: false, ending: true }
    else if (sys.reserved and not(sys.ending) and left == 0 and sys.activeRuns == 0)
      { ...sys, reserved: false, ending: true, early: sys.ran < sys.queued }
    else sys
  }

  // `t` settles with the run of its own actor in hand, and enters the frame. A
  // settle that begins no shutdown changes nothing while a run in hand counts,
  // and the model stops where a shutdown begins. So nothing another thread does
  // between the two can tell them apart, and one step stands for both.
  pure def settleAndRun(sys: System, t: int): System = {
    val settled = decide(sys)
    if (beginsShutdown(sys) and sys.mode == "waitsForTheCount") doingNow(settled, t, WAITING)
    else doingNow({ ...settled, activeRuns: settled.activeRuns + 1 }, t, RUNNING_OWN)
  }

  action take(done: Action, after: System): bool = all {
    s' = after,
    lastAction' = done,
  }

  // Each `init` below is written out, because the conversion for TLC takes no
  // action that two of them share.
  action init = all {
    s' = start("fixed"),
    lastAction' = Init,
  }

  action initDecidesByList = all {
    s' = start("decidesByList"),
    lastAction' = Init,
  }

  action initLookInFrame = all {
    s' = start("lookInFrame"),
    lastAction' = Init,
  }

  action initWaitsForTheCount = all {
    s' = start("waitsForTheCount"),
    lastAction' = Init,
  }

  action initCountsAfterTheBit = all {
    s' = start("countsAfterTheBit"),
    lastAction' = Init,
  }

  action initLosesInSilence = all {
    s' = start("losesInSilence"),
    lastAction' = Init,
  }

  // A message comes for an actor that nobody runs. What the end itself queues
  // is left out: the model stops where the end starts.
  action queueTask = all {
    s.queued < MAX_TASKS,
    not(s.fatal),
    not(s.ending),
    take(QueueTask, { ...s, queued: s.queued + 1, listed: s.listed + 1, live: s.live + 1 }),
  }

  // A drive takes a task out of the list.
  action takeTask(t: int): bool = all {
    doing(s, t) == IDLE,
    s.listed > 0,
    take(TakeTask({ t: t }), doingNow({ ...s, listed: s.listed - 1 }, t, HOLDING)),
  }

  // The drive enters the run frame for the task it has.
  action enterFrame(t: int): bool = all {
    doing(s, t) == HOLDING,
    take(EnterFrame({ t: t }), doingNow({ ...s, activeRuns: s.activeRuns + 1 }, t, RUNNING)),
  }

  // A message comes for an actor of the calling-thread dispatcher that nobody
  // runs, and the thread that sends it runs the actor.
  action sendAndRun(t: int): bool = all {
    doing(s, t) == IDLE,
    s.queued < MAX_TASKS,
    not(s.fatal),
    not(s.ending),
    take(SendAndRun({ t: t }), settleAndRun({ ...s, queued: s.queued + 1, live: s.live + 1 }, t)),
  }

  // A message comes for the actor that `t` runs, after the run has looked for
  // the last time. The run finds it when it gives the mailbox back, and leaves
  // its frame with the next run in hand.
  action keepRun(t: int): bool = all {
    doing(s, t) == RUNNING_OWN,
    s.queued < MAX_TASKS,
    not(s.ending),
    val kept = { ...s, queued: s.queued + 1, ran: s.ran + 1, activeRuns: s.activeRuns - 1 }
    take(KeepRun({ t: t }), doingNow(kept, t, KEEPING)),
  }

  action runOnward(t: int): bool = all {
    doing(s, t) == KEEPING,
    take(RunOnward({ t: t }), settleAndRun(s, t)),
  }

  // `lookInFrame`: the drive enters a frame, finds no task, and leaves again.
  action lookInFrame(t: int): bool = all {
    s.mode == "lookInFrame",
    doing(s, t) == IDLE,
    s.listed == 0,
    not(s.fatal),
    take(LookInFrame({ t: t }), doingNow({ ...s, activeRuns: s.activeRuns + 1 }, t, LOOKING)),
  }

  action leaveEmptyList(t: int): bool = all {
    doing(s, t) == LOOKING,
    take(LeaveEmptyList({ t: t }), doingNow({ ...s, activeRuns: s.activeRuns - 1 }, t, IDLE)),
  }

  // A guardian stops in the run of `t`.
  action reserveEnd(t: int): bool = all {
    runs(doing(s, t)),
    not(s.reserved),
    not(s.ending),
    take(ReserveEnd({ t: t }), { ...s, reserved: true }),
  }

  // The task stops counting inside its frame, so a decision in between still
  // finds the frame, and one step stands for both.
  action leaveRun(t: int): bool = all {
    runs(doing(s, t)),
    not(s.ending),
    val over = { ...s, activeRuns: s.activeRuns - 1, live: s.live - 1, ran: s.ran + 1 }
    take(LeaveRun({ t: t }), doingNow(over, t, SETTLING)),
  }

  action settle(t: int): bool = all {
    doing(s, t) == SETTLING,
    take(Settle({ t: t }), doingNow(decide(s), t, IDLE)),
  }

  // A drive that finds the list empty moves the end on before it returns.
  action driveEmptyList(t: int): bool = all {
    doing(s, t) == IDLE,
    s.listed == 0,
    not(s.fatal),
    take(DriveEmptyList({ t: t }), decide(s)),
  }

  // A delivery of `t` fails outside its actor while the other thread runs one.
  // It asks for a shutdown, and the failure leaves the call of `t`.
  action failDelivery(t: int): bool = all {
    doing(s, t) == IDLE,
    runs(doing(s, other(t))),
    s.listed == 0,
    not(s.fatal),
    not(s.ending),
    take(FailDelivery({ t: t }), { ...s, fatal: true }),
  }

  // `t` sends to an actor from outside every run, and takes a place in the count
  // before it tries for the bit of the mailbox. `queueTask` and `sendAndRun` are
  // such sends too. They take one step, because they show nothing of this.
  action takePlace(t: int): bool = all {
    s.mode != "countsAfterTheBit",
    doing(s, t) == IDLE,
    not(s.fatal),
    not(s.ending),
    take(TakePlace({ t: t }), doingNow({ ...s, live: s.live + 1 }, t, COUNTED)),
  }

  // The bit was free. From here on others leave their messages to this run.
  action winBit(t: int): bool = all {
    doing(s, t) == COUNTED,
    s.queued < MAX_TASKS,
    take(WinBit({ t: t }), doingNow({ ...s, queued: s.queued + 1 }, t, WON)),
  }

  // Another run had the bit, or the mailbox has closed, and `t` gives its place
  // back. That run can be over by now. A lost bit shows nowhere, so one step
  // stands for both.
  action loseBit(t: int): bool = all {
    doing(s, t) == COUNTED,
    take(LoseBit({ t: t }), doingNow({ ...s, live: s.live - 1 }, t, LOST)),
  }

  action listRun(t: int): bool = all {
    doing(s, t) == WON,
    take(ListRun({ t: t }), doingNow({ ...s, listed: s.listed + 1 }, t, IDLE)),
  }

  // `t` looks whether an end is left that nobody else will start.
  action handEndOn(t: int): bool = all {
    doing(s, t) == LOST,
    val alone = s.reserved and s.live == 0 and s.mode != "losesInSilence"
    take(HandEndOn({ t: t }), doingNow({ ...s, handedOn: s.handedOn or alone }, t, IDLE)),
  }

  // `t` takes the empty task and settles behind it: a thread of the pool, or the
  // caller that drives the system by hand.
  action takeHandedEnd(t: int): bool = all {
    s.handedOn,
    doing(s, t) == IDLE,
    not(s.fatal),
    take(TakeHandedEnd({ t: t }), decide({ ...s, handedOn: false })),
  }

  // `countsAfterTheBit`: `t` wins the bit, and its run counts a step later.
  action winBitFirst(t: int): bool = all {
    s.mode == "countsAfterTheBit",
    doing(s, t) == IDLE,
    s.queued < MAX_TASKS,
    not(s.fatal),
    not(s.ending),
    take(WinBitFirst({ t: t }), doingNow({ ...s, queued: s.queued + 1 }, t, UNCOUNTED)),
  }

  action countLate(t: int): bool = all {
    doing(s, t) == UNCOUNTED,
    take(CountLate({ t: t }), doingNow({ ...s, live: s.live + 1 }, t, WON)),
  }

  // The steps that the replay takes on two real threads.
  action step = any {
    queueTask,
    nondet t = oneOf(Set(1, 2))
    any {
      takeTask(t),
      enterFrame(t),
      sendAndRun(t),
      keepRun(t),
      runOnward(t),
      lookInFrame(t),
      leaveEmptyList(t),
      reserveEnd(t),
      leaveRun(t),
      settle(t),
      driveEmptyList(t),
      failDelivery(t),
    },
    take(Stutter, s),
  }

  // With the steps of a thread that sends from outside every run. A real thread
  // takes no lock between its place and the bit, so the replay cannot stop it
  // there.
  action stepWithSends = any {
    step,
    nondet t = oneOf(Set(1, 2))
    any {
      takePlace(t),
      winBit(t),
      loseBit(t),
      listRun(t),
      handEndOn(t),
      takeHandedEnd(t),
      winBitFirst(t),
      countLate(t),
    },
  }

  // A reserved end starts after every task that was queued has run.
  pure def endWaitsForTheWork(sys: System): bool = not(sys.early)

  // A reserved end waits for a task that a drive must still take, for a thread
  // that settles or hands the end on, or for whoever takes the end that was
  // handed on. A shutdown that is asked for waits for a thread that settles.
  pure def somebodyStartsTheEnd(sys: System): bool = and {
    sys.reserved implies (sys.listed > 0 or sys.doing1 != IDLE or sys.doing2 != IDLE or sys.handedOn),
    sys.fatal implies (sys.doing1 != IDLE or sys.doing2 != IDLE),
  }

  // A thread waits only for work that the other one has in hand.
  pure def nobodyWaitsForItself(sys: System): bool = and {
    sys.doing1 == WAITING implies holds(sys.doing2) > 0,
    sys.doing2 == WAITING implies holds(sys.doing1) > 0,
  }

  pure def everyTaskIsSomewhere(sys: System): bool =
    sys.queued == sys.listed + holds(sys.doing1) + holds(sys.doing2) + sys.ran

  // A task counts wherever it is, until it has run. A thread counts while it tries
  // for a bit.
  pure def everyTaskCounts(sys: System): bool =
    sys.live == sys.queued - sys.ran + tries(sys.doing1) + tries(sys.doing2)

  pure def runsMatchFrames(sys: System): bool =
    sys.activeRuns == counts(sys.doing1) + counts(sys.doing2)

  pure def keepsItsPromises(sys: System): bool = and {
    endWaitsForTheWork(sys),
    somebodyStartsTheEnd(sys),
    nobodyWaitsForItself(sys),
    everyTaskIsSomewhere(sys),
    everyTaskCounts(sys),
    runsMatchFrames(sys),
  }

  val invariant = keepsItsPromises(s)

  // One run reserves the end. Thread 1 then takes the last task, and thread 2
  // finds the list empty and no run. The end starts with the settle of thread 1.
  run fixedIdleDriveLeavesTheEndToTheLastRunTest =
    init
      .then(queueTask)
      .then(takeTask(1)).expect(s.activeRuns == 0 and s.live == 1 and invariant)
      .then(enterFrame(1))
      .then(queueTask)
      .then(reserveEnd(1))
      .then(leaveRun(1))
      .then(settle(1)).expect(not(s.ending) and invariant)
      .then(takeTask(1)).expect(s.listed == 0 and s.activeRuns == 0 and s.live == 1 and invariant)
      .then(driveEmptyList(2)).expect(not(s.ending) and invariant)
      .then(enterFrame(1))
      .then(leaveRun(1)).expect(s.live == 0 and invariant)
      .then(settle(1)).expect(s.ending and s.ran == 2 and invariant)

  // Both threads run a task. The first settle finds the other run, and the
  // second one starts the end.
  run fixedLastSettleStartsTheEndTest =
    init
      .then(queueTask)
      .then(queueTask)
      .then(takeTask(1))
      .then(takeTask(2))
      .then(enterFrame(1))
      .then(enterFrame(2)).expect(s.activeRuns == 2 and invariant)
      .then(reserveEnd(2))
      .then(leaveRun(1))
      .then(settle(1)).expect(not(s.ending) and invariant)
      .then(leaveRun(2))
      .then(settle(2)).expect(s.ending and invariant)

  // A message comes for the actor that thread 1 runs by itself, after its run
  // has looked for the last time. The end waits for the next run.
  run fixedKeptRunHoldsTheEndBackTest =
    init
      .then(sendAndRun(1)).expect(s.live == 1 and s.activeRuns == 1 and s.listed == 0 and invariant)
      .then(reserveEnd(1))
      .then(keepRun(1)).expect(s.live == 1 and s.activeRuns == 0 and invariant)
      .then(driveEmptyList(2)).expect(not(s.ending) and invariant)
      .then(runOnward(1)).expect(not(s.ending) and s.activeRuns == 1 and invariant)
      .then(leaveRun(1)).expect(s.live == 0 and invariant)
      .then(settle(1)).expect(s.ending and s.ran == 2 and invariant)

  // A delivery of thread 2 fails while thread 1 runs its own actor, and a message
  // comes behind that run. Thread 1 drives the shutdown and goes on with the next
  // run, which stops the actor.
  run fixedShutdownLeavesTheKeptRunToItsThreadTest =
    init
      .then(sendAndRun(1))
      .then(failDelivery(2)).expect(s.fatal and not(s.ending) and invariant)
      .then(keepRun(1)).expect(s.fatal and s.live == 1 and s.activeRuns == 0 and invariant)
      .then(runOnward(1)).expect(s.ending and s.doing1 == RUNNING_OWN and s.live == 1 and invariant)

  // The last run ends with nothing in hand. A reserved end gives way to the
  // shutdown.
  run fixedLastSettleDrivesTheShutdownTest =
    init
      .then(queueTask)
      .then(takeTask(1))
      .then(enterFrame(1))
      .then(reserveEnd(1))
      .then(failDelivery(2)).expect(s.fatal and s.reserved and invariant)
      .then(leaveRun(1)).expect(s.fatal and not(s.ending) and invariant)
      .then(settle(1)).expect(s.ending and not(s.fatal) and not(s.reserved) and invariant)

  // Thread 2 sends while the last run ends. Its own run has the bit when thread 1
  // settles, and is in neither the list nor a frame. The end waits for it.
  run fixedRunWithTheBitHoldsTheEndBackTest =
    init
      .then(queueTask)
      .then(takeTask(1))
      .then(enterFrame(1))
      .then(reserveEnd(1))
      .then(takePlace(2)).expect(s.live == 2 and invariant)
      .then(leaveRun(1))
      .then(winBit(2)).expect(s.live == 1 and s.listed == 0 and s.activeRuns == 0 and invariant)
      .then(settle(1)).expect(not(s.ending) and invariant)
      .then(listRun(2)).expect(s.listed == 1 and invariant)
      .then(takeTask(1))
      .then(enterFrame(1))
      .then(leaveRun(1))
      .then(settle(1)).expect(s.ending and s.ran == 2 and invariant)

  // Thread 1 settles while thread 2 tries for the bit, and leaves the end to it.
  // Thread 2 loses the bit and hands the end on.
  run fixedLostBitHandsTheEndOnTest =
    init
      .then(queueTask)
      .then(takeTask(1))
      .then(enterFrame(1))
      .then(reserveEnd(1))
      .then(takePlace(2))
      .then(leaveRun(1))
      .then(settle(1)).expect(not(s.ending) and s.live == 1 and invariant)
      .then(loseBit(2)).expect(s.live == 0 and invariant)
      .then(handEndOn(2)).expect(not(s.ending) and s.handedOn and invariant)
      .then(takeHandedEnd(1)).expect(s.ending and s.ran == 1 and invariant)

  // Negative control: the task that thread 1 holds is in neither place when
  // thread 2 looks, so the end starts before the task has run.
  run decidesByListStartsTheEndEarlyTest =
    initDecidesByList
      .then(queueTask)
      .then(takeTask(1))
      .then(enterFrame(1))
      .then(queueTask)
      .then(reserveEnd(1))
      .then(leaveRun(1))
      .then(settle(1)).expect(not(s.ending) and invariant)
      .then(takeTask(1)).expect(s.live == 1 and invariant)
      .then(driveEmptyList(2)).expect(s.ending and s.ran == 1 and not(endWaitsForTheWork(s)))

  // Negative control: thread 1 settles while it has the next run of its own
  // actor in hand, and starts the end over it (#2532).
  run decidesByListForgetsTheKeptRunTest =
    initDecidesByList
      .then(sendAndRun(1))
      .then(reserveEnd(1))
      .then(keepRun(1)).expect(s.live == 1 and invariant)
      .then(runOnward(1)).expect(s.ending and s.ran == 1 and not(endWaitsForTheWork(s)))

  // Negative control: thread 2 looks at the empty list in a frame while thread
  // 1 settles, and nobody is left to start the end.
  run lookInFrameStrandsTheEndTest =
    initLookInFrame
      .then(queueTask)
      .then(takeTask(1))
      .then(enterFrame(1))
      .then(reserveEnd(1))
      .then(leaveRun(1))
      .then(lookInFrame(2)).expect(s.activeRuns == 1 and invariant)
      .then(settle(1)).expect(not(s.ending) and invariant)
      .then(leaveEmptyList(2)).expect(not(s.ending) and not(somebodyStartsTheEnd(s)))

  // Negative control: thread 1 drives the shutdown until nothing counts, and the
  // next run of its own actor counts.
  run waitsForTheCountHoldsTheKeptRunBackTest =
    initWaitsForTheCount
      .then(sendAndRun(1))
      .then(failDelivery(2))
      .then(keepRun(1)).expect(s.live == 1 and invariant)
      .then(runOnward(1)).expect(s.ending and s.live == 1 and not(nobodyWaitsForItself(s)))

  // Negative control: the run of thread 2 has the bit and does not count when
  // thread 1 settles, so the end starts over it.
  run countsAfterTheBitStartsTheEndEarlyTest =
    initCountsAfterTheBit
      .then(queueTask)
      .then(takeTask(1))
      .then(enterFrame(1))
      .then(reserveEnd(1))
      .then(leaveRun(1)).expect(invariant)
      .then(winBitFirst(2)).expect(s.queued == 2 and s.live == 0 and not(everyTaskCounts(s)))
      .then(settle(1)).expect(s.ending and s.ran == 1 and not(endWaitsForTheWork(s)))

  // Negative control: thread 1 has left the end to thread 2, which loses the bit
  // and says nothing. Nobody is left to start the end.
  run losesInSilenceStrandsTheEndTest =
    initLosesInSilence
      .then(queueTask)
      .then(takeTask(1))
      .then(enterFrame(1))
      .then(reserveEnd(1))
      .then(takePlace(2))
      .then(leaveRun(1))
      .then(settle(1)).expect(not(s.ending) and invariant)
      .then(loseBit(2)).expect(s.live == 0 and invariant)
      .then(handEndOn(2)).expect(not(s.ending) and not(somebodyStartsTheEnd(s)))

  // The proof by induction. It starts from any good state of the right code, also
  // from one that no trace reaches, and every step has to lead to a good state.
  //
  // The promises alone do not carry it: while a thread settles, they allow a
  // reservation beside an end that has started, and after the settle nobody is
  // left to start that end. But an end that starts takes the reservation and the
  // request for a shutdown with it, and no run asks again after that.
  pure def theEndTakesItsRequests(sys: System): bool =
    sys.ending implies (not(sys.reserved) and not(sys.fatal))

  // They also allow a request for a shutdown that only a thread outside every run
  // could drive. But such a request comes beside a run, and nobody sends from
  // outside after it.
  pure def aShutdownWaitsForARun(sys: System): bool =
    sys.fatal implies not(Set(sys.doing1, sys.doing2).exists(now => SENDS.contains(now)))

  pure val SENDS: Set[Doing] = Set(COUNTED, WON, LOST)

  pure val DOINGS: Set[Doing] = Set(IDLE, HOLDING, RUNNING, SETTLING, RUNNING_OWN, KEEPING).union(SENDS)

  // The ranges that `anyGoodState` picks from. Every field needs the same range in
  // both, or a step could lead to a state that the proof does not start from.
  pure def staysInBounds(sys: System): bool = and {
    sys.mode == "fixed",
    sys.queued.in(0.to(MAX_TASKS)),
    sys.listed.in(0.to(MAX_TASKS)),
    sys.ran.in(0.to(MAX_TASKS)),
    sys.live.in(0.to(MAX_TASKS + 2)),
    sys.activeRuns.in(0.to(2)),
    sys.doing1.in(DOINGS),
    sys.doing2.in(DOINGS),
  }

  pure def isGood(sys: System): bool = and {
    keepsItsPromises(sys),
    theEndTakesItsRequests(sys),
    aShutdownWaitsForARun(sys),
    staysInBounds(sys),
  }

  action anyGoodState = {
    nondet queued = 0.to(MAX_TASKS).oneOf()
    nondet listed = 0.to(MAX_TASKS).oneOf()
    nondet ran = 0.to(MAX_TASKS).oneOf()
    nondet live = 0.to(MAX_TASKS + 2).oneOf()
    nondet activeRuns = 0.to(2).oneOf()
    nondet doing1 = DOINGS.oneOf()
    nondet doing2 = DOINGS.oneOf()
    nondet reserved = Bool.oneOf()
    nondet handedOn = Bool.oneOf()
    nondet fatal = Bool.oneOf()
    nondet ending = Bool.oneOf()
    nondet early = Bool.oneOf()
    val st = {
      mode: "fixed",
      queued: queued,
      listed: listed,
      ran: ran,
      live: live,
      activeRuns: activeRuns,
      doing1: doing1,
      doing2: doing2,
      reserved: reserved,
      handedOn: handedOn,
      fatal: fatal,
      ending: ending,
      early: early,
    }
    all {
      isGood(st),
      s' = st,
      lastAction' = Init,
    }
  }

  run theFirstStateIsGoodTest = init.expect(isGood(s))
}

module reserved_end_waits_induction {
  import reserved_end_waits as waits

  action init = waits::anyGoodState
  action step = waits::stepWithSends
  val invariant = waits::isGood(waits::s)
}
