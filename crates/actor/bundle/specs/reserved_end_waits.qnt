// SPDX-License-Identifier: Apache-2.0
// spec-kind: impl
//
// Copyright (c) 2026 fraktor-rs contributors
//
// Clean-room model of two threads that drive a system by hand while its end is
// reserved (#2322).
//
// The end is reserved once a guardian has stopped
// (`SharedTables::reserve_termination`), and starts after the work queued
// before it has run. The decision (`advance_end_once`,
// `TerminationSettleDecision::decide`) reads the run list and the count of
// active runs in one section of the executor's lock, and starts the end when
// it finds neither a task nor a run. So a task that was queued and has not run
// must be in the list, or count as a run, in every such section:
//
// - A drive takes a task off the list and enters its run frame in one section
//   of the same lock (`SharedTables::take_task`). With `takeBeforeFrame` it
//   enters the frame in a later section, as it did before #2322. A decision of
//   the other thread between the two finds nothing, and the end starts before
//   the task has run.
// - A drive that finds no task never counts as a run. With `lookInFrame` it
//   looks for the task in a run frame, as a ticket does, but does not settle
//   after it. The settle of the other thread can fall into that frame and is
//   turned away, and then nobody starts the end.
//
// The code of Pekko v2.0.0 that this follows is below
// `pekko/actor/src/main/scala/org/apache/pekko`:
//   actor/ActorRefProvider.scala:345-376 : `SystemGuardian` receives the
//       `Terminated` of the user guardian and ends the system.
//   actor/dungeon/FaultHandling.scala:247-276 : `finishTerminate`, an actor
//       leaves its dispatcher in its own run, and tells its parent and its
//       watchers after that.
//   dispatch/AbstractDispatcher.scala:279-285 : `unregister`, the only place
//       that closes the mailbox of an actor.
//   dispatch/Mailbox.scala:262-272 : `run`, one run of one mailbox.
//   dispatch/AbstractDispatcher.scala:208-218, 262, 287-295 : a dispatcher
//       counts a task from before its hand-over to the end of its run, and
//       shuts its executor down only when it counts nothing.
//
// Deliberate changes. In Pekko nobody decides from outside that the actors have
// no work left. The end reaches each actor as a message, and the actor closes
// its mailbox in its own run, so the end cannot pass a mailbox that a thread has
// in hand. The nearest decision is the shutdown of an executor, and it counts a
// task without a gap, as `takeTask` does. Pekko has no counterpart for these
// states.
//   the list (`listed`) : a host without threads drives its system by hand, so
//       the runs wait in a list instead of an executor.
//   the reservation (`reserved`) : the guardians have no mailbox here. A flag
//       stands for the `Terminated` that waits for `SystemGuardian`.
//   the count of runs (`activeRuns`) : the end stops the actors from the thread
//       that settles last, so it must not start while an actor runs.
//
// The three Rust-specific transitions:
// - in-flight: a task that has left the list and has no run frame yet
//   (`HOLDING`) is the window of the bug. Only `takeBeforeFrame` has it.
// - an unrun `Drop`: a run that unwinds leaves its frame from the guard's
//   `Drop`, in the section `leaveRun` stands for. A task that is taken after
//   the system has closed is dropped without a run, and then no end is left to
//   start.
// - re-entry: a drive nested in a run counts on top of that run, so the end
//   waits for the outer one (`run_end_attention.qnt`).

module reserved_end_waits {
  // What a thread does. Integers, because Apalache is slow on tagged unions.
  type Doing = int
  pure val IDLE: Doing = 0
  // `takeBeforeFrame`: it has a task and no run frame yet.
  pure val HOLDING: Doing = 1
  // `lookInFrame`: it looks at the empty list in a run frame.
  pure val LOOKING: Doing = 2
  pure val RUNNING: Doing = 3
  // It has left its run frame and still settles.
  pure val SETTLING: Doing = 4

  type System = {
    mode: str,
    // The tasks that were queued, that wait in the list, and that have run.
    queued: int,
    listed: int,
    ran: int,
    activeRuns: int,
    doing1: Doing,
    doing2: Doing,
    reserved: bool,
    // Whether the end has started, and whether it did so before every task
    // that was queued had run.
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
    | ReserveEnd({ t: int })
    | LeaveRun({ t: int })
    | Settle({ t: int })
    | DriveEmptyList({ t: int })
    | Stutter

  var s: System
  var lastAction: Action

  pure val MAX_TASKS = 2

  pure def doing(sys: System, t: int): Doing = if (t == 1) sys.doing1 else sys.doing2

  pure def doingNow(sys: System, t: int, now: Doing): System =
    if (t == 1) { ...sys, doing1: now } else { ...sys, doing2: now }

  pure def counts(now: Doing): int = if (now == RUNNING or now == LOOKING) 1 else 0

  pure def holds(now: Doing): int = if (now == RUNNING or now == HOLDING) 1 else 0

  pure def start(mode: str): System = {
    mode: mode,
    queued: 0,
    listed: 0,
    ran: 0,
    activeRuns: 0,
    doing1: IDLE,
    doing2: IDLE,
    reserved: false,
    ending: false,
    early: false,
  }

  // One section of the executor's lock: a reserved end starts, and drops its
  // reservation, when the section finds no task in the list and no active run.
  pure def decide(sys: System): System =
    if (sys.reserved and not(sys.ending) and sys.listed == 0 and sys.activeRuns == 0)
      { ...sys, reserved: false, ending: true, early: sys.ran < sys.queued }
    else sys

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

  action initTakeBeforeFrame = all {
    s' = start("takeBeforeFrame"),
    lastAction' = Init,
  }

  action initLookInFrame = all {
    s' = start("lookInFrame"),
    lastAction' = Init,
  }

  // A message comes for an actor that nobody runs. What the end itself queues
  // is left out: the model stops where the end starts.
  action queueTask = all {
    s.queued < MAX_TASKS,
    not(s.ending),
    take(QueueTask, { ...s, queued: s.queued + 1, listed: s.listed + 1 }),
  }

  // A drive takes a task out of the list and enters its run frame.
  action takeTask(t: int): bool = all {
    doing(s, t) == IDLE,
    s.listed > 0,
    val taken = { ...s, listed: s.listed - 1 }
    take(
      TakeTask({ t: t }),
      if (s.mode == "takeBeforeFrame") doingNow(taken, t, HOLDING)
      else doingNow({ ...taken, activeRuns: s.activeRuns + 1 }, t, RUNNING)
    ),
  }

  // `takeBeforeFrame`: the drive enters the frame for the task it has.
  action enterFrame(t: int): bool = all {
    doing(s, t) == HOLDING,
    take(EnterFrame({ t: t }), doingNow({ ...s, activeRuns: s.activeRuns + 1 }, t, RUNNING)),
  }

  // `lookInFrame`: the drive enters a frame, finds no task, and leaves again.
  action lookInFrame(t: int): bool = all {
    s.mode == "lookInFrame",
    doing(s, t) == IDLE,
    s.listed == 0,
    take(LookInFrame({ t: t }), doingNow({ ...s, activeRuns: s.activeRuns + 1 }, t, LOOKING)),
  }

  action leaveEmptyList(t: int): bool = all {
    doing(s, t) == LOOKING,
    take(LeaveEmptyList({ t: t }), doingNow({ ...s, activeRuns: s.activeRuns - 1 }, t, IDLE)),
  }

  // A guardian stops in the run of `t`.
  action reserveEnd(t: int): bool = all {
    doing(s, t) == RUNNING,
    not(s.reserved),
    take(ReserveEnd({ t: t }), { ...s, reserved: true }),
  }

  action leaveRun(t: int): bool = all {
    doing(s, t) == RUNNING,
    take(LeaveRun({ t: t }), doingNow({ ...s, activeRuns: s.activeRuns - 1, ran: s.ran + 1 }, t, SETTLING)),
  }

  action settle(t: int): bool = all {
    doing(s, t) == SETTLING,
    take(Settle({ t: t }), doingNow(decide(s), t, IDLE)),
  }

  // A drive that finds the list empty moves the end on before it returns.
  action driveEmptyList(t: int): bool = all {
    doing(s, t) == IDLE,
    s.listed == 0,
    take(DriveEmptyList({ t: t }), decide(s)),
  }

  action step = any {
    queueTask,
    nondet t = oneOf(Set(1, 2))
    any {
      takeTask(t),
      enterFrame(t),
      lookInFrame(t),
      leaveEmptyList(t),
      reserveEnd(t),
      leaveRun(t),
      settle(t),
      driveEmptyList(t),
    },
    take(Stutter, s),
  }

  // The end starts after every task that was queued has run.
  val endWaitsForTheWork = not(s.early)

  // A reserved end waits for a task that a drive must still take, or for a
  // thread that settles.
  val somebodyStartsTheEnd =
    s.reserved implies (s.listed > 0 or s.doing1 != IDLE or s.doing2 != IDLE)

  val everyTaskIsSomewhere = s.queued == s.listed + holds(s.doing1) + holds(s.doing2) + s.ran

  val runsMatchFrames = s.activeRuns == counts(s.doing1) + counts(s.doing2)

  val invariant = all {
    endWaitsForTheWork,
    somebodyStartsTheEnd,
    everyTaskIsSomewhere,
    runsMatchFrames,
  }

  // One run reserves the end. Thread 1 then takes the last task, and thread 2
  // finds the list empty. The end starts with the settle of thread 1.
  run fixedIdleDriveLeavesTheEndToTheLastRunTest =
    init
      .then(queueTask)
      .then(takeTask(1)).expect(s.activeRuns == 1 and invariant)
      .then(queueTask)
      .then(reserveEnd(1))
      .then(leaveRun(1))
      .then(settle(1)).expect(not(s.ending) and invariant)
      .then(takeTask(1)).expect(s.listed == 0 and s.activeRuns == 1 and invariant)
      .then(driveEmptyList(2)).expect(not(s.ending) and invariant)
      .then(leaveRun(1))
      .then(settle(1)).expect(s.ending and s.ran == 2 and invariant)

  // Both threads run a task. The first settle finds the other run, and the
  // second one starts the end.
  run fixedLastSettleStartsTheEndTest =
    init
      .then(queueTask)
      .then(queueTask)
      .then(takeTask(1))
      .then(takeTask(2)).expect(s.activeRuns == 2 and invariant)
      .then(reserveEnd(2))
      .then(leaveRun(1))
      .then(settle(1)).expect(not(s.ending) and invariant)
      .then(leaveRun(2))
      .then(settle(2)).expect(s.ending and invariant)

  // Negative control: the task that thread 1 holds is in neither place when
  // thread 2 looks, so the end starts before the task has run.
  run takeBeforeFrameStartsTheEndEarlyTest =
    initTakeBeforeFrame
      .then(queueTask)
      .then(takeTask(1)).expect(s.activeRuns == 0 and invariant)
      .then(enterFrame(1))
      .then(queueTask)
      .then(reserveEnd(1))
      .then(leaveRun(1))
      .then(settle(1)).expect(not(s.ending) and invariant)
      .then(takeTask(1))
      .then(driveEmptyList(2)).expect(s.ending and s.ran == 1 and not(endWaitsForTheWork))

  // Negative control: thread 2 looks at the empty list in a frame while thread
  // 1 settles, and nobody is left to start the end.
  run lookInFrameStrandsTheEndTest =
    initLookInFrame
      .then(queueTask)
      .then(takeTask(1))
      .then(reserveEnd(1))
      .then(leaveRun(1))
      .then(lookInFrame(2)).expect(s.activeRuns == 1 and invariant)
      .then(settle(1)).expect(not(s.ending) and invariant)
      .then(leaveEmptyList(2)).expect(not(s.ending) and not(somebodyStartsTheEnd))
}
