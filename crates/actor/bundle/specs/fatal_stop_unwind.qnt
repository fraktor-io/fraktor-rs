// SPDX-License-Identifier: Apache-2.0
// spec-kind: impl
// The end of a system after a fatal failure, when the drop of a cell it
// takes back panics (#983, #971). From Pekko v2.0.0:
// with `pekko.jvm-exit-on-fatal-error` off, the uncaught handler calls
// `terminate()` (`ActorSystem.scala:894-896`), which starts the end and
// returns; the end goes on asynchronously and completes `whenTerminated`
// after the termination callbacks (`ActorSystem.scala:1335-1363`). A failure
// in an actor's clean-up does not stop the end: `finishTerminate` catches the
// failure of `postStop` and runs every later step in `finally`
// (`dungeon/FaultHandling.scala:247-276`).
//
// fraktor has no `finally` around a cell's drop. The stop takes the actors
// out of the executor's table under its lock, lets the lock go, and drops
// the cells the closed mailboxes hand back before it closes the boundary and
// completes the end (#957). A drop that panics unwinds out of the stop, so
// the end cannot complete in the same call. The guard around the stop marks
// the system fatal as the unwind passes, while the boundary is still open,
// and the next drive runs the stop again and ends the system. Pekko's end
// goes on past the failure on its own; fraktor's waits for the next drive.
// The end completes in both.
//
// One idle actor's cell waits in its mailbox; `dropPanics` says whether its
// drop panics (it panics once). `failFatally` is a fatal failure that a guard
// has marked. `drive` is one entry to the system: with the fatal mark set it
// starts the stop, and otherwise it does nothing. The stop is split at the
// lock, the call into the cell's drop, and the unwind.
//
// `unwindBugLeavesFatalClear` is the behavior before #983: the stop of a
// drive had no guard, so the unwind left the mark clear and no later drive
// ended the system. It is not a `step`. `dropCellBugUnderLock` drops the
// cell while the lock is held, which `noForeignDropUnderLock` rules out; the
// replay cannot see the lock, so only the spec checks it.
module fatal_stop_unwind {
  type Phase = Idle | Taken | Dropping | Unwinding | Closing | Completing

  type Stop = {
    phase: Phase,
    fatal: bool,
    routesClosed: bool,
    // The executor's lock, held while the stop takes the actors out.
    locked: bool,
    cellHeld: bool,
    cellDropped: bool,
    dropPanics: bool,
    // A foreign drop ran while the lock was held.
    droppedUnderLock: bool,
    boundaryClosed: bool,
    completed: bool,
  }

  var state: Stop

  action initWith(dropPanics: bool): bool = state' = {
    phase: Idle, fatal: false, routesClosed: false, locked: false, cellHeld: true, cellDropped: false,
    dropPanics: dropPanics, droppedUnderLock: false, boundaryClosed: false, completed: false,
  }

  action init = {
    nondet dropPanics = Bool.oneOf()
    initWith(dropPanics)
  }

  action failFatally = all {
    state.phase == Idle, not(state.routesClosed), not(state.fatal),
    state' = { ...state, fatal: true },
  }

  // The stop clears the mark, closes the routes and takes the actors out
  // under the lock.
  action drive = all {
    state.phase == Idle,
    state' = if (state.fatal) { ...state, phase: Taken, fatal: false, routesClosed: true, locked: true } else state,
  }

  action release = all {
    state.phase == Taken,
    state' = { ...state, phase: Dropping, locked: false },
  }

  // The drop of the cell is a call into user code.
  action dropCell = all {
    state.phase == Dropping,
    state' = if (not(state.cellHeld)) { ...state, phase: Closing }
      else {
        ...state,
        cellHeld: false,
        cellDropped: true,
        droppedUnderLock: state.droppedUnderLock or state.locked,
        phase: if (state.dropPanics) Unwinding else Closing,
      },
  }

  // The guard marks the system fatal as the unwind leaves the stop; the
  // boundary has not closed yet.
  action unwind = all {
    state.phase == Unwinding,
    state' = { ...state, phase: Idle, fatal: true, dropPanics: false },
  }

  action unwindBugLeavesFatalClear = all {
    state.phase == Unwinding,
    state' = { ...state, phase: Idle, dropPanics: false },
  }

  // A drop that runs before the lock is let go. It is not a `step`.
  action dropCellBugUnderLock = all {
    state.phase == Taken, state.cellHeld,
    state' = { ...state, phase: Closing, cellHeld: false, cellDropped: true, droppedUnderLock: state.locked },
  }

  action closeBoundary = all {
    state.phase == Closing,
    state' = { ...state, phase: Completing, boundaryClosed: true },
  }

  action complete = all {
    state.phase == Completing,
    state' = { ...state, phase: Idle, completed: true },
  }

  action step = any { failFatally, drive, release, dropCell, unwind, closeBoundary, complete }

  // Between drives, a system whose routes are closed has ended or will end
  // at the next drive.
  val endIsReachable = state.phase == Idle and state.routesClosed implies (state.completed or state.fatal)
  val noForeignDropUnderLock = not(state.droppedUnderLock)
  val boundaryClosesAfterTheDrop = state.boundaryClosed implies not(state.cellHeld)
  val completesAfterTheBoundary = state.completed implies state.boundaryClosed and state.routesClosed

  val invariant = all {
    endIsReachable,
    noForeignDropUnderLock,
    boundaryClosesAfterTheDrop,
    completesAfterTheBoundary,
  }

  run endsWithoutPanicTest =
    initWith(false)
      .then(failFatally).then(drive).expect(state.routesClosed and state.locked)
      .then(release).then(dropCell).expect(state.cellDropped and not(state.boundaryClosed))
      .then(closeBoundary).then(complete).expect(state.completed and invariant)
      .then(drive).expect(state.completed and invariant)

  // #971 and #983: the drop's panic leaves the boundary open and the end
  // pending, and the next drive ends the system.
  run dropPanicEndsAtTheNextDriveTest =
    initWith(true)
      .then(failFatally).then(drive).then(release).then(dropCell)
      .then(unwind).expect(state.fatal and state.routesClosed and not(state.boundaryClosed) and invariant)
      .then(drive).then(release).then(dropCell).then(closeBoundary)
      .then(complete).expect(state.completed and invariant)

  // Before #983: the unwind leaves the mark clear, so the routes are closed,
  // the end is pending, and a drive does not end it.
  run unwindBugLeavesTheEndOpenTest =
    initWith(true)
      .then(failFatally).then(drive).then(release).then(dropCell)
      .then(unwindBugLeavesFatalClear).expect(not(endIsReachable) and not(invariant))
      .then(drive).expect(not(state.completed) and state.phase == Idle)

  // The stop drops the cell before it lets the lock go; the drop could call
  // back into the system and spin on the lock.
  run dropUnderTheLockTest =
    initWith(false)
      .then(failFatally).then(drive)
      .then(dropCellBugUnderLock).expect(not(noForeignDropUnderLock) and not(invariant))
}
