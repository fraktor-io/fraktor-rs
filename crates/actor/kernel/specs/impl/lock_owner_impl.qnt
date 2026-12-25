// spec-kind: impl
// The owner record of the kernel's locks (#1294): the cell is a `LockCell`
// (crates/actor/kernel/src/kernel/sync/lock_cell.rs) with its `OwnerRecord`
// (kernel/sync/owner_record.rs), and the monitor is a `ReentrantCell`
// (kernel/sync/reentrant_cell.rs), whose record is `Holder.context`.
//
// Two execution contexts each run a stack of sections. A section of the
// cell is not reentrant: the context holding it that takes it again gets a
// panic naming the cell, which its own section catches, and the cell stays
// held. A section of the monitor is reentrant: the holder enters again and
// the monitor counts the depth. Another context that takes either one while
// it is held waits, and takes it when the holder lets it go. A context waits
// only with nothing held, so two contexts never wait for each other.
//
// The record names the context that holds the lock, and no one while it is
// free: a stale record makes the holder's next take of the cell panic, or
// lets a context enter a monitor it does not hold.
module lock_owner {
  // A context is "A" or "B", a lock is "cell" or "monitor", and a holder, a
  // record or a wait is "" for no one and nothing.
  type Tid = str
  type Lock = str

  pure val TA = "A"
  pure val TB = "B"
  pure val Cell = "cell"
  pure val Monitor = "monitor"
  pure val NoOne = ""
  pure val Tids = Set(TA, TB)
  // How many sections a context nests.
  pure val MaxDepth = 3

  var stacks: Tid -> List[Lock]
  var waits: Tid -> Lock
  var cellHolder: Tid
  var cellRecord: Tid
  var monitorHolder: Tid
  var monitorDepth: int
  var monitorRecord: Tid
  var reentryPanics: int

  action init = all {
    stacks' = Tids.mapBy(_ => List()),
    waits' = Tids.mapBy(_ => NoOne),
    cellHolder' = NoOne,
    cellRecord' = NoOne,
    monitorHolder' = NoOne,
    monitorDepth' = 0,
    monitorRecord' = NoOne,
    reentryPanics' = 0,
  }

  pure def other(t: Tid): Tid = if (t == TA) TB else TA
  def innermost(t: Tid): Lock = stacks.get(t)[stacks.get(t).length() - 1]
  def holder(l: Lock): Tid = if (l == Cell) cellHolder else monitorHolder
  def runs(t: Tid): bool = waits.get(t) == NoOne
  def roomFor(t: Tid): bool = stacks.get(t).length() < MaxDepth
  def popped(t: Tid): Tid -> List[Lock] = stacks.setBy(t, s => s.slice(0, s.length() - 1))

  action unchangedCell: bool = all { cellHolder' = cellHolder, cellRecord' = cellRecord }
  action unchangedMonitor: bool = all {
    monitorHolder' = monitorHolder,
    monitorDepth' = monitorDepth,
    monitorRecord' = monitorRecord,
  }

  // A take of the cell by a context that does not hold it: it gets the cell
  // when it is free, and waits otherwise. A waiter leaves the record alone.
  action enterCell(t: Tid): bool = all {
    runs(t),
    roomFor(t),
    cellHolder != t,
    reentryPanics' = reentryPanics,
    unchangedMonitor,
    if (cellHolder == NoOne) all {
      cellHolder' = t,
      cellRecord' = t,
      stacks' = stacks.setBy(t, s => s.append(Cell)),
      waits' = waits,
    } else all {
      stacks.get(t).length() == 0,
      waits' = waits.set(t, Cell),
      stacks' = stacks,
      cellHolder' = cellHolder,
      cellRecord' = cellRecord,
    },
  }

  // The holder of the cell takes it again: the take panics, and the
  // holder's section catches the panic and still holds the cell.
  action reenterCell(t: Tid): bool = all {
    runs(t),
    cellHolder == t,
    reentryPanics' = reentryPanics + 1,
    stacks' = stacks,
    waits' = waits,
    unchangedCell,
    unchangedMonitor,
  }

  // The innermost section of the cell ends, by returning or by unwinding,
  // and leaves `recordAfter` in the record. A context waiting for the cell
  // takes it.
  action leaveCell(t: Tid, recordAfter: Tid): bool = all {
    runs(t),
    stacks.get(t).length() > 0,
    innermost(t) == Cell,
    reentryPanics' = reentryPanics,
    unchangedMonitor,
    if (waits.get(other(t)) == Cell) all {
      cellHolder' = other(t),
      cellRecord' = other(t),
      stacks' = popped(t).setBy(other(t), s => s.append(Cell)),
      waits' = waits.set(other(t), NoOne),
    } else all {
      cellHolder' = NoOne,
      cellRecord' = recordAfter,
      stacks' = popped(t),
      waits' = waits,
    },
  }

  action returnFromCell(t: Tid): bool = leaveCell(t, NoOne)
  action unwindFromCell(t: Tid): bool = leaveCell(t, NoOne)

  // A take of the monitor: the holder enters again, another context waits.
  action enterMonitor(t: Tid): bool = all {
    runs(t),
    roomFor(t),
    reentryPanics' = reentryPanics,
    unchangedCell,
    if (monitorHolder == NoOne or monitorHolder == t) all {
      monitorHolder' = t,
      monitorDepth' = monitorDepth + 1,
      monitorRecord' = t,
      stacks' = stacks.setBy(t, s => s.append(Monitor)),
      waits' = waits,
    } else all {
      stacks.get(t).length() == 0,
      waits' = waits.set(t, Monitor),
      stacks' = stacks,
      unchangedMonitor,
    },
  }

  // The innermost section of the monitor ends. The monitor is free only
  // when the holder's outermost section ends.
  action leaveMonitor(t: Tid): bool = all {
    runs(t),
    stacks.get(t).length() > 0,
    innermost(t) == Monitor,
    reentryPanics' = reentryPanics,
    unchangedCell,
    val depth = monitorDepth - 1
    if (depth > 0) all {
      monitorHolder' = monitorHolder,
      monitorDepth' = depth,
      monitorRecord' = monitorRecord,
      stacks' = popped(t),
      waits' = waits,
    } else if (waits.get(other(t)) == Monitor) all {
      monitorHolder' = other(t),
      monitorDepth' = 1,
      monitorRecord' = other(t),
      stacks' = popped(t).setBy(other(t), s => s.append(Monitor)),
      waits' = waits.set(other(t), NoOne),
    } else all {
      monitorHolder' = NoOne,
      monitorDepth' = 0,
      monitorRecord' = NoOne,
      stacks' = popped(t),
      waits' = waits,
    },
  }

  action step = {
    nondet t = Tids.oneOf()
    any {
      enterCell(t),
      reenterCell(t),
      returnFromCell(t),
      unwindFromCell(t),
      enterMonitor(t),
      leaveMonitor(t),
    }
  }

  def sections(t: Tid, l: Lock): int = stacks.get(t).foldl(0, (n, s) => if (s == l) n + 1 else n)

  // The record names exactly the holder.
  val cellRecordNamesTheHolder = cellRecord == cellHolder
  val monitorRecordNamesTheHolder = monitorRecord == monitorHolder
  // The cell is never open twice; the monitor's depth counts the holder's
  // open sections.
  val cellOpensOnce = Tids.forall(t => sections(t, Cell) == (if (cellHolder == t) 1 else 0))
  val depthCountsTheSections = Tids.forall(t => sections(t, Monitor) == (if (monitorHolder == t) monitorDepth else 0))
  // A context waits only with nothing held, for a lock the other holds.
  val waitersHoldNothing =
    Tids.forall(t => waits.get(t) == NoOne or (stacks.get(t).length() == 0 and holder(waits.get(t)) == other(t)))
  val invariant = all {
    cellRecordNamesTheHolder,
    monitorRecordNamesTheHolder,
    cellOpensOnce,
    depthCountsTheSections,
    waitersHoldNothing,
  }

  // The holder of the cell takes it again and gets a panic; the cell is
  // still held until its section ends.
  run reentryPanicsAndKeepsTheCellTest =
    init
      .then(enterCell(TA))
      .then(reenterCell(TA))
      .then(all { assert(cellHolder == TA and reentryPanics == 1), returnFromCell(TA) })
      .expect(cellHolder == NoOne and cellRecord == NoOne)

  // After a section unwinds, the same context takes the cell again without
  // a panic.
  run unwindClearsTheRecordTest =
    init
      .then(enterCell(TA))
      .then(unwindFromCell(TA))
      .then(enterCell(TA))
      .expect(cellHolder == TA and reentryPanics == 0)

  // Another context waits, leaves the record alone, and takes the cell when
  // the holder lets it go.
  run anotherContextWaitsForTheCellTest =
    init
      .then(enterCell(TA))
      .then(enterCell(TB))
      .then(all { assert(waits.get(TB) == Cell and cellRecord == TA), returnFromCell(TA) })
      .expect(cellHolder == TB and cellRecord == TB)

  // The holder enters the monitor again; the monitor stays held until the
  // outermost section ends, and the waiter takes it then.
  run monitorCountsTheDepthTest =
    init
      .then(enterMonitor(TA))
      .then(enterMonitor(TA))
      .then(enterMonitor(TB))
      .then(leaveMonitor(TA))
      .then(all { assert(monitorHolder == TA and waits.get(TB) == Monitor), leaveMonitor(TA) })
      .expect(monitorHolder == TB and monitorDepth == 1)

  // A section of the cell inside sections of the monitor, and the cell
  // taken again from there.
  run cellInsideTheMonitorTest =
    init
      .then(enterMonitor(TA))
      .then(enterCell(TA))
      .then(enterMonitor(TA))
      .then(reenterCell(TA))
      .then(leaveMonitor(TA))
      .then(returnFromCell(TA))
      .then(leaveMonitor(TA))
      .expect(monitorHolder == NoOne and cellHolder == NoOne and reentryPanics == 1)

  // Negative-control bug actions (#1876, not wired into `step`).
  action enterCellBugWaiterOverwritesRecord(t: Tid): bool = all {
    runs(t),
    roomFor(t),
    cellHolder != NoOne,
    cellHolder != t,
    stacks.get(t).length() == 0,
    reentryPanics' = reentryPanics,
    unchangedMonitor,
    waits' = waits.set(t, Cell),
    stacks' = stacks,
    cellHolder' = cellHolder,
    cellRecord' = t,
  }

  action leaveMonitorBugKeepsRecord(t: Tid): bool = all {
    runs(t),
    stacks.get(t).length() > 0,
    innermost(t) == Monitor,
    monitorDepth == 1,
    waits.get(other(t)) != Monitor,
    reentryPanics' = reentryPanics,
    unchangedCell,
    monitorHolder' = NoOne,
    monitorRecord' = t,
    monitorDepth' = 0,
    stacks' = popped(t),
    waits' = waits,
  }

  action leaveMonitorBugDropsDepth(t: Tid): bool = all {
    runs(t),
    stacks.get(t).length() > 0,
    innermost(t) == Monitor,
    monitorDepth > 1,
    reentryPanics' = reentryPanics,
    unchangedCell,
    monitorHolder' = NoOne,
    monitorRecord' = NoOne,
    monitorDepth' = 0,
    stacks' = popped(t),
    waits' = waits,
  }

  action reenterCellBugOpensTwice(t: Tid): bool = all {
    runs(t),
    roomFor(t),
    cellHolder == t,
    reentryPanics' = reentryPanics,
    stacks' = stacks.setBy(t, s => s.append(Cell)),
    waits' = waits,
    unchangedCell,
    unchangedMonitor,
  }

  // A take of the free cell that leaves the record alone (#2324): a cheaper
  // way of naming the holder that skips writing it.
  action enterCellBugSkipsTheRecord(t: Tid): bool = all {
    runs(t),
    roomFor(t),
    cellHolder == NoOne,
    reentryPanics' = reentryPanics,
    unchangedMonitor,
    cellHolder' = t,
    cellRecord' = cellRecord,
    stacks' = stacks.setBy(t, s => s.append(Cell)),
    waits' = waits,
  }

  action enterCellBugWaitWhileHolding(t: Tid): bool = all {
    runs(t),
    roomFor(t),
    cellHolder != NoOne,
    cellHolder != t,
    stacks.get(t).length() > 0,
    reentryPanics' = reentryPanics,
    unchangedMonitor,
    waits' = waits.set(t, Cell),
    stacks' = stacks,
    unchangedCell,
  }

  // Negative controls (#1876): broken transitions must violate `invariant`.
  // Unwinding a cell section without clearing `OwnerRecord` (#1294) leaves a
  // stale record while the cell is free.
  run bugUnwindKeepsCellRecordTest =
    init
      .then(enterCell(TA))
      .then(leaveCell(TA, TA))
      .expect(not(cellRecordNamesTheHolder) and not(invariant))

  // A context waiting for the cell overwrites the holder's record.
  run bugWaiterOverwritesCellRecordTest =
    init
      .then(enterCell(TA))
      .then(enterCellBugWaiterOverwritesRecord(TB))
      .expect(not(cellRecordNamesTheHolder) and not(invariant))

  // The holder's last monitor exit frees the monitor but leaves a stale record.
  run bugMonitorExitKeepsRecordTest =
    init
      .then(enterMonitor(TA))
      .then(leaveMonitorBugKeepsRecord(TA))
      .expect(not(monitorRecordNamesTheHolder) and not(invariant))

  // An inner monitor exit frees the monitor while an outer section stays open.
  run bugMonitorDropsDepthTest =
    init
      .then(enterMonitor(TA))
      .then(enterMonitor(TA))
      .then(leaveMonitorBugDropsDepth(TA))
      .expect(not(depthCountsTheSections) and not(invariant))

  // Re-entering the cell opens a second cell section instead of panicking.
  run bugCellReentryOpensTwiceTest =
    init
      .then(enterCell(TA))
      .then(reenterCellBugOpensTwice(TA))
      .expect(not(cellOpensOnce) and not(invariant))

  // The take of the free cell does not record its holder (#2324), so the
  // holder's next take finds no holder in the record and waits for itself.
  run bugTakeSkipsTheRecordTest =
    init
      .then(enterCellBugSkipsTheRecord(TA))
      .expect(not(cellRecordNamesTheHolder) and not(invariant))

  // A context waits for the cell while still holding the monitor.
  run bugWaitWhileHoldingMonitorTest =
    init
      .then(enterCell(TA))
      .then(enterMonitor(TB))
      .then(enterCellBugWaitWhileHolding(TB))
      .expect(not(waitersHoldNothing) and not(invariant))
}
