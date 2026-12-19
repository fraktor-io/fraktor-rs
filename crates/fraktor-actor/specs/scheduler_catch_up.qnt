// SPDX-License-Identifier: Apache-2.0
// spec-kind: impl

// How a drive turn of the system catches its scheduler up with a clock that
// jumped (#1710). Pekko's `LightArrayRevolverScheduler.nextTick`
// (`LightArrayRevolverScheduler.scala:331-369`) steps one bucket per pass,
// with no limit, on a thread of its own. fraktor runs the scheduler inside
// the driver of the system (#931, #938). On a host that cannot preempt a
// turn, such as a browser main thread, one turn after a long clock jump
// would step every elapsed tick before it returns. A catch-up tick budget
// (`SchedulerSettings::with_catch_up_tick_budget`) bounds the ticks one turn
// steps. The budget has no upstream counterpart: the spec is written from
// the Rust path (`LightArrayRevolverScheduler::fire_due_tasks_in_turn`,
// `CatchUpTickBudget::turn`, `WheelState`), as the testing guide allows for
// paths with no upstream counterpart. Without a budget the turn behaves as
// Pekko's loop.
//
// Time is counted in ticks: `now` is the clock divided by the tick, and
// `wheel` is the wheel's `total_tick`, the next tick it steps. A tick `t` is
// due once `t <= now`, so the wheel is `now + 1 - wheel` ticks behind. A task
// scheduled with a delay of `d` ticks waits in the queue until a turn takes
// it in at `now`, and then fires when the wheel steps tick `now + d`. The
// clock does not move during a turn, and delays stay below the wheel size,
// so a task never waits for a later round of the wheel.
//
// `budget` 0 stands for a system without a budget.
module scheduler_catch_up {
  type Queued = { id: int, delay: int, seq: int }
  type Task = { id: int, deadline: int, seq: int }
  type Ran = { id: int, deadline: int, seq: int, at: int }
  type Wheel = { wheel: int, pending: List[Task], fired: List[Ran] }

  // What `step` picks from. The runs below also use other ids and jumps.
  pure val Ids = Set(1, 2)
  pure val Delays = Set(1, 2)
  pure val Jumps = Set(1, 2)
  pure val Budgets = Set(0, 1, 2)
  // The clock stops here, so a turn steps at most `MaxNow + 1` ticks.
  pure val MaxNow = 3

  var budget: int
  var now: int
  var wheel: int
  // Scheduled, not yet taken into the wheel, in the order of scheduling.
  var queue: List[Queued]
  // In the wheel, in the order the turns took them in.
  var pending: List[Task]
  // The tasks that ran, in the order they ran, with the tick they ran at.
  var fired: List[Ran]
  // The ids scheduled so far; `seq` of a task is the count before it.
  var used: Set[int]
  var scheduled: int
  // The ticks the last turn stepped.
  var stepped: int
  // `is_catching_up` after the last action: a budgeted turn left due work.
  var catchingUp: bool
  var lastAction: str

  pure def hasScheduled(q: List[Queued], p: List[Task]): bool = q.length() > 0 or p.length() > 0
  pure def behindOf(n: int, w: int): int = if (n + 1 - w > 0) n + 1 - w else 0
  // `CatchUpTickBudget::plan`: the ticks a turn steps and whether ticks remain
  // behind for a later turn.
  pure def turnTicks(b: int, behind: int): int = if (b == 0 or behind <= b) behind else b
  pure def turnMore(b: int, behind: int): bool = b != 0 and behind > b
  // `is_catching_up`: a budget is set, a task is scheduled and the wheel is
  // behind the clock.
  pure def catching(b: int, q: List[Queued], p: List[Task], n: int, w: int): bool =
    b != 0 and hasScheduled(q, p) and behindOf(n, w) > 0

  // One `next_tick` that advances: runs the tasks of the bucket `wheel`, in
  // the order they went into it (`WheelState::advance_bucket`).
  pure def advance(w: Wheel): Wheel = {
    val due = w.pending.select(t => t.deadline == w.wheel)
    {
      wheel: w.wheel + 1,
      pending: w.pending.select(t => t.deadline != w.wheel),
      fired: due.foldl(w.fired, (f, t) => f.append({ id: t.id, deadline: t.deadline, seq: t.seq, at: w.wheel })),
    }
  }

  // Steps `ticks` ticks, stopping once nothing is scheduled.
  pure def stepTicks(w: Wheel, q: List[Queued], ticks: int): Wheel =
    range(0, MaxNow + 1).foldl(w, (acc, i) => if (i < ticks and hasScheduled(q, acc.pending)) advance(acc) else acc)

  // The step that sleeps: takes the queue into the wheel at `n`
  // (`WheelState::ingest_queue`).
  pure def ingest(n: int, q: List[Queued], p: List[Task]): List[Task] =
    q.foldl(p, (acc, e) => acc.append({ id: e.id, deadline: n + e.delay, seq: e.seq }))

  action initWith(b: int): bool = all {
    Budgets.contains(b),
    budget' = b,
    now' = 0,
    wheel' = 0,
    queue' = List(),
    pending' = List(),
    fired' = List(),
    used' = Set(),
    scheduled' = 0,
    stepped' = 0,
    catchingUp' = false,
    lastAction' = "init",
  }

  action init = {
    nondet b = Budgets.oneOf()
    initWith(b)
  }

  action schedule(id: int, delay: int): bool = {
    val queueAfter = queue.append({ id: id, delay: delay, seq: scheduled })
    all {
      not(used.contains(id)),
      delay > 0,
      budget' = budget,
      now' = now,
      wheel' = wheel,
      queue' = queueAfter,
      pending' = pending,
      fired' = fired,
      used' = used.union(Set(id)),
      scheduled' = scheduled + 1,
      stepped' = stepped,
      catchingUp' = catching(budget, queueAfter, pending, now, wheel),
      lastAction' = "schedule",
    }
  }

  action elapse(ticks: int): bool = all {
    ticks > 0,
    now + ticks <= MaxNow,
    budget' = budget,
    now' = now + ticks,
    wheel' = wheel,
    queue' = queue,
    pending' = pending,
    fired' = fired,
    used' = used,
    scheduled' = scheduled,
    stepped' = stepped,
    catchingUp' = catching(budget, queue, pending, now + ticks, wheel),
    lastAction' = "elapse",
  }

  // One turn under budget `b`. With nothing scheduled the turn does nothing.
  // An empty wheel first moves to the clock in one step
  // (`skip_idle_ticks`). The turn steps the ticks `turnTicks` plans and,
  // unless ticks remain, takes the queue in without stepping another tick
  // (`take_in_queue` with a budget, the step that sleeps without one). The
  // clock does not move during a turn, so both close the same way here.
  action turn(b: int, label: str): bool = {
    val isScheduled = hasScheduled(queue, pending)
    val start = if (isScheduled and pending.length() == 0 and wheel < now + 1) now + 1 else wheel
    val behind = behindOf(now, start)
    val ran = stepTicks({ wheel: start, pending: pending, fired: fired }, queue, turnTicks(b, behind))
    val closes = isScheduled and not(turnMore(b, behind)) and hasScheduled(queue, ran.pending)
    val pendingAfter = if (closes) ingest(now, queue, ran.pending) else ran.pending
    val queueAfter = if (closes) List() else queue
    all {
      budget' = budget,
      now' = now,
      wheel' = ran.wheel,
      queue' = queueAfter,
      pending' = pendingAfter,
      fired' = ran.fired,
      used' = used,
      scheduled' = scheduled,
      stepped' = ran.wheel - start,
      catchingUp' = catching(budget, queueAfter, pendingAfter, now, ran.wheel),
      lastAction' = label,
    }
  }

  // `run_one` and a `drive_async` turn: bounded by the budget.
  action drive = turn(budget, "drive")

  // `run_until_idle` and `terminate_and_run`: every due task, whatever the
  // budget.
  action runUntilIdle = turn(0, "runUntilIdle")

  // `drive` and `runUntilIdle` share one turn here, so that the model checker
  // unfolds the turn once per step.
  action step = {
    nondet id = Ids.oneOf()
    nondet delay = Delays.oneOf()
    nondet ticks = Jumps.oneOf()
    nondet idle = Set(false, true).oneOf()
    any {
      schedule(id, delay),
      elapse(ticks),
      turn(if (idle) 0 else budget, if (idle) "runUntilIdle" else "drive"),
    }
  }

  pure def before(a: Ran, c: Ran): bool = a.deadline < c.deadline or (a.deadline == c.deadline and a.seq < c.seq)

  // A budgeted turn steps at most the budget.
  val withinBudget = (lastAction == "drive" and budget != 0) implies stepped <= budget
  // A task runs at the tick it is due, never before the clock reaches it.
  val firesAtItsDeadline = fired.foldl(true, (ok, r) => ok and r.at == r.deadline and r.at <= now)
  // Tasks run in the order of their deadlines, and in the order they were
  // scheduled when they share one. The order is strict, so no task runs
  // twice.
  val firesOnceInDeadlineOrder = fired.indices().forall(i => i + 1 < fired.length() implies before(fired[i], fired[i + 1]))
  // Every scheduled task is queued, in the wheel, or fired.
  val nothingLost = queue.length() + pending.length() + fired.length() == scheduled
  // A turn that reports nothing left behind leaves no due task in the wheel.
  val caughtUpLeavesNoDueTask =
    ((lastAction == "drive" or lastAction == "runUntilIdle") and not(catchingUp))
      implies pending.foldl(true, (ok, t) => ok and t.deadline > now)
  // Only a budgeted turn leaves work behind; `run_until_idle` never does.
  val onlyBudgetedTurnsStop = (budget == 0 or lastAction == "runUntilIdle") implies not(catchingUp)
  val invariant = withinBudget and firesAtItsDeadline and firesOnceInDeadlineOrder and nothingLost
    and caughtUpLeavesNoDueTask and onlyBudgetedTurnsStop

  pure def ids(f: List[Ran]): List[int] = f.foldl(List(), (l, r) => l.append(r.id))

  // A budget of 1 after a jump of 3 ticks: the first turn stops at the
  // budget and reports that more remains, and the next turn goes on from
  // there with no new wake. Tasks 2 and 3 share a deadline and run in the
  // order they were scheduled.
  run budgetStopsAndTheNextTurnGoesOnTest =
    initWith(1)
      .then(schedule(1, 1))
      .then(schedule(2, 2))
      .then(schedule(3, 2))
      .then(drive)
      .expect(wheel == 1 and pending.length() == 3 and not(catchingUp) and invariant)
      .then(elapse(3))
      .expect(catchingUp and invariant)
      .then(drive)
      .expect(stepped == 1 and wheel == 2 and ids(fired) == List(1) and catchingUp and invariant)
      .then(drive)
      .expect(wheel == 3 and ids(fired) == List(1, 2, 3) and not(catchingUp) and invariant)

  // Without a budget one turn steps every elapsed tick, as Pekko's loop does.
  run noBudgetRunsToTheClockTest =
    initWith(0)
      .then(schedule(1, 1))
      .then(schedule(2, 2))
      .then(schedule(3, 2))
      .then(drive)
      .then(elapse(3))
      .expect(not(catchingUp) and invariant)
      .then(drive)
      .expect(stepped == 2 and ids(fired) == List(1, 2, 3) and not(catchingUp) and invariant)

  // `run_until_idle` fires every due task even with a budget of 1.
  run runUntilIdleIgnoresTheBudgetTest =
    initWith(1)
      .then(schedule(1, 1))
      .then(schedule(2, 2))
      .then(drive)
      .then(elapse(3))
      .then(runUntilIdle)
      .expect(ids(fired) == List(1, 2) and not(catchingUp) and invariant)

  // A turn exactly the budget behind steps it and takes in the task queued
  // meanwhile, and the tasks run in deadline order.
  run turnAtTheBudgetTakesTheQueueInTest =
    initWith(1)
      .then(schedule(1, 3))
      .then(drive)
      .then(schedule(2, 1))
      .then(elapse(1))
      .then(drive)
      .expect(stepped == 1 and wheel == 2 and queue == List() and not(catchingUp) and invariant)
      .expect(pending.select(t => t.id == 2) == List({ id: 2, deadline: 2, seq: 1 }))
      .then(elapse(1))
      .then(drive)
      .expect(ids(fired) == List(2) and invariant)
      .then(elapse(1))
      .then(drive)
      .expect(ids(fired) == List(2, 1) and invariant)
}
