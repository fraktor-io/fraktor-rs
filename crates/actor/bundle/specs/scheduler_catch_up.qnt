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
  type Wheel = {
    wheel: int,
    p0: bool,
    p1: bool,
    p2: bool,
    fLen: int,
    f0: Ran,
    f1: Ran,
    f2: Ran,
  }

  // What `step` picks from. The runs below also use other ids and jumps.
  pure val Ids = Set(1, 2)
  pure val Delays = Set(1, 2)
  pure val Jumps = Set(1, 2)
  pure val Budgets = Set(0, 1, 2)
  // The clock stops here, so a turn steps at most `MaxNow + 1` ticks.
  pure val MaxNow = 3

  pure val ACT_INIT: int = 0
  pure val ACT_SCHEDULE: int = 1
  pure val ACT_ELAPSE: int = 2
  pure val ACT_DRIVE: int = 3
  pure val ACT_RUN_UNTIL_IDLE: int = 4

  pure val ST_NONE: int = 0
  pure val ST_QUEUED: int = 1
  pure val ST_PENDING: int = 2
  pure val ST_FIRED: int = 3

  pure val EMPTY_RAN: Ran = { id: 0, deadline: 0, seq: 0, at: 0 }

  var budget: int
  var now: int
  var wheel: int
  // Scheduled, not yet taken into the wheel, in the order of scheduling.
  // Mirrors the `ST_QUEUED` slots below for ITF trace export.
  var queue: List[Queued]
  // The tasks that ran, in the order they ran, with the tick they ran at.
  // Mirrors `(fLen, f0, f1, f2)` below for ITF trace export.
  var fired: List[Ran]
  // Flat per-task slots indexed by `seq` (0..2; `step` schedules at most
  // `|Ids| = 2` tasks and the `run` tests at most 3). `time*` holds `delay`
  // while `ST_QUEUED` and `deadline` while `ST_PENDING` or `ST_FIRED`.
  var s0: int
  var id0: int
  var time0: int
  var s1: int
  var id1: int
  var time1: int
  var s2: int
  var id2: int
  var time2: int
  // Fired tasks in firing order.
  var fLen: int
  var f0: Ran
  var f1: Ran
  var f2: Ran
  var scheduled: int
  // The ticks the last turn stepped.
  var stepped: int
  // `is_catching_up` after the last action: a budgeted turn left due work.
  var catchingUp: bool
  var lastAction: int

  pure def isBudget(b: int): bool = b == 0 or b == 1 or b == 2
  pure def isUsed(
    st0: int, i0: int,
    st1: int, i1: int,
    st2: int, i2: int,
    id: int
  ): bool =
    (st0 != ST_NONE and i0 == id)
      or (st1 != ST_NONE and i1 == id)
      or (st2 != ST_NONE and i2 == id)

  pure def hasQueuedSlots(st0: int, st1: int, st2: int): bool =
    st0 == ST_QUEUED or st1 == ST_QUEUED or st2 == ST_QUEUED

  pure def hasPendingSlots(st0: int, st1: int, st2: int): bool =
    st0 == ST_PENDING or st1 == ST_PENDING or st2 == ST_PENDING

  pure def hasScheduledSlots(st0: int, st1: int, st2: int): bool =
    hasQueuedSlots(st0, st1, st2) or hasPendingSlots(st0, st1, st2)

  pure def behindOf(n: int, w: int): int = if (n + 1 - w > 0) n + 1 - w else 0
  // `CatchUpTickBudget::turn`: the ticks a turn steps and whether ticks remain
  // behind for a later turn. A turn without a budget steps every tick behind.
  pure def turnTicks(b: int, behind: int): int = if (b == 0 or behind <= b) behind else b
  pure def turnMore(b: int, behind: int): bool = b != 0 and behind > b
  // `is_catching_up`: a budget is set, a task is scheduled and the wheel is
  // behind the clock.
  pure def catchingSlots(b: int, st0: int, st1: int, st2: int, n: int, w: int): bool =
    b != 0 and hasScheduledSlots(st0, st1, st2) and behindOf(n, w) > 0

  pure def queueList(
    st0: int, i0: int, t0: int,
    st1: int, i1: int, t1: int,
    st2: int, i2: int, t2: int
  ): List[Queued] = {
    val q0 = st0 == ST_QUEUED
    val q1 = st1 == ST_QUEUED
    val q2 = st2 == ST_QUEUED
    val e0 = { id: i0, delay: t0, seq: 0 }
    val e1 = { id: i1, delay: t1, seq: 1 }
    val e2 = { id: i2, delay: t2, seq: 2 }
    if (q0) (
      if (q1) (if (q2) [e0, e1, e2] else [e0, e1])
      else (if (q2) [e0, e2] else [e0])
    ) else (
      if (q1) (if (q2) [e1, e2] else [e1])
      else (if (q2) [e2] else List())
    )
  }

  pure def firedList(len: int, r0: Ran, r1: Ran, r2: Ran): List[Ran] =
    if (len == 0) List()
    else if (len == 1) [r0]
    else if (len == 2) [r0, r1]
    else [r0, r1, r2]

  // In the wheel, in the order the turns took them in (derived for `run` tests).
  val pending: List[Task] = {
    val p0 = s0 == ST_PENDING
    val p1 = s1 == ST_PENDING
    val p2 = s2 == ST_PENDING
    val t0 = { id: id0, deadline: time0, seq: 0 }
    val t1 = { id: id1, deadline: time1, seq: 1 }
    val t2 = { id: id2, deadline: time2, seq: 2 }
    if (p0) (
      if (p1) (if (p2) [t0, t1, t2] else [t0, t1])
      else (if (p2) [t0, t2] else [t0])
    ) else (
      if (p1) (if (p2) [t1, t2] else [t1])
      else (if (p2) [t2] else List())
    )
  }

  // One `next_tick` that advances: runs the tasks of the bucket `wheel`, in
  // the order they went into it (`WheelState::advance_bucket`).
  pure def advance(w: Wheel, i0: int, d0: int, i1: int, d1: int, i2: int, d2: int): Wheel = {
    val due0 = w.p0 and d0 == w.wheel
    val due1 = w.p1 and d1 == w.wheel
    val due2 = w.p2 and d2 == w.wheel
    val r0 = { id: i0, deadline: d0, seq: 0, at: w.wheel }
    val r1 = { id: i1, deadline: d1, seq: 1, at: w.wheel }
    val r2 = { id: i2, deadline: d2, seq: 2, at: w.wheel }
    val n0 = w.fLen
    val n1 = if (due0) n0 + 1 else n0
    val n2 = if (due1) n1 + 1 else n1
    val n3 = if (due2) n2 + 1 else n2
    {
      wheel: w.wheel + 1,
      p0: w.p0 and not(due0),
      p1: w.p1 and not(due1),
      p2: w.p2 and not(due2),
      fLen: n3,
      f0: if (due0 and n0 == 0) r0 else if (due1 and n1 == 0) r1 else if (due2 and n2 == 0) r2 else w.f0,
      f1: if (due0 and n0 == 1) r0 else if (due1 and n1 == 1) r1 else if (due2 and n2 == 1) r2 else w.f1,
      f2: if (due0 and n0 == 2) r0 else if (due1 and n1 == 2) r1 else if (due2 and n2 == 2) r2 else w.f2,
    }
  }

  pure def stepOnce(
    w: Wheel,
    hasQ: bool,
    i: int,
    ticks: int,
    i0: int, d0: int,
    i1: int, d1: int,
    i2: int, d2: int
  ): Wheel =
    if (i < ticks and (hasQ or w.p0 or w.p1 or w.p2)) advance(w, i0, d0, i1, d1, i2, d2) else w

  // Steps `ticks` ticks, stopping once nothing is scheduled.
  pure def stepTicks(
    w: Wheel,
    hasQ: bool,
    ticks: int,
    i0: int, d0: int,
    i1: int, d1: int,
    i2: int, d2: int
  ): Wheel = {
    val w1 = stepOnce(w, hasQ, 0, ticks, i0, d0, i1, d1, i2, d2)
    val w2 = stepOnce(w1, hasQ, 1, ticks, i0, d0, i1, d1, i2, d2)
    val w3 = stepOnce(w2, hasQ, 2, ticks, i0, d0, i1, d1, i2, d2)
    stepOnce(w3, hasQ, 3, ticks, i0, d0, i1, d1, i2, d2)
  }

  pure def nextSlotState(st: int, stillPending: bool, closes: bool): int =
    if (st == ST_PENDING) (if (stillPending) ST_PENDING else ST_FIRED)
    else if (st == ST_QUEUED and closes) ST_PENDING
    else st

  pure def nextSlotTime(st: int, t: int, n: int, closes: bool): int =
    if (st == ST_QUEUED and closes) n + t else t

  pure def countState(st0: int, st1: int, st2: int, target: int): int =
    (if (st0 == target) 1 else 0)
      + (if (st1 == target) 1 else 0)
      + (if (st2 == target) 1 else 0)

  action initWith(b: int): bool = all {
    isBudget(b),
    budget' = b,
    now' = 0,
    wheel' = 0,
    queue' = List(),
    fired' = List(),
    s0' = ST_NONE,
    id0' = 0,
    time0' = 0,
    s1' = ST_NONE,
    id1' = 0,
    time1' = 0,
    s2' = ST_NONE,
    id2' = 0,
    time2' = 0,
    fLen' = 0,
    f0' = EMPTY_RAN,
    f1' = EMPTY_RAN,
    f2' = EMPTY_RAN,
    scheduled' = 0,
    stepped' = 0,
    catchingUp' = false,
    lastAction' = ACT_INIT,
  }

  action init = {
    nondet b = Budgets.oneOf()
    initWith(b)
  }

  action schedule(id: int, delay: int): bool = {
    val s0After = if (scheduled == 0) ST_QUEUED else s0
    val id0After = if (scheduled == 0) id else id0
    val time0After = if (scheduled == 0) delay else time0
    val s1After = if (scheduled == 1) ST_QUEUED else s1
    val id1After = if (scheduled == 1) id else id1
    val time1After = if (scheduled == 1) delay else time1
    val s2After = if (scheduled == 2) ST_QUEUED else s2
    val id2After = if (scheduled == 2) id else id2
    val time2After = if (scheduled == 2) delay else time2
    all {
      not(isUsed(s0, id0, s1, id1, s2, id2, id)),
      delay > 0,
      budget' = budget,
      now' = now,
      wheel' = wheel,
      queue' = queueList(s0After, id0After, time0After, s1After, id1After, time1After, s2After, id2After, time2After),
      fired' = fired,
      s0' = s0After,
      id0' = id0After,
      time0' = time0After,
      s1' = s1After,
      id1' = id1After,
      time1' = time1After,
      s2' = s2After,
      id2' = id2After,
      time2' = time2After,
      fLen' = fLen,
      f0' = f0,
      f1' = f1,
      f2' = f2,
      scheduled' = scheduled + 1,
      stepped' = stepped,
      catchingUp' = catchingSlots(budget, s0After, s1After, s2After, now, wheel),
      lastAction' = ACT_SCHEDULE,
    }
  }

  action elapse(ticks: int): bool = all {
    ticks > 0,
    now + ticks <= MaxNow,
    budget' = budget,
    now' = now + ticks,
    wheel' = wheel,
    queue' = queue,
    fired' = fired,
    s0' = s0,
    id0' = id0,
    time0' = time0,
    s1' = s1,
    id1' = id1,
    time1' = time1,
    s2' = s2,
    id2' = id2,
    time2' = time2,
    fLen' = fLen,
    f0' = f0,
    f1' = f1,
    f2' = f2,
    scheduled' = scheduled,
    stepped' = stepped,
    catchingUp' = catchingSlots(budget, s0, s1, s2, now + ticks, wheel),
    lastAction' = ACT_ELAPSE,
  }

  // One turn under budget `b`. With nothing scheduled the turn does nothing.
  // An empty wheel first moves to the clock in one step
  // (`skip_idle_ticks`). That step also passes over whole turns of the wheel in
  // which no task is due (`idle_ticks`), but no delay here is as long as a
  // turn. The turn steps the ticks `turnTicks` plans and,
  // unless ticks remain, takes the queue in without stepping another tick
  // (`take_in_queue` with a budget, the step that sleeps without one). The
  // clock does not move during a turn, so both close the same way here.
  action turn(b: int, label: int): bool = {
    val hasQ = hasQueuedSlots(s0, s1, s2)
    val hasP = hasPendingSlots(s0, s1, s2)
    val isScheduled = hasQ or hasP
    val start = if (isScheduled and not(hasP) and wheel < now + 1) now + 1 else wheel
    val behind = behindOf(now, start)
    val initWheel = {
      wheel: start,
      p0: s0 == ST_PENDING,
      p1: s1 == ST_PENDING,
      p2: s2 == ST_PENDING,
      fLen: fLen,
      f0: f0,
      f1: f1,
      f2: f2,
    }
    val ticks = turnTicks(b, behind)
    val ran = if (ticks == 0) initWheel else stepTicks(initWheel, hasQ, ticks, id0, time0, id1, time1, id2, time2)
    val closes = isScheduled and not(turnMore(b, behind)) and (hasQ or ran.p0 or ran.p1 or ran.p2)
    val s0After = nextSlotState(s0, ran.p0, closes)
    val s1After = nextSlotState(s1, ran.p1, closes)
    val s2After = nextSlotState(s2, ran.p2, closes)
    val time0After = nextSlotTime(s0, time0, now, closes)
    val time1After = nextSlotTime(s1, time1, now, closes)
    val time2After = nextSlotTime(s2, time2, now, closes)
    all {
      budget' = budget,
      now' = now,
      wheel' = ran.wheel,
      queue' = if (closes) List() else queue,
      fired' = firedList(ran.fLen, ran.f0, ran.f1, ran.f2),
      s0' = s0After,
      id0' = id0,
      time0' = time0After,
      s1' = s1After,
      id1' = id1,
      time1' = time1After,
      s2' = s2After,
      id2' = id2,
      time2' = time2After,
      fLen' = ran.fLen,
      f0' = ran.f0,
      f1' = ran.f1,
      f2' = ran.f2,
      scheduled' = scheduled,
      stepped' = ran.wheel - start,
      catchingUp' = catchingSlots(budget, s0After, s1After, s2After, now, ran.wheel),
      lastAction' = label,
    }
  }

  // `run_one` and a `drive_async` turn: bounded by the budget.
  action drive = turn(budget, ACT_DRIVE)

  // `run_until_idle` and `terminate_and_run`: every due task, whatever the
  // budget.
  action runUntilIdle = turn(0, ACT_RUN_UNTIL_IDLE)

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
      turn(if (idle) 0 else budget, if (idle) ACT_RUN_UNTIL_IDLE else ACT_DRIVE),
    }
  }

  pure def before(a: Ran, c: Ran): bool = a.deadline < c.deadline or (a.deadline == c.deadline and a.seq < c.seq)
  pure def ranAtDeadline(r: Ran, n: int): bool = r.at == r.deadline and r.at <= n

  // A budgeted turn steps at most the budget.
  val withinBudget = (lastAction == ACT_DRIVE and budget != 0) implies stepped <= budget
  // A task runs at the tick it is due, never before the clock reaches it.
  val firesAtItsDeadline =
    fLen == 0
      or (ranAtDeadline(f0, now)
        and (fLen < 2 or (ranAtDeadline(f1, now) and (fLen < 3 or ranAtDeadline(f2, now)))))
  // Tasks run in the order of their deadlines, and in the order they were
  // scheduled when they share one. The order is strict, so no task runs
  // twice.
  val firesOnceInDeadlineOrder =
    fLen < 2 or (before(f0, f1) and (fLen < 3 or before(f1, f2)))
  // Every scheduled task is queued, in the wheel, or fired.
  val nothingLost =
    countState(s0, s1, s2, ST_QUEUED) + countState(s0, s1, s2, ST_PENDING) + fLen == scheduled
  // A turn that reports nothing left behind leaves no due task in the wheel.
  val caughtUpLeavesNoDueTask =
    ((lastAction == ACT_DRIVE or lastAction == ACT_RUN_UNTIL_IDLE) and not(catchingUp))
      implies (
        (s0 != ST_PENDING or time0 > now)
          and (s1 != ST_PENDING or time1 > now)
          and (s2 != ST_PENDING or time2 > now)
      )
  // Only a budgeted turn leaves work behind; `run_until_idle` never does.
  val onlyBudgetedTurnsStop = (budget == 0 or lastAction == ACT_RUN_UNTIL_IDLE) implies not(catchingUp)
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
