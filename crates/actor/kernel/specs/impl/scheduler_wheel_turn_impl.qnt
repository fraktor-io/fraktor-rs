// SPDX-License-Identifier: Apache-2.0
// spec-kind: impl
// spec-version: 0.2.0
//
// Two threads that step a wheel which no thread of its own moves, while the tasks of
// a step run outside the lock of the wheel (#3067).
//
// Pekko's timer thread runs the tasks of a tick before it steps on, and a drive of the
// test kit's scheduler runs one due task after the other. So the step that takes tasks
// out of the wheel has the turn (`WheelTurn`) until they have run. A step on another
// thread is turned away meanwhile: it changes nothing and does not wait. The step that
// has the turn then answers that it advanced, so its driver looks at the wheel again.
//
// A call on a wheel moved by hand reads the clock and files its task later. Once the
// wheel has passed the due tick, the task is overdue. A step runs the overdue tasks of
// the earliest due tick, before it looks at a bucket. Between two such steps the driver
// fires the deadlines of the executor's table that are due earlier than the next one.
//
// Time is counted in ticks. `wheel` is the next tick that the wheel steps. A step reads
// the clock and takes the lock at once here; the time in between is in
// scheduler_clock_read_impl.qnt. A step inside a task of the same thread has the turn
// already. Only one that counts a tick without a task is modelled (`driveInside`): it
// moves the wheel away from the tasks that the step outside has taken.
//
// A step unwinds when the report of a failed task panics (`unwind`). The tasks after it go
// back to the wheel with their due tick, before those filed for the same tick meanwhile.
//
// `init` is any state that keeps the invariant, so `quint verify` proves it by
// induction in one step, for walks of any length. A replay starts at `start`, with a
// wheel that has caught up with the clock at time 0.
//
// | spec | Rust |
// |---|---|
// | `take` | `next_tick` up to its first task, or to its end when it has none or is turned away |
// | `finish` | the end of a task, and `next_tick` up to the next one or to its end |
// | `driveInside` | `next_tick` that the running task calls, for a tick without a task |
// | `unwind` | a panic of `report_failure_with_cause`, and `TakenTasks::drop` |
// | `call`, `fileCall` | `schedule_once` up to its clock read, and the rest of it |
// | `book` | `schedule_at` for the time now: no bucket takes the task, and a step that sleeps runs it |
// | `turn` | `WheelState::turn` and the tasks in `TakenTasks` |
// | `answers` | the `TickOutcome` of the last `next_tick` of each thread |
//
// Rust-specific transitions (docs/guides/testing-and-verification.md 4.1): the in-flight
// states are a task that runs, with those after it in `TakenTasks`, and a call between
// `call` and `fileCall`. The drop of `TakenTasks` in a step that unwinds is `unwind`.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: actor/src/main/scala/org/apache/pekko/actor/LightArrayRevolverScheduler.scala:267, actor/src/main/scala/org/apache/pekko/actor/LightArrayRevolverScheduler.scala:285-305, actor/src/main/scala/org/apache/pekko/actor/LightArrayRevolverScheduler.scala:331-369, testkit/src/main/scala/org/apache/pekko/testkit/ExplicitlyTriggeredScheduler.scala:68-134
// spec: actor-tests/src/test/scala/org/apache/pekko/actor/SchedulerSpec.scala:129-155
// Differences: `turn` has no counterpart, because one thread steps each wheel of Pekko
// (docs/pekko-differences/1513-no-wait-signal-scheduler.yaml).
module scheduler_wheel_turn_impl {
  import scheduler_wheel_turn_rules as contract from "../boundary/scheduler_wheel_turn_boundary"

  // fraktor-added: two threads that drive the wheel.
  pure val THREADS = Set(1, 2)

  // fraktor-added: delays in ticks.
  pure val DELAYS = Set(1, 2)

  // fraktor-added: bound of the tasks in one run of the model.
  pure val MAX_TASKS = 3

  // fraktor-added: bound of the clock in one run of the model.
  pure val MAX_NOW = 5

  // fraktor-added: the last place that a filing gives out. There is at most one filing for each task.
  pure val MAX_PLACE = 12

  // fraktor-added: where a task is. `Delayed` and `Booked` are queued; `place` is the order of filing.
  type Task =
    | Unscheduled
    | Delayed(int)
    | Booked
    | Waits({ due: int, place: int })
    | Taken({ due: int, place: int })
    | Ran

  // fraktor-added: a scheduling call between its clock read and the wheel lock.
  type Call = NoCall | Holds(int)

  // fraktor-added: what a step told its driver.
  type Answer = NoAnswer | Advanced | Sleeps

  // fraktor-added: the step that has the turn: its thread, the task that runs, what the step answers in the end, and
  // whether another step was turned away. The other tasks that are `Taken` come after the one that runs.
  type Holder = { thread: int, runs: int, sleeps: bool, turnedAway: bool }

  // fraktor-added: whether a step has the turn.
  type Turn = Free | HeldBy(Holder)

  // fraktor-added: one record.
  type State = {
    now: int,
    wheel: int,
    scheduled: int,
    filings: int,
    tasks: int -> Task,
    calls: int -> Call,
    turn: Turn,
    answers: int -> Answer,
    ran: Set[int],
    told: contract::Contract,
  }

  // fraktor-added: the state that `anywhere` chooses for a scheduled task, without the numbers that belong to it.
  type Stage = IsDelayed | IsBooked | IsWaiting | IsTaken | HasRun

  // fraktor-added: what `anywhere` chooses.
  type Choice = {
    clock: int,
    position: int,
    count: int,
    filings: int,
    stage: int -> Stage,
    delay: int -> int,
    due: int -> int,
    place: int -> int,
    holds: Set[int],
    readAt: int -> int,
    batchDue: int,
    holder: Holder,
  }

  // fraktor-added: the one state variable.
  var state: State

  // fraktor-added: a wheel that has caught up with the clock at time 0.
  pure val initial: State = {
    now: 0,
    wheel: 1,
    scheduled: 0,
    filings: 1,
    tasks: 1.to(MAX_TASKS).mapBy(_ => Unscheduled),
    calls: 1.to(MAX_TASKS).mapBy(_ => NoCall),
    turn: Free,
    answers: THREADS.mapBy(_ => NoAnswer),
    ran: Set(),
    told: contract::initial,
  }

  // fraktor-added: the later of two ticks.
  pure def maxOf(a: int, b: int): int = if (a > b) a else b

  // fraktor-added: the due tick of a task. One that is booked is due now.
  pure def dueOf(s: State, id: int): int =
    match s.tasks.get(id) {
      | Waits(w) => w.due
      | Taken(w) => w.due
      | Booked => s.now
      | _ => 0
    }

  // fraktor-added: the order of filing of a task in the wheel. The queue keeps the order of the calls, and its places
  // come before those of a filing.
  pure def placeOf(s: State, id: int): int =
    match s.tasks.get(id) {
      | Waits(w) => w.place
      | Taken(w) => w.place
      | _ => id
    }

  // fraktor-added: the tasks in the wheel.
  pure def waiting(s: State): Set[int] =
    1.to(MAX_TASKS).filter(id => match s.tasks.get(id) {
      | Waits(_) => true
      | _ => false
    })

  // fraktor-added: the tasks that the step with the turn took and that have not ended.
  pure def taken(s: State): Set[int] =
    1.to(MAX_TASKS).filter(id => match s.tasks.get(id) {
      | Taken(_) => true
      | _ => false
    })

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f testkit/src/main/scala/org/apache/pekko/testkit/ExplicitlyTriggeredScheduler.scala:90
  pure def precedes(s: State, id: int, other: int, byDue: bool): bool =
    if (byDue and dueOf(s, id) != dueOf(s, other)) dueOf(s, id) < dueOf(s, other)
    else if (placeOf(s, id) != placeOf(s, other)) placeOf(s, id) < placeOf(s, other)
    else id < other

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f testkit/src/main/scala/org/apache/pekko/testkit/ExplicitlyTriggeredScheduler.scala:90
  pure def firstOf(s: State, ids: Set[int], byDue: bool): int =
    1.to(MAX_TASKS).fold(0, (first, id) =>
      if (ids.contains(id) and ids.forall(other => other == id or precedes(s, id, other, byDue))) id else first)

  // fraktor-added: the queued tasks up to number `last`, but none that is booked.
  pure def delayed(s: State, last: int): Set[int] =
    1.to(MAX_TASKS).filter(id => id <= last and (match s.tasks.get(id) {
      | Delayed(_) => true
      | _ => false
    }))

  // fraktor-added: a task after `SchedulerInner::file_queue` at the time `at`, which files those up to number `last`.
  pure def filedTask(s: State, at: int, last: int, id: int): Task =
    match s.tasks.get(id) {
      | Delayed(delay) =>
        if (id <= last) Waits({ due: at + delay, place: s.filings * MAX_TASKS + id }) else Delayed(delay)
      | _ => s.tasks.get(id)
    }

  // fraktor-added: the number of filings after one that files the tasks up to number `last`.
  pure def filingsAfter(s: State, last: int): int = if (delayed(s, last) != Set()) s.filings + 1 else s.filings

  // fraktor-added: `SchedulerInner::file_queue` at the time `at`: files the tasks up to number `last`, but none that is
  // booked. An empty wheel first passes over the ticks up to `at`.
  pure def filed(s: State, at: int, last: int): State = {
    val booked = 1.to(MAX_TASKS).exists(id => id <= last and s.tasks.get(id) == Booked)
    {
      ...s,
      wheel:
        if (waiting(s) == Set() and (delayed(s, last) != Set() or booked)) maxOf(s.wheel, at + 1) else s.wheel,
      filings: filingsAfter(s, last),
      tasks: 1.to(MAX_TASKS).mapBy(id => filedTask(s, at, last, id)),
    }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/LightArrayRevolverScheduler.scala:344-355
  pure def toldBegin(s: State, id: int, others: Set[int]): contract::Contract =
    contract::begins(s.told, dueOf(s, id), others.map(other => dueOf(s, other)))

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f testkit/src/main/scala/org/apache/pekko/testkit/ExplicitlyTriggeredScheduler.scala:84-91
  pure def ofEarliestTick(s: State, overdue: Set[int]): Set[int] =
    overdue.filter(id => overdue.forall(other => dueOf(s, id) <= dueOf(s, other)))

  // fraktor-added: for a negative control, the overdue tasks of the tick that was filed first.
  pure def ofTickFiledFirst(s: State, overdue: Set[int]): Set[int] = {
    val first = firstOf(s, overdue, false)
    overdue.filter(id => dueOf(s, id) == dueOf(s, first))
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/LightArrayRevolverScheduler.scala:331-363
  pure def takes(s: State, t: int, which: Set[int] => Set[int]): State = {
    val overdue = waiting(s).filter(id => dueOf(s, id) < s.wheel)
    val sleeps = overdue == Set() and s.wheel > s.now
    val due =
      if (sleeps) 1.to(MAX_TASKS).filter(id => s.tasks.get(id) == Booked)
      else if (overdue != Set()) which(overdue)
      else waiting(s).filter(id => dueOf(s, id) == s.wheel)
    val first = firstOf(s, due, true)
    {
      ...s,
      wheel: if (sleeps or overdue != Set()) s.wheel else s.wheel + 1,
      filings: if (sleeps) filingsAfter(s, MAX_TASKS) else s.filings,
      tasks: 1.to(MAX_TASKS).mapBy(id =>
        if (due.contains(id)) Taken({ due: dueOf(s, id), place: placeOf(s, id) })
        else if (sleeps) filedTask(s, s.now, MAX_TASKS, id)
        else s.tasks.get(id)),
      turn: if (due == Set()) Free else HeldBy({ thread: t, runs: first, sleeps: sleeps, turnedAway: false }),
      answers: s.answers.setBy(t, old => if (due != Set()) old else if (sleeps) Sleeps else Advanced),
      told: if (due == Set()) contract::answers(s.told, sleeps) else toldBegin(s, first, due.union(waiting(s))),
    }
  }

  // fraktor-added: the task that runs has ended. `goesOn`: the step answers for a drive that it turned away.
  pure def finished(s: State, h: Holder, goesOn: bool): State = {
    val after = {
      ...s,
      tasks: 1.to(MAX_TASKS).mapBy(id => if (id == h.runs) Ran else s.tasks.get(id)),
      ran: s.ran.union(Set(h.runs)),
      told: contract::ends(s.told),
    }
    val left = taken(after)
    val following = firstOf(after, left, true)
    val sleeps = h.sleeps and not(goesOn and h.turnedAway)
    {
      ...after,
      turn: if (left != Set()) HeldBy({ ...h, runs: following }) else Free,
      answers: s.answers.setBy(h.thread, old => if (left != Set()) old else if (sleeps) Sleeps else Advanced),
      told: if (left != Set()) toldBegin(after, following, left) else contract::answers(after.told, sleeps),
    }
  }

  // fraktor-added: the step unwinds in the task that runs, and `dueAgain` gives the due tick of each task after it.
  pure def unwound(s: State, h: Holder, dueAgain: int => int): State = {
    ...s,
    turn: Free,
    ran: s.ran.union(Set(h.runs)),
    tasks: 1.to(MAX_TASKS).mapBy(id => match s.tasks.get(id) {
      | Taken(w) => if (id == h.runs) Ran else Waits({ due: dueAgain(w.due), place: w.place })
      | _ => s.tasks.get(id)
    }),
    told: contract::unwinds(s.told),
  }

  // fraktor-added: a call queues a task and reads the clock.
  pure def pushed(s: State, task: Task): State =
    { ...s, scheduled: s.scheduled + 1, tasks: s.tasks.set(s.scheduled + 1, task) }

  // fraktor-added: whether thread `t` is not inside a step.
  pure def isIdle(s: State, t: int): bool =
    match s.turn {
      | Free => true
      | HeldBy(h) => h.thread != t
    }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/LightArrayRevolverScheduler.scala:267
  pure def oneContextRunsIn(s: State): bool =
    match s.turn {
      | Free => taken(s) == Set() and not(s.told.running)
      | HeldBy(h) => and {
          taken(s).contains(h.runs),
          s.told.running,
          h.turnedAway == s.told.turnedAway,
        }
    }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/LightArrayRevolverScheduler.scala:344-363
  pure def aStepRunsOneTickIn(s: State): bool =
    taken(s).forall(id => taken(s).forall(other => dueOf(s, id) == dueOf(s, other)))

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/LightArrayRevolverScheduler.scala:333-338
  pure def wheelFollowsClockIn(s: State): bool = s.wheel <= s.now + 1

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f testkit/src/main/scala/org/apache/pekko/testkit/ExplicitlyTriggeredScheduler.scala:84-91
  pure def anOverdueTaskHasComeDueIn(s: State): bool =
    waiting(s).forall(id => dueOf(s, id) < s.wheel implies dueOf(s, id) <= s.now)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/LightArrayRevolverScheduler.scala:344-355
  pure def eachTaskRunsOnceIn(s: State): bool = and {
    s.ran.forall(id => id.in(1.to(MAX_TASKS))),
    1.to(MAX_TASKS).forall(id => s.ran.contains(id) == (s.tasks.get(id) == Ran)),
  }

  // fraktor-added: the ranges that `anywhere` chooses from. A task has a state of its own once it is scheduled, and
  // each filing gave a place to a task that is not queued any more.
  pure def inRange(s: State): bool = and {
    s.now.in(0.to(MAX_NOW)),
    s.wheel >= 1,
    s.scheduled.in(0.to(MAX_TASKS)),
    s.filings.in(1.to(MAX_TASKS + 1)),
    s.filings - 1 <= 1.to(MAX_TASKS).fold(0, (count, id) => match s.tasks.get(id) {
      | Waits(_) => count + 1
      | Taken(_) => count + 1
      | Ran => count + 1
      | _ => count
    }),
    1.to(MAX_TASKS).forall(id => (id > s.scheduled) == (s.tasks.get(id) == Unscheduled)),
    1.to(MAX_TASKS).forall(id => match s.calls.get(id) {
      | Holds(at) => id <= s.scheduled and at.in(0.to(s.now))
      | NoCall => true
    }),
    1.to(MAX_TASKS).forall(id => match s.tasks.get(id) {
      | Delayed(_) => s.calls.get(id) != NoCall
      | Waits(w) => w.due.in(0.to(s.now + 2)) and w.place.in(1.to(MAX_PLACE))
      | Taken(w) => w.due.in(0.to(s.now)) and w.place.in(1.to(MAX_PLACE))
      | _ => true
    }),
  }

  // fraktor-added: all that holds in every state beside the contract, so that a single step from any such state keeps
  // both. `composed` chooses only states that keep the contract.
  pure def inductive(s: State): bool = and {
    inRange(s),
    oneContextRunsIn(s),
    aStepRunsOneTickIn(s),
    wheelFollowsClockIn(s),
    anOverdueTaskHasComeDueIn(s),
    eachTaskRunsOnceIn(s),
  }

  // fraktor-added: the state of a choice. No action depends on `answers`.
  pure def composed(c: Choice): State = {
    val ids = 1.to(MAX_TASKS)
    val steps = ids.exists(id => id <= c.count and c.stage.get(id) == IsTaken)
    {
      now: c.clock,
      wheel: c.position,
      scheduled: c.count,
      filings: c.filings,
      tasks: ids.mapBy(id =>
        if (id > c.count) Unscheduled
        else if (c.stage.get(id) == IsDelayed) Delayed(c.delay.get(id))
        else if (c.stage.get(id) == IsBooked) Booked
        else if (c.stage.get(id) == IsWaiting) Waits({ due: c.due.get(id), place: c.place.get(id) })
        else if (c.stage.get(id) == IsTaken) Taken({ due: c.batchDue, place: c.place.get(id) })
        else Ran),
      calls: ids.mapBy(id =>
        if (id <= c.count and (c.stage.get(id) == IsDelayed or c.holds.contains(id))) Holds(c.readAt.get(id))
        else NoCall),
      turn: if (steps) HeldBy(c.holder) else Free,
      answers: THREADS.mapBy(_ => NoAnswer),
      ran: ids.filter(id => id <= c.count and c.stage.get(id) == HasRun),
      told: {
        running: steps,
        turnedAway: steps and c.holder.turnedAway,
        overlapped: false,
        unordered: false,
        forgotten: false,
      },
    }
  }

  // fraktor-added: whether `walkToOverdue` has come to its end.
  pure def allOverdueIn(s: State): bool = s.wheel > 3 and s.calls.keys().forall(n => s.calls.get(n) == NoCall)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/LightArrayRevolverScheduler.scala:267
  action start: bool = state' = initial

  // fraktor-added: any state that keeps the invariant, reachable or not. The numbers are chosen without a bound, since
  // `inRange` bounds each one that the state holds. The clock must be in range before the other choices: the simulator
  // tries every value of a finite set until the rest holds, but an integer once. So a simulation gives this up at once
  // and walks from `start`.
  action anywhere: bool = {
    val ids = 1.to(MAX_TASKS)
    nondet clock = Int.oneOf()
    all {
      clock.in(0.to(MAX_NOW)),
      {
        nondet position = Int.oneOf()
        nondet count = Int.oneOf()
        nondet filings = Int.oneOf()
        nondet stage = ids.setOfMaps(Set(IsDelayed, IsBooked, IsWaiting, IsTaken, HasRun)).oneOf()
        nondet delay = ids.setOfMaps(DELAYS).oneOf()
        nondet due = ids.setOfMaps(Int).oneOf()
        nondet place = ids.setOfMaps(Int).oneOf()
        nondet holds = ids.powerset().oneOf()
        nondet readAt = ids.setOfMaps(Int).oneOf()
        nondet batchDue = Int.oneOf()
        nondet thread = THREADS.oneOf()
        nondet runs = ids.oneOf()
        nondet sleeps = Set(false, true).oneOf()
        nondet away = Set(false, true).oneOf()
        val s = composed({
          clock: clock,
          position: position,
          count: count,
          filings: filings,
          stage: stage,
          delay: delay,
          due: due,
          place: place,
          holds: holds,
          readAt: readAt,
          batchDue: batchDue,
          holder: { thread: thread, runs: runs, sleeps: sleeps, turnedAway: away },
        })
        all { inductive(s), state' = s }
      },
    }
  }

  // fraktor-added: the states that the induction starts from. A simulation walks from `start`.
  action init: bool = any { start, anywhere }

  // fraktor-added: the clock moves on.
  action elapse: bool = all { state.now < MAX_NOW, state' = { ...state, now: state.now + 1 } }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f testkit/src/main/scala/org/apache/pekko/testkit/ExplicitlyTriggeredScheduler.scala:110-117
  action call(delay: int): bool = all {
    state.scheduled < MAX_TASKS,
    state' = {
      ...pushed(state, Delayed(delay)),
      calls: state.calls.set(state.scheduled + 1, Holds(state.now)),
    },
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f testkit/src/main/scala/org/apache/pekko/testkit/ExplicitlyTriggeredScheduler.scala:114-117
  action fileCall(id: int): bool =
    match state.calls.get(id) {
      | Holds(at) => state' = { ...filed(state, at, id), calls: state.calls.set(id, NoCall) }
      | NoCall => all { false, state' = state }
    }

  // fraktor-added: a task for the time now, which a step that sleeps takes out of the queue and runs.
  action book: bool = all {
    state.scheduled < MAX_TASKS,
    state' = filed(pushed(state, Booked), state.now, state.scheduled + 1),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/LightArrayRevolverScheduler.scala:331-369
  action take(t: int): bool = all {
    isIdle(state, t),
    match state.turn {
      | Free => state' = takes(state, t, overdue => ofEarliestTick(state, overdue))
      | HeldBy(h) => state' = {
          ...state,
          turn: HeldBy({ ...h, turnedAway: true }),
          answers: state.answers.set(t, Sleeps),
          told: contract::turnsAway(state.told),
        }
    },
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/LightArrayRevolverScheduler.scala:344-363
  action finish: bool =
    match state.turn {
      | Free => all { false, state' = state }
      | HeldBy(h) => state' = finished(state, h, true)
    }

  // fraktor-added: the task that runs steps the wheel over a tick at which no task is due.
  action driveInside: bool = all {
    state.turn != Free,
    state.wheel <= state.now,
    waiting(state).forall(id => dueOf(state, id) > state.wheel),
    state' = { ...state, wheel: state.wheel + 1 },
  }

  // fraktor-added: the step ends in a panic, and gives the turn and the tasks after the running one back.
  action unwind: bool =
    match state.turn {
      | Free => all { false, state' = state }
      | HeldBy(h) => state' = unwound(state, h, due => due)
    }

  // fraktor-added: next-state relation of the model.
  action step: bool = {
    nondet t = THREADS.oneOf()
    nondet delay = DELAYS.oneOf()
    nondet id = 1.to(MAX_TASKS).oneOf()
    any { elapse, call(delay), fileCall(id), book, take(t), finish, driveInside, unwind }
  }

  // fraktor-added: negative control, a step runs the tasks of the next tick beside the step that has the turn (#3067).
  action bugStepsBeside(t: int): bool = {
    val beside = takes({ ...state, turn: Free }, t, overdue => ofEarliestTick(state, overdue))
    all {
      isIdle(state, t),
      state.turn != Free,
      match beside.turn {
        | Free => all { false, state' = state }
        | HeldBy(h) => state' = {
            ...beside,
            turn: state.turn,
            tasks: beside.tasks.set(h.runs, Ran),
            ran: beside.ran.union(Set(h.runs)),
            answers: beside.answers.set(t, Advanced),
            told: contract::ends(beside.told),
          }
      },
    }
  }

  // fraktor-added: negative control, a step that sleeps does not go on for the drive that it turned away.
  action bugForgets: bool =
    match state.turn {
      | Free => all { false, state' = state }
      | HeldBy(h) => all {
          h.turnedAway and h.sleeps and taken(state).size() == 1,
          state' = finished(state, h, false),
        }
    }

  // fraktor-added: negative control, a step runs the overdue tasks of the tick that was filed first.
  action bugRunsInFilingOrder(t: int): bool = {
    val broken = takes(state, t, overdue => ofTickFiledFirst(state, overdue))
    all {
      state.turn == Free,
      broken.turn != takes(state, t, overdue => ofEarliestTick(state, overdue)).turn,
      state' = broken,
    }
  }

  // fraktor-added: negative control, a step runs the overdue tasks of all ticks, so that no deadline in between comes
  // before the later ones.
  action bugRunsAllTicks(t: int): bool = {
    val broken = takes(state, t, overdue => overdue)
    all {
      state.turn == Free,
      broken.tasks != takes(state, t, overdue => ofEarliestTick(state, overdue)).tasks,
      state' = broken,
    }
  }

  // fraktor-added: negative control, the rest of a step that unwinds counts as due at the last tick, however far the
  // wheel has moved since the step took it.
  action bugRestoresAtTheLastTick: bool =
    match state.turn {
      | Free => all { false, state' = state }
      | HeldBy(h) => all {
          taken(state).size() > 1,
          state' = unwound(state, h, _ => state.wheel - 1),
        }
    }

  // fraktor-added: the walks of `bugStepsBeside`.
  action mutantStepStepsBeside: bool = {
    nondet t = THREADS.oneOf()
    nondet delay = DELAYS.oneOf()
    nondet id = 1.to(MAX_TASKS).oneOf()
    any { elapse, call(delay), fileCall(id), take(t), bugStepsBeside(t) }
  }

  // fraktor-added: the walks of `bugForgets`.
  action mutantStepForgets: bool = {
    nondet t = THREADS.oneOf()
    any { elapse, book, take(t), bugForgets }
  }

  // fraktor-added: the walks to several overdue tasks. All calls read the clock at the start, and they file once the
  // wheel has passed every task. Until then only ticks that are due are stepped, so that no step takes a
  // task out of the queue.
  action walkToOverdue(t: int, delay: int, id: int): bool = any {
    all { state.now == 0, call(delay) },
    all { state.scheduled == MAX_TASKS, state.now < 3, state.wheel > state.now, elapse },
    all { state.wheel <= state.now, state.wheel <= 3, take(t) },
    all { state.wheel > 3, fileCall(id) },
  }

  // fraktor-added: the walks of `bugRunsInFilingOrder`.
  action mutantStepRunsInFilingOrder: bool = {
    nondet t = THREADS.oneOf()
    nondet delay = DELAYS.oneOf()
    nondet id = 1.to(MAX_TASKS).oneOf()
    any { walkToOverdue(t, delay, id), all { allOverdueIn(state), bugRunsInFilingOrder(t) } }
  }

  // fraktor-added: the walks of `bugRunsAllTicks`.
  action mutantStepRunsAllTicks: bool = {
    nondet t = THREADS.oneOf()
    nondet delay = DELAYS.oneOf()
    nondet id = 1.to(MAX_TASKS).oneOf()
    any { walkToOverdue(t, delay, id), all { allOverdueIn(state), bugRunsAllTicks(t) }, finish }
  }

  // fraktor-added: the walks of `bugRestoresAtTheLastTick`. Two tasks of tick 1 are taken while the call of a task for
  // tick 2 is held. The wheel moves to tick 4 and the call files its task before the step unwinds.
  action mutantStepRestoresAtTheLastTick: bool = {
    nondet t = THREADS.oneOf()
    nondet delay = DELAYS.oneOf()
    nondet id = 1.to(MAX_TASKS).oneOf()
    val filedFirst = state.scheduled == MAX_TASKS and state.calls.get(1) == NoCall and state.calls.get(2) == NoCall
    any {
      all { state.now == 0, delay == (if (state.scheduled < 2) 1 else 2), call(delay) },
      all { state.scheduled == MAX_TASKS, id < MAX_TASKS, state.turn == Free, fileCall(id) },
      all { state.scheduled == MAX_TASKS, state.now < 3, elapse },
      all { filedFirst, state.now == 3, state.turn == Free, state.wheel == 1 or state.wheel == 4, take(t) },
      driveInside,
      all { state.wheel == 4, state.turn != Free, id == MAX_TASKS, fileCall(id) },
      all { state.wheel == 4, state.calls.get(MAX_TASKS) == NoCall, bugRestoresAtTheLastTick },
    }
  }

  // fraktor-added: tasks 1 and 2 of tick 1 are taken, and the wheel moves to tick 4 before the call of task 3 files.
  action untilTheRestIsOverdue: bool = start
    .then(call(1)).then(call(1)).then(call(2)).then(fileCall(1)).then(fileCall(2))
    .then(elapse).then(elapse).then(elapse)
    .then(take(1)).then(driveInside).then(driveInside).then(fileCall(3))

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/LightArrayRevolverScheduler.scala:267
  val oneContextRuns: bool = oneContextRunsIn(state)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/LightArrayRevolverScheduler.scala:344-363
  val aStepRunsOneTick: bool = aStepRunsOneTickIn(state)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/LightArrayRevolverScheduler.scala:333-338
  val wheelFollowsClock: bool = wheelFollowsClockIn(state)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f testkit/src/main/scala/org/apache/pekko/testkit/ExplicitlyTriggeredScheduler.scala:84-91
  val anOverdueTaskHasComeDue: bool = anOverdueTaskHasComeDueIn(state)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/LightArrayRevolverScheduler.scala:344-355
  val eachTaskRunsOnce: bool = eachTaskRunsOnceIn(state)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/LightArrayRevolverScheduler.scala:331-369
  val invariant: bool = and { contract::contractHolds(state.told), inductive(state) }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/LightArrayRevolverScheduler.scala:331-363
  run aStepIsTurnedAwayWhileATaskRunsTest = start
    .then(call(1)).then(fileCall(1)).then(call(2)).then(fileCall(2)).then(elapse).then(elapse)
    .then(take(1)).expect(state.told.running and state.wheel == 2 and invariant)
    .then(take(2)).expect(state.ran == Set() and state.wheel == 2 and state.answers.get(2) == Sleeps and invariant)
    .then(finish).expect(state.ran == Set(1) and state.answers.get(1) == Advanced and invariant)
    .then(take(1)).then(finish).expect(state.ran == Set(1, 2) and invariant)

  // fraktor-added: the induction starts from `initial` too, so it holds for every walk of a replay.
  run theStartIsAChoiceTest = start.expect(invariant and state == composed({
    clock: 0,
    position: 1,
    count: 0,
    filings: 1,
    stage: 1.to(MAX_TASKS).mapBy(_ => IsDelayed),
    delay: 1.to(MAX_TASKS).mapBy(_ => 1),
    due: 1.to(MAX_TASKS).mapBy(_ => 0),
    place: 1.to(MAX_TASKS).mapBy(_ => 1),
    holds: Set(),
    readAt: 1.to(MAX_TASKS).mapBy(_ => 0),
    batchDue: 0,
    holder: { thread: 1, runs: 1, sleeps: false, turnedAway: false },
  }))

  // fraktor-added: a step that sleeps goes on for the drive that it turned away.
  run aStepGoesOnForADriveThatItTurnedAwayTest = start
    .then(book).then(take(1)).then(elapse).then(take(2)).then(finish)
    .expect(state.answers.get(1) == Advanced and state.wheel == 1 and invariant)
    .then(take(1)).expect(state.wheel == 2 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/LightArrayRevolverScheduler.scala:333-338
  run aStepAloneSleepsTest = start
    .then(book).then(take(1)).then(finish).expect(state.answers.get(1) == Sleeps and state.ran == Set(1) and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f testkit/src/main/scala/org/apache/pekko/testkit/ExplicitlyTriggeredScheduler.scala:84-108
  run overdueTasksRunInTheOrderOfTheirTicksTest = start
    .then(call(2)).then(call(1)).then(elapse).then(take(2)).then(elapse).then(take(2))
    .then(fileCall(1)).then(fileCall(2)).expect(state.wheel == 3 and waiting(state) == Set(1, 2) and invariant)
    .then(take(1)).then(finish).expect(state.ran == Set(2) and state.turn == Free and state.wheel == 3 and invariant)
    .then(take(1)).then(finish).expect(state.ran == Set(2, 1) and state.wheel == 3 and invariant)

  // fraktor-added: the negative control overlaps two tasks.
  run bugStepsBesideTest = start
    .then(call(1)).then(fileCall(1)).then(call(2)).then(fileCall(2)).then(elapse).then(elapse)
    .then(take(1)).then(bugStepsBeside(2)).expect(state.ran == Set(2) and state.told.overlapped and not(invariant))

  // fraktor-added: the negative control leaves a due tick to nobody.
  run bugForgetsTest = start
    .then(book).then(take(1)).then(elapse).then(take(2)).then(bugForgets)
    .expect(state.answers.get(1) == Sleeps and state.told.forgotten and not(invariant))

  // fraktor-added: the negative control runs the later task first.
  run bugRunsInFilingOrderTest = start
    .then(call(2)).then(call(1)).then(elapse).then(take(2)).then(elapse).then(take(2))
    .then(fileCall(1)).then(fileCall(2)).then(bugRunsInFilingOrder(1))
    .expect(state.told.unordered and not(invariant)).then(finish).expect(state.ran == Set(1))

  // fraktor-added: the negative control runs the tasks of two ticks in one step.
  run bugRunsAllTicksTest = start
    .then(call(2)).then(call(1)).then(elapse).then(take(2)).then(elapse).then(take(2))
    .then(fileCall(1)).then(fileCall(2)).then(bugRunsAllTicks(1))
    .expect(not(aStepRunsOneTick) and contract::contractHolds(state.told) and not(invariant))
    .then(finish).expect(state.ran == Set(2) and state.turn != Free)

  // fraktor-added: the rest of a step that unwinds keeps its tick, so it goes before a task of a later one.
  run theRestOfAStepKeepsItsTickTest = untilTheRestIsOverdue
    .expect(state.wheel == 4 and taken(state) == Set(1, 2) and waiting(state) == Set(3) and invariant)
    .then(unwind).expect(state.turn == Free and state.ran == Set(1) and waiting(state) == Set(2, 3) and invariant)
    .then(take(2)).then(finish).expect(state.ran == Set(1, 2) and state.turn == Free and invariant)
    .then(take(2)).then(finish).expect(state.ran == Set(1, 2, 3) and invariant)

  // fraktor-added: a task that is filed for the tick of the rest goes after it, and an earlier one before it.
  run theRestOfAStepGoesBeforeLaterFilingsTest = start
    .then(call(1)).then(call(1)).then(fileCall(1)).then(call(1)).then(elapse).then(fileCall(2))
    .then(take(1)).then(fileCall(3)).then(unwind)
    .expect(dueOf(state, 2) == dueOf(state, 3) and firstOf(state, Set(2, 3), true) == 2 and invariant)

  // fraktor-added: a drive that was turned away leaves no mark on the step after one that unwound.
  run aStepThatUnwindsGivesTheTurnBackTest = start
    .then(book).then(take(1)).then(take(2)).then(unwind)
    .expect(state.turn == Free and not(state.told.turnedAway) and invariant)
    .then(take(2)).expect(state.answers.get(2) == Sleeps and invariant)

  // fraktor-added: the negative control runs the task of the later tick first.
  run bugRestoresAtTheLastTickTest = untilTheRestIsOverdue
    .then(bugRestoresAtTheLastTick).expect(dueOf(state, 2) == 3)
    .then(take(1)).then(finish).expect(state.ran == Set(1, 3))
}
