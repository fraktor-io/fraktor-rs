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
// already and is not modelled.
//
// | spec | Rust |
// |---|---|
// | `take` | `next_tick` up to its first task, or to its end when it has none or is turned away |
// | `finish` | the end of a task, and `next_tick` up to the next one or to its end |
// | `call`, `fileCall` | `schedule_once` up to its clock read, and the rest of it |
// | `book` | `schedule_at` for the time now: no bucket takes the task, and a step that sleeps runs it |
// | `turn` | `WheelState::turn` and the tasks in `TakenTasks` |
// | `answers` | the `TickOutcome` of the last `next_tick` of each thread |
//
// Rust-specific transitions (docs/guides/testing-and-verification.md 4.1): the in-flight
// states are a task that runs, with those after it in `TakenTasks`, and a call between
// `call` and `fileCall`. `TakenTasks` gives the turn back when it drops, so a step that
// unwinds does not keep it; the test `a_step_that_unwinds_does_not_keep_the_wheel` has
// that case.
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

  // fraktor-added: where a task is. `Delayed` and `Booked` are queued; `place` is the order of filing.
  type Task =
    | Unscheduled
    | Delayed(int)
    | Booked
    | Waits({ due: int, place: int })
    | Taken(int)
    | Ran

  // fraktor-added: a scheduling call between its clock read and the wheel lock.
  type Call = NoCall | Holds(int)

  // fraktor-added: what a step told its driver.
  type Answer = NoAnswer | Advanced | Sleeps

  // fraktor-added: the step that has the turn: its thread, the task that runs, the tasks after it, what the step
  // answers in the end, and whether another step was turned away.
  type Turn = Free | HeldBy({ thread: int, runs: int, left: List[int], sleeps: bool, turnedAway: bool })

  // fraktor-added: which overdue tasks a step takes: those of the earliest tick, or as a negative control does.
  type Overdue = EarliestTick | TickFiledFirst | AllTicks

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
    ran: List[int],
    told: contract::Contract,
  }

  // fraktor-added: the one state variable.
  var state: State

  // fraktor-added: a wheel that has caught up with the clock at time 0.
  pure val initial: State = {
    now: 0,
    wheel: 1,
    scheduled: 0,
    filings: 0,
    tasks: 1.to(MAX_TASKS).mapBy(_ => Unscheduled),
    calls: 1.to(MAX_TASKS).mapBy(_ => NoCall),
    turn: Free,
    answers: THREADS.mapBy(_ => NoAnswer),
    ran: [],
    told: contract::initial,
  }

  // fraktor-added: the later of two ticks.
  pure def maxOf(a: int, b: int): int = if (a > b) a else b

  // fraktor-added: the due tick of a task. One that is booked is due now.
  pure def dueOf(s: State, id: int): int =
    match s.tasks.get(id) {
      | Waits(w) => w.due
      | Taken(due) => due
      | Booked => s.now
      | _ => 0
    }

  // fraktor-added: the order of filing of a task in the wheel. The queue keeps the order of the calls.
  pure def placeOf(s: State, id: int): int =
    match s.tasks.get(id) {
      | Waits(w) => w.place
      | _ => id
    }

  // fraktor-added: the tasks in the wheel.
  pure def waiting(s: State): Set[int] =
    1.to(MAX_TASKS).filter(id => match s.tasks.get(id) {
      | Waits(_) => true
      | _ => false
    })

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f testkit/src/main/scala/org/apache/pekko/testkit/ExplicitlyTriggeredScheduler.scala:90
  pure def firstOf(s: State, ids: Set[int], byDue: bool): int =
    ids.fold(0, (first, id) =>
      if (first == 0) id
      else if (byDue and dueOf(s, id) != dueOf(s, first)) (if (dueOf(s, id) < dueOf(s, first)) id else first)
      else if (placeOf(s, id) < placeOf(s, first)) id
      else first)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/LightArrayRevolverScheduler.scala:344-363
  pure def inOrder(s: State, ids: Set[int]): List[int] =
    range(0, MAX_TASKS).foldl([], (sorted, _) => {
      val rest = ids.filter(id => not(sorted.indices().exists(i => sorted[i] == id)))
      if (rest == Set()) sorted else sorted.append(firstOf(s, rest, true))
    })

  // fraktor-added: `SchedulerInner::file_queue` at the time `at`: files the tasks up to number `last`, but none that is
  // booked. An empty wheel first passes over the ticks up to `at`.
  pure def filed(s: State, at: int, last: int): State = {
    val queued = 1.to(MAX_TASKS).filter(id => id <= last and (match s.tasks.get(id) {
      | Delayed(_) => true
      | Booked => true
      | _ => false
    }))
    {
      ...s,
      wheel: if (waiting(s) == Set() and queued != Set()) maxOf(s.wheel, at + 1) else s.wheel,
      filings: s.filings + 1,
      tasks: s.tasks.keys().mapBy(id => match s.tasks.get(id) {
        | Delayed(delay) =>
          if (id <= last) Waits({ due: at + delay, place: s.filings * (MAX_TASKS + 1) + id }) else Delayed(delay)
        | _ => s.tasks.get(id)
      }),
    }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/LightArrayRevolverScheduler.scala:344-355
  pure def beginsNext(s: State, id: int, others: Set[int]): State =
    { ...s, told: contract::begins(s.told, dueOf(s, id), others.map(other => dueOf(s, other))) }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/LightArrayRevolverScheduler.scala:331-363
  pure def takes(s: State, t: int, which: Overdue): State = {
    val overdue = waiting(s).filter(id => dueOf(s, id) < s.wheel)
    val sleeps = overdue == Set() and s.wheel > s.now
    val booked = 1.to(MAX_TASKS).filter(id => s.tasks.get(id) == Booked)
    val due =
      if (sleeps) booked
      else if (overdue != Set()) overdue.filter(id => match which {
        | EarliestTick => dueOf(s, id) == dueOf(s, firstOf(s, overdue, true))
        | TickFiledFirst => dueOf(s, id) == dueOf(s, firstOf(s, overdue, false))
        | AllTicks => true
      })
      else waiting(s).filter(id => dueOf(s, id) == s.wheel)
    val batch = inOrder(s, due)
    val intake = if (sleeps) filed(s, s.now, MAX_TASKS) else s
    val taken = {
      ...intake,
      wheel: if (sleeps or overdue != Set()) s.wheel else s.wheel + 1,
      tasks: intake.tasks.keys().mapBy(id =>
        if (due.contains(id)) Taken(dueOf(s, id)) else intake.tasks.get(id)),
    }
    if (due == Set()) {
      ...taken,
      answers: s.answers.set(t, if (sleeps) Sleeps else Advanced),
      told: contract::answers(s.told, sleeps),
    } else {
      ...beginsNext(taken, batch[0], due.union(waiting(s))),
      turn: HeldBy({ thread: t, runs: batch[0], left: batch.tail(), sleeps: sleeps, turnedAway: false }),
    }
  }

  // fraktor-added: the task that runs has ended. `goesOn`: the step answers for a drive that it turned away.
  pure def finished(s: State, goesOn: bool): State =
    match s.turn {
      | Free => s
      | HeldBy(h) => {
          val after = {
            ...s,
            tasks: s.tasks.set(h.runs, Ran),
            ran: s.ran.append(h.runs),
            told: contract::ends(s.told),
          }
          if (h.left.length() > 0) {
            ...beginsNext(after, h.left[0], h.left.indices().map(i => h.left[i])),
            turn: HeldBy({ ...h, runs: h.left[0], left: h.left.tail() }),
          } else {
            val sleeps = h.sleeps and not(goesOn and h.turnedAway)
            {
              ...after,
              turn: Free,
              answers: s.answers.set(h.thread, if (sleeps) Sleeps else Advanced),
              told: contract::answers(after.told, sleeps),
            }
          }
        }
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
  action init: bool = state' = initial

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
    state' = match state.turn {
      | Free => takes(state, t, EarliestTick)
      | HeldBy(h) => {
          ...state,
          turn: HeldBy({ ...h, turnedAway: true }),
          answers: state.answers.set(t, Sleeps),
          told: contract::turnsAway(state.told),
        }
    },
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/LightArrayRevolverScheduler.scala:344-363
  action finish: bool = all { state.turn != Free, state' = finished(state, true) }

  // fraktor-added: next-state relation of the model.
  action step: bool = {
    nondet t = THREADS.oneOf()
    nondet delay = DELAYS.oneOf()
    nondet id = 1.to(MAX_TASKS).oneOf()
    any { elapse, call(delay), fileCall(id), book, take(t), finish }
  }

  // fraktor-added: negative control, a step runs the tasks of the next tick beside the step that has the turn (#3067).
  action bugStepsBeside(t: int): bool = {
    val beside = takes({ ...state, turn: Free }, t, EarliestTick)
    val ended = finished(beside, true)
    all {
      isIdle(state, t),
      state.turn != Free,
      beside.turn != Free,
      state' = { ...ended, turn: state.turn },
    }
  }

  // fraktor-added: negative control, a step that sleeps does not go on for the drive that it turned away.
  action bugForgets: bool = all {
    match state.turn {
      | Free => false
      | HeldBy(h) => h.turnedAway and h.sleeps and h.left.length() == 0
    },
    state' = finished(state, false),
  }

  // fraktor-added: negative control, a step runs the overdue tasks of the tick that was filed first.
  action bugRunsInFilingOrder(t: int): bool = all {
    state.turn == Free,
    takes(state, t, TickFiledFirst).turn != takes(state, t, EarliestTick).turn,
    state' = takes(state, t, TickFiledFirst),
  }

  // fraktor-added: negative control, a step runs the overdue tasks of all ticks, so that no deadline in between comes
  // before the later ones.
  action bugRunsAllTicks(t: int): bool = all {
    state.turn == Free,
    takes(state, t, AllTicks).turn != takes(state, t, EarliestTick).turn,
    state' = takes(state, t, AllTicks),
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

  // fraktor-added: whether `walkToOverdue` has come to its end.
  val allOverdue: bool = state.wheel > 3 and state.calls.keys().forall(n => state.calls.get(n) == NoCall)

  // fraktor-added: the walks of `bugRunsInFilingOrder`.
  action mutantStepRunsInFilingOrder: bool = {
    nondet t = THREADS.oneOf()
    nondet delay = DELAYS.oneOf()
    nondet id = 1.to(MAX_TASKS).oneOf()
    any { walkToOverdue(t, delay, id), all { allOverdue, bugRunsInFilingOrder(t) } }
  }

  // fraktor-added: the walks of `bugRunsAllTicks`.
  action mutantStepRunsAllTicks: bool = {
    nondet t = THREADS.oneOf()
    nondet delay = DELAYS.oneOf()
    nondet id = 1.to(MAX_TASKS).oneOf()
    any { walkToOverdue(t, delay, id), all { allOverdue, bugRunsAllTicks(t) }, finish }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/LightArrayRevolverScheduler.scala:267
  val oneContextRuns: bool = {
    val taken = 1.to(MAX_TASKS).filter(id => match state.tasks.get(id) {
      | Taken(_) => true
      | _ => false
    })
    match state.turn {
      | Free => taken == Set() and not(state.told.running)
      | HeldBy(h) => and {
          taken.size() == h.left.length() + 1,
          taken.contains(h.runs),
          state.told.running,
          h.turnedAway == state.told.turnedAway,
        }
    }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/LightArrayRevolverScheduler.scala:344-363
  val aStepRunsOneTick: bool =
    match state.turn {
      | Free => true
      | HeldBy(h) => h.left.indices().forall(i => dueOf(state, h.left[i]) == dueOf(state, h.runs))
    }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/LightArrayRevolverScheduler.scala:333-338
  val wheelFollowsClock: bool = state.wheel <= state.now + 1

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f testkit/src/main/scala/org/apache/pekko/testkit/ExplicitlyTriggeredScheduler.scala:84-91
  val anOverdueTaskHasComeDue: bool =
    waiting(state).forall(id => dueOf(state, id) < state.wheel implies dueOf(state, id) <= state.now)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/LightArrayRevolverScheduler.scala:344-355
  val eachTaskRunsOnce: bool =
    state.ran.length() == 1.to(MAX_TASKS).filter(id => state.tasks.get(id) == Ran).size()

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/LightArrayRevolverScheduler.scala:331-369
  val invariant: bool = and {
    contract::contractHolds(state.told),
    oneContextRuns,
    aStepRunsOneTick,
    wheelFollowsClock,
    anOverdueTaskHasComeDue,
    eachTaskRunsOnce,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/LightArrayRevolverScheduler.scala:331-363
  run aStepIsTurnedAwayWhileATaskRunsTest = init
    .then(call(1)).then(fileCall(1)).then(call(2)).then(fileCall(2)).then(elapse).then(elapse)
    .then(take(1)).expect(state.told.running and state.wheel == 2 and invariant)
    .then(take(2)).expect(state.ran == [] and state.wheel == 2 and state.answers.get(2) == Sleeps and invariant)
    .then(finish).expect(state.ran == [1] and state.answers.get(1) == Advanced and invariant)
    .then(take(1)).then(finish).expect(state.ran == [1, 2] and invariant)

  // fraktor-added: a step that sleeps goes on for the drive that it turned away.
  run aStepGoesOnForADriveThatItTurnedAwayTest = init
    .then(book).then(take(1)).then(elapse).then(take(2)).then(finish)
    .expect(state.answers.get(1) == Advanced and state.wheel == 1 and invariant)
    .then(take(1)).expect(state.wheel == 2 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/LightArrayRevolverScheduler.scala:333-338
  run aStepAloneSleepsTest = init
    .then(book).then(take(1)).then(finish).expect(state.answers.get(1) == Sleeps and state.ran == [1] and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f testkit/src/main/scala/org/apache/pekko/testkit/ExplicitlyTriggeredScheduler.scala:84-108
  run overdueTasksRunInTheOrderOfTheirTicksTest = init
    .then(call(2)).then(call(1)).then(elapse).then(take(2)).then(elapse).then(take(2))
    .then(fileCall(1)).then(fileCall(2)).expect(state.wheel == 3 and waiting(state) == Set(1, 2) and invariant)
    .then(take(1)).then(finish).expect(state.ran == [2] and state.turn == Free and state.wheel == 3 and invariant)
    .then(take(1)).then(finish).expect(state.ran == [2, 1] and state.wheel == 3 and invariant)

  // fraktor-added: the negative control overlaps two tasks.
  run bugStepsBesideTest = init
    .then(call(1)).then(fileCall(1)).then(call(2)).then(fileCall(2)).then(elapse).then(elapse)
    .then(take(1)).then(bugStepsBeside(2)).expect(state.ran == [2] and state.told.overlapped and not(invariant))

  // fraktor-added: the negative control leaves a due tick to nobody.
  run bugForgetsTest = init
    .then(book).then(take(1)).then(elapse).then(take(2)).then(bugForgets)
    .expect(state.answers.get(1) == Sleeps and state.told.forgotten and not(invariant))

  // fraktor-added: the negative control runs the later task first.
  run bugRunsInFilingOrderTest = init
    .then(call(2)).then(call(1)).then(elapse).then(take(2)).then(elapse).then(take(2))
    .then(fileCall(1)).then(fileCall(2)).then(bugRunsInFilingOrder(1))
    .expect(state.told.unordered and not(invariant)).then(finish).then(take(1)).then(finish).expect(state.ran == [1, 2])

  // fraktor-added: the negative control runs the tasks of two ticks in one step.
  run bugRunsAllTicksTest = init
    .then(call(2)).then(call(1)).then(elapse).then(take(2)).then(elapse).then(take(2))
    .then(fileCall(1)).then(fileCall(2)).then(bugRunsAllTicks(1))
    .expect(not(aStepRunsOneTick) and contract::contractHolds(state.told) and not(invariant))
    .then(finish).expect(state.ran == [2] and state.turn != Free)
}
