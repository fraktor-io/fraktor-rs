// SPDX-License-Identifier: Apache-2.0
// spec-kind: impl
// spec-version: 0.2.0
//
// Two threads that use one scheduler, with the clock read and the change of the
// wheel as separate steps (#2276, #3020, #3044, #3067).
//
// `nextTick` reads the clock, and when it is to sleep it empties the queue. A task
// queued after the read is filed as well, and its delay counts from the time read.
// It runs on one timer thread, so no other thread moves the wheel between its clock
// read and its use of the time. A wheel that has a thread keeps to that: thread 1 is
// the thread, and a drive of the system on another thread leaves the wheel alone
// (`driveBeside`).
//
// A wheel that is moved by hand has no thread. It moves on every thread that drives
// the system, and a scheduling call moves an empty one. An installed clock is code
// from outside the scheduler and must not run under the scheduler's lock, so a
// thread reads the clock first and takes the lock later. A thread paused in between
// comes back with a stale time. When the wheel has moved meanwhile, a step reads the
// clock again (`timeOf`), so its time is never older than the last move, as in Pekko.
//
// Pekko's `schedule` only queues the task, and the timer thread looks at the queue
// before each sleep. So a delay starts within a tick of the call. A system that is
// driven by hand has no timer thread, and hours may pass before its next drive. There
// the call files the task itself, and the delay starts at the call, as in the
// scheduler of Pekko's test kit. A call leaves the task of a later call alone, and it
// does not read the clock again. The wheel may have passed the due tick by then. Such
// a task keeps its tick, and the next step runs it before it looks at a bucket, though
// the clock stands, as the next `timePasses` of the test kit does.
//
// Time is counted in ticks and the clock only stands on tick boundaries. `wheel` is
// the wheel's `total_tick`, the next tick it steps. Tasks are numbered in the order
// they are scheduled, so the tasks a call may file are those with a number up to its
// own. A pause between the push of a call and its read is left out: the delay then
// only starts later in the call. That the steps of two threads do not overlap is in
// scheduler_wheel_turn_impl.qnt; here a step ends before the next action.
//
// `init` is any state that keeps the invariant, so `quint verify` proves it by
// induction in one step, for walks of any length. A replay starts at `start`, with a
// wheel that has caught up with the clock at time 0.
//
// | spec | Rust |
// |---|---|
// | `readClock` | `next_tick` up to the wheel lock |
// | `lockStep` | what `next_tick` does under the wheel lock, after a second read when the wheel moved, and its tasks |
// | `driveBeside` | `LightArrayRevolverScheduler::fire_due_tasks` and `next_tick` on a wheel that has a thread |
// | `StepRead.wheel` | `WheelState::position` |
// | `byHand` | `SchedulerInner::moved_by_hand` |
// | `schedule` | `schedule_raw` on a wheel that a thread moves |
// | `call` | `schedule_raw` on a wheel moved by hand, up to the wheel lock |
// | `fileCall` | the closure `SchedulerInner::file_queue` runs under the wheel lock (`WheelState::file`) |
// | `queued` | `ScheduledTasks` |
// | `filed`, `slot` | the buckets of `WheelState`, and `pending_due` where `slot < wheel` |
// | `slept` | the duration in `TickOutcome::Sleep`, 0 for `Advanced` |
//
// Rust-specific transitions (docs/guides/testing-and-verification.md 4.1): the
// in-flight states are a thread between `readClock` and `lockStep` and one between
// `call` and `fileCall`. A step has no value whose drop matters here, and no callback
// runs under the wheel lock.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: actor/src/main/scala/org/apache/pekko/actor/LightArrayRevolverScheduler.scala:223-240, actor/src/main/scala/org/apache/pekko/actor/LightArrayRevolverScheduler.scala:267-305, actor/src/main/scala/org/apache/pekko/actor/LightArrayRevolverScheduler.scala:331-369, testkit/src/main/scala/org/apache/pekko/testkit/ExplicitlyTriggeredScheduler.scala:68-134
// spec: actor-tests/src/test/scala/org/apache/pekko/actor/SchedulerSpec.scala:129-155, actor-tests/src/test/scala/org/apache/pekko/actor/SchedulerSpec.scala:355-372
// Differences: the clock read of a wheel moved by hand is a step of its own, because several threads may
// drive a system without a timer thread (docs/pekko-differences/1513-no-wait-signal-scheduler.yaml).
module scheduler_clock_read_impl {
  import scheduler_clock_read_rules as contract from "../boundary/scheduler_clock_read_boundary"

  // fraktor-added: two threads, so that one can move the wheel while the other holds a time.
  pure val THREADS = Set(1, 2)

  // fraktor-added: delays in ticks.
  pure val DELAYS = Set(1, 2)

  // fraktor-added: how far the clock moves in one step, in ticks.
  pure val ADVANCES = Set(1, 2)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/LightArrayRevolverScheduler.scala:220
  pure val WHEEL_SIZE = 4

  // fraktor-added: bound of the tasks in one run of the model.
  pure val MAX_TASKS = 2

  // fraktor-added: bound of the clock in one run of the model.
  pure val MAX_NOW = 8

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/LightArrayRevolverScheduler.scala:267
  pure val DRIVER = 1

  // fraktor-added: what a thread holds between its clock read and the wheel lock: a step the tasks scheduled and
  // the place of the wheel by then, and a call its own task.
  type Reading = NoReading | StepRead({ at: int, seen: int, wheel: int }) | CallRead({ at: int, task: int })

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/LightArrayRevolverScheduler.scala:235-236
  type Entry = { id: int, delay: int, pushedAt: int }

  // fraktor-added: a task in the wheel. `slot` is the tick it is due at, `filedAt` the clock when it was filed, and
  // `from` the time its delay counts from: the read of a step, or the call for a task that a call files.
  type Filed = { id: int, delay: int, pushedAt: int, from: int, slot: int, filedAt: int }

  // fraktor-added: one record. `byHand`: no thread moves the wheel. `fired`: `(id, at)`, a task ran while the clock
  // stood at `at`. `early`: tasks that ran before their delay had passed. `intruded`: a drive changed the
  // wheel beside its thread.
  type State = {
    byHand: bool,
    now: int,
    wheel: int,
    readings: int -> Reading,
    scheduled: int,
    queued: Set[Entry],
    filed: Set[Filed],
    fired: Set[(int, int)],
    early: Set[int],
    slept: int,
    intruded: bool,
    told: contract::Contract,
  }

  // fraktor-added: the one state variable.
  var state: State

  // fraktor-added: a wheel that has caught up with the clock at time 0.
  pure def fresh(hand: bool): State = {
    byHand: hand,
    now: 0,
    wheel: 1,
    readings: THREADS.mapBy(_ => NoReading),
    scheduled: 0,
    queued: Set(),
    filed: Set(),
    fired: Set(),
    early: Set(),
    slept: 0,
    intruded: false,
    told: contract::fresh(1.to(MAX_TASKS)),
  }

  // fraktor-added: the later of two ticks.
  pure def maxOf(a: int, b: int): int = if (a > b) a else b

  // fraktor-added: the oldest time that a thread holds, or the time now.
  pure def oldest(s: State): int =
    THREADS.fold(s.now, (o, t) => match s.readings.get(t) {
      | NoReading => o
      | StepRead(r) => if (r.at < o) r.at else o
      | CallRead(r) => if (r.at < o) r.at else o
    })

  // fraktor-added: the time a step uses: the one it read, or that of a second read once the wheel has moved.
  pure def timeOf(s: State, t: int): int =
    match s.readings.get(t) {
      | StepRead(r) => if (r.wheel == s.wheel) r.at else s.now
      | CallRead(r) => r.at
      | NoReading => s.now
    }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/LightArrayRevolverScheduler.scala:299-302
  pure def nextVisit(slot: int, w: int): int =
    if (slot >= w) slot else slot + ((w - slot + WHEEL_SIZE - 1) / WHEEL_SIZE) * WHEEL_SIZE

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/LightArrayRevolverScheduler.scala:235-236
  pure def pushed(s: State, delay: int): State = {
    val id = s.scheduled + 1
    {
      ...s,
      scheduled: id,
      queued: s.queued.union(Set({ id: id, delay: delay, pushedAt: s.now })),
      slept: 0,
      told: contract::schedules(s.told, id, delay, oldest(s)),
    }
  }

  // fraktor-added: `SchedulerInner::file_queue` at the time `at`: files the tasks up to number `last`. `slotOf` gives
  // the tick of a task from its due tick and the wheel. An empty wheel first passes over the ticks up to `at`.
  pure def filedByCall(s: State, t: int, at: int, last: int, slotOf: (int, int) => int): State = {
    val taken = s.queued.filter(e => e.id <= last)
    val wheel = if (s.filed == Set() and taken != Set()) maxOf(s.wheel, at + 1) else s.wheel
    {
      ...s,
      queued: s.queued.exclude(taken),
      filed: s.filed.union(taken.map(e => {
        id: e.id,
        delay: e.delay,
        pushedAt: e.pushedAt,
        from: e.pushedAt,
        slot: slotOf(at + e.delay, wheel),
        filedAt: s.now,
      })),
      wheel: wheel,
      readings: s.readings.set(t, NoReading),
      slept: 0,
    }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/LightArrayRevolverScheduler.scala:331-363
  pure def stepped(s: State, at: int, last: int): State = {
    val overdue = s.filed.filter(f => f.slot < s.wheel)
    val sleeps = overdue == Set() and s.wheel > at
    val taken = if (sleeps) s.queued.filter(e => e.id <= last) else Set()
    val due =
      if (sleeps) Set()
      else if (overdue != Set()) overdue.filter(f => overdue.forall(other => f.slot <= other.slot))
      else s.filed.filter(f => f.slot == s.wheel)
    val sleep = if (sleeps) s.wheel - at else 0
    {
      ...s,
      queued: s.queued.exclude(taken),
      filed: s.filed.exclude(due).union(taken.map(e => {
        id: e.id,
        delay: e.delay,
        pushedAt: e.pushedAt,
        from: at,
        slot: at + e.delay,
        filedAt: s.now,
      })),
      fired: s.fired.union(due.map(f => (f.id, s.now))),
      early: s.early.union(due.filter(f => s.now < f.from + f.delay).map(f => f.id)),
      wheel: if (sleeps or overdue != Set()) s.wheel else s.wheel + 1,
      slept: sleep,
      told: contract::steps(s.told, due.map(f => f.id), s.now, sleep),
    }
  }

  // fraktor-added: a held time is not ahead of the clock, and the wheel was at most one tick ahead of it. The tasks a
  // reading has seen were scheduled by that time. The contract allows a task to run its delay after any
  // time still held.
  pure def readingFits(s: State, t: int): bool =
    match s.readings.get(t) {
      | NoReading => true
      | StepRead(r) => and {
          s.byHand or t == DRIVER,
          0 <= r.at and r.at <= s.now,
          0 <= r.seen and r.seen <= s.scheduled,
          1 <= r.wheel and r.wheel <= r.at + 1,
          r.wheel <= s.wheel,
          s.queued.forall(e => s.told.notBefore.get(e.id) <= r.at + e.delay),
        }
      | CallRead(r) => and {
          s.byHand,
          0 <= r.at and r.at <= s.now,
          1 <= r.task and r.task <= s.scheduled,
          s.queued.forall(e => e.id <= r.task implies e.pushedAt <= r.at),
          s.queued.forall(e => s.told.notBefore.get(e.id) <= r.at + e.delay),
        }
    }

  // fraktor-added: the ranges that `anywhere` chooses from, and each scheduled task in one place.
  pure def inRange(s: State): bool = and {
    s.now.in(0.to(MAX_NOW)),
    s.wheel >= 1,
    s.scheduled.in(0.to(MAX_TASKS)),
    s.told.notBefore.keys() == 1.to(MAX_TASKS),
    s.queued.forall(e => e.delay.in(DELAYS) and 0 <= e.pushedAt and e.pushedAt <= s.now),
    s.filed.forall(f => and {
      f.delay.in(DELAYS),
      0 <= f.pushedAt and f.pushedAt <= s.now,
      0 <= f.from and f.from <= s.now,
      0 <= f.filedAt and f.filedAt <= s.now,
    }),
    s.fired.forall(f => 0 <= f._2 and f._2 <= s.now),
    1.to(MAX_TASKS).forall(n => s.told.notBefore.get(n).in(0.to(MAX_NOW + 2))),
    s.queued.map(e => e.id).union(s.filed.map(f => f.id)).union(s.fired.map(f => f._1))
      == 1.to(MAX_TASKS).filter(n => n <= s.scheduled),
    s.told.ran == s.fired.map(f => f._1),
  }

  // fraktor-added: the contract knows no time that is later than the one a task waits for.
  pure def delaysFitTheContract(s: State): bool = and {
    s.queued.forall(e => s.told.notBefore.get(e.id) <= e.pushedAt + e.delay),
    s.filed.forall(f => s.told.notBefore.get(f.id) <= f.slot),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/LightArrayRevolverScheduler.scala:291-296
  pure def neverEarlyIn(s: State): bool = s.early == Set() and s.filed.forall(f => f.slot >= f.from + f.delay)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/LightArrayRevolverScheduler.scala:335-338
  pure def aSleepEmptiesTheQueueIn(s: State): bool = s.slept > 0 implies s.queued == Set()

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/LightArrayRevolverScheduler.scala:291-302
  pure def filedWithinDelayIn(s: State): bool = s.filed.forall(f => f.slot <= f.filedAt + f.delay)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/LightArrayRevolverScheduler.scala:267
  pure def aThreadPassesNoTaskIn(s: State): bool = s.byHand or s.filed.forall(f => f.slot >= s.wheel)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/LightArrayRevolverScheduler.scala:333-338
  pure def wheelFollowsClockIn(s: State): bool = s.wheel <= s.now + 1 and s.slept <= 1

  // fraktor-added: on a wheel moved by hand a delay has started when the call returns: only the tasks of calls that
  // have not returned are queued.
  pure def noTaskWaitsForADriveIn(s: State): bool =
    s.byHand implies s.queued.forall(e => THREADS.exists(t => match s.readings.get(t) {
      | CallRead(r) => r.task == e.id
      | StepRead(_) => false
      | NoReading => false
    }))

  // fraktor-added: all that holds in every state, so that a single step from any such state keeps it.
  pure def inductive(s: State): bool = and {
    contract::contractHolds(s.told),
    inRange(s),
    neverEarlyIn(s),
    aSleepEmptiesTheQueueIn(s),
    filedWithinDelayIn(s),
    aThreadPassesNoTaskIn(s),
    wheelFollowsClockIn(s),
    s.queued.size() + s.filed.size() + s.fired.size() == s.scheduled,
    noTaskWaitsForADriveIn(s),
    not(s.intruded),
    THREADS.forall(t => readingFits(s, t)),
    delaysFitTheContract(s),
  }

  // fraktor-added: whether thread `t` holds a call whose task is overdue.
  pure def holdsOverdue(s: State, t: int): bool =
    t == 1 and s.queued.exists(e => timeOf(s, t) + e.delay < s.wheel)

  // fraktor-added: the first state of a run whose wheel has a thread or not.
  action startWith(hand: bool): bool = state' = fresh(hand)

  // fraktor-added: the first state of a replay.
  action start: bool = {
    nondet hand = Set(false, true).oneOf()
    startWith(hand)
  }

  // fraktor-added: any state that keeps the invariant, reachable or not. No action reads `slept`. The clock is an
  // integer that must be in range before the other choices: the simulator tries every value of a finite set until the
  // rest holds, but an integer once. So a simulation gives this up at once and walks from `start`.
  action anywhere: bool = {
    val tasks = 1.to(MAX_TASKS)
    val times = 0.to(MAX_NOW)
    nondet clock = Int.oneOf()
    all {
      clock.in(0.to(MAX_NOW)),
      {
        nondet hand = Set(false, true).oneOf()
        nondet position = 1.to(MAX_NOW + 1).oneOf()
        nondet count = 0.to(MAX_TASKS).oneOf()
        nondet queued = tasks.powerset().oneOf()
        nondet ran = tasks.powerset().oneOf()
        nondet delay = tasks.setOfMaps(DELAYS).oneOf()
        nondet pushedAt = tasks.setOfMaps(times).oneOf()
        nondet since = tasks.setOfMaps(times).oneOf()
        nondet tick = tasks.setOfMaps(1.to(MAX_NOW + 2)).oneOf()
        nondet at = tasks.setOfMaps(times).oneOf()
        nondet notBefore = tasks.setOfMaps(0.to(MAX_NOW + 2)).oneOf()
        nondet steps = THREADS.powerset().oneOf()
        nondet calls = THREADS.powerset().oneOf()
        nondet readAt = THREADS.setOfMaps(times).oneOf()
        nondet seen = THREADS.setOfMaps(0.to(MAX_TASKS)).oneOf()
        nondet wheelAt = THREADS.setOfMaps(1.to(MAX_NOW + 1)).oneOf()
        val scheduled = tasks.filter(n => n <= count)
        val s: State = {
          byHand: hand,
          now: clock,
          wheel: position,
          readings: THREADS.mapBy(t =>
            if (steps.contains(t)) StepRead({ at: readAt.get(t), seen: seen.get(t), wheel: wheelAt.get(t) })
            else if (calls.contains(t)) CallRead({ at: readAt.get(t), task: seen.get(t) })
            else NoReading),
          scheduled: count,
          queued: scheduled.intersect(queued).map(n => { id: n, delay: delay.get(n), pushedAt: pushedAt.get(n) }),
          filed: scheduled.exclude(queued).exclude(ran).map(n => {
            id: n,
            delay: delay.get(n),
            pushedAt: pushedAt.get(n),
            from: since.get(n),
            slot: tick.get(n),
            filedAt: at.get(n),
          }),
          fired: scheduled.exclude(queued).intersect(ran).map(n => (n, at.get(n))),
          early: Set(),
          slept: 0,
          intruded: false,
          told: {
            notBefore: notBefore,
            ran: scheduled.exclude(queued).intersect(ran),
            ranEarly: false,
            ranTwice: false,
            sleptLong: false,
          },
        }
        all { inductive(s), state' = s }
      },
    }
  }

  // fraktor-added: the states that the induction starts from.
  action init: bool = any { start, anywhere }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/LightArrayRevolverScheduler.scala:223-240
  action schedule(delay: int): bool = all {
    not(state.byHand),
    state.scheduled < MAX_TASKS,
    state' = pushed(state, delay),
  }

  // fraktor-added: the clock moves on.
  action elapse(ticks: int): bool = all {
    state.now + ticks <= MAX_NOW,
    state' = { ...state, now: state.now + ticks, slept: 0 },
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/LightArrayRevolverScheduler.scala:332
  action readClock(t: int): bool = all {
    state.byHand or t == DRIVER,
    state.readings.get(t) == NoReading,
    state' = {
      ...state,
      readings: state.readings.set(t, StepRead({ at: state.now, seen: state.scheduled, wheel: state.wheel })),
      slept: 0,
    },
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f testkit/src/main/scala/org/apache/pekko/testkit/ExplicitlyTriggeredScheduler.scala:110-117
  action call(t: int, delay: int): bool = all {
    state.byHand,
    state.readings.get(t) == NoReading,
    state.scheduled < MAX_TASKS,
    state' = {
      ...pushed(state, delay),
      readings: state.readings.set(t, CallRead({ at: state.now, task: state.scheduled + 1 })),
    },
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f testkit/src/main/scala/org/apache/pekko/testkit/ExplicitlyTriggeredScheduler.scala:114-117
  action fileCall(t: int): bool =
    match state.readings.get(t) {
      | CallRead(r) => state' = filedByCall(state, t, r.at, r.task, (due, _) => due)
      | StepRead(_) => all { false, state' = state }
      | NoReading => all { false, state' = state }
    }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/LightArrayRevolverScheduler.scala:331-369
  action lockStep(t: int): bool =
    match state.readings.get(t) {
      | StepRead(_) => state' = {
          ...stepped(state, timeOf(state, t), MAX_TASKS),
          readings: state.readings.set(t, NoReading),
        }
      | CallRead(_) => all { false, state' = state }
      | NoReading => all { false, state' = state }
    }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/LightArrayRevolverScheduler.scala:267
  action driveBeside: bool = all { not(state.byHand), state' = { ...state, slept: 0 } }

  // fraktor-added: next-state relation of the model.
  action step: bool = {
    nondet t = THREADS.oneOf()
    nondet delay = DELAYS.oneOf()
    nondet ticks = ADVANCES.oneOf()
    any { schedule(delay), elapse(ticks), readClock(t), lockStep(t), driveBeside, call(t, delay), fileCall(t) }
  }

  // fraktor-added: negative control, a step leaves a task scheduled after its clock read in the queue (#3020).
  action bugLeavesUnseen(t: int): bool =
    match state.readings.get(t) {
      | StepRead(r) => state' = {
          ...stepped(state, timeOf(state, t), r.seen),
          readings: state.readings.set(t, NoReading),
        }
      | CallRead(_) => all { false, state' = state }
      | NoReading => all { false, state' = state }
    }

  // fraktor-added: negative control, a step uses the time it read although the wheel has moved (#3044).
  action bugSleepsLong(t: int): bool =
    match state.readings.get(t) {
      | StepRead(r) => state' = {
          ...stepped(state, r.at, MAX_TASKS),
          readings: state.readings.set(t, NoReading),
        }
      | CallRead(_) => all { false, state' = state }
      | NoReading => all { false, state' = state }
    }

  // fraktor-added: negative control, a drive steps the wheel beside its thread (#3044). A step that would only count a
  // tick is left out, because nobody sees it.
  action bugStepsBeside: bool = {
    val after = stepped(state, state.now, MAX_TASKS)
    all {
      not(state.byHand),
      after.queued != state.queued or after.fired != state.fired,
      state' = { ...after, slept: 0, intruded: true },
    }
  }

  // fraktor-added: negative control, a call only queues its task, as on a wheel with a thread, so that the delay starts
  // at the next drive.
  action bugCallOnlyQueues(t: int): bool =
    match state.readings.get(t) {
      | CallRead(_) => state' = { ...state, readings: state.readings.set(t, NoReading), slept: 0 }
      | StepRead(_) => all { false, state' = state }
      | NoReading => all { false, state' = state }
    }

  // fraktor-added: negative control, a call files a task of another call that came after its read.
  action bugCallFilesUnseen(t: int): bool =
    match state.readings.get(t) {
      | CallRead(r) => state' = filedByCall(state, t, r.at, MAX_TASKS, (due, _) => due)
      | StepRead(_) => all { false, state' = state }
      | NoReading => all { false, state' = state }
    }

  // fraktor-added: negative control, an overdue task goes into the bucket of the tick that has passed, where it waits
  // for the wheel to come round.
  action bugFilesBehind(t: int): bool =
    match state.readings.get(t) {
      | CallRead(r) => state' = filedByCall(state, t, r.at, r.task, (due, wheel) => nextVisit(due, wheel))
      | StepRead(_) => all { false, state' = state }
      | NoReading => all { false, state' = state }
    }

  // fraktor-added: negative control, an overdue task moves to the next tick and waits for the clock (#3067).
  action bugFilesNextTick(t: int): bool =
    match state.readings.get(t) {
      | CallRead(r) => state' = filedByCall(state, t, r.at, r.task, (due, wheel) => maxOf(due, wheel))
      | StepRead(_) => all { false, state' = state }
      | NoReading => all { false, state' = state }
    }

  // fraktor-added: the walks of `bugStepsBeside`.
  action mutantStepStepsBeside: bool = {
    nondet t = THREADS.oneOf()
    nondet delay = DELAYS.oneOf()
    nondet ticks = ADVANCES.oneOf()
    any { schedule(delay), elapse(ticks), readClock(t), lockStep(t), bugStepsBeside, call(t, delay), fileCall(t) }
  }

  // fraktor-added: the walks of `bugLeavesUnseen`.
  action mutantStepLeavesUnseen: bool = {
    nondet t = THREADS.oneOf()
    nondet delay = DELAYS.oneOf()
    nondet ticks = ADVANCES.oneOf()
    any { schedule(delay), elapse(ticks), readClock(t), bugLeavesUnseen(t), call(t, delay), fileCall(t) }
  }

  // fraktor-added: the walks of `bugSleepsLong`.
  action mutantStepSleepsLong: bool = {
    nondet t = THREADS.oneOf()
    nondet delay = DELAYS.oneOf()
    nondet ticks = ADVANCES.oneOf()
    any { schedule(delay), elapse(ticks), readClock(t), bugSleepsLong(t), call(t, delay), fileCall(t) }
  }

  // fraktor-added: the walks of `bugCallOnlyQueues`.
  action mutantStepCallOnlyQueues: bool = {
    nondet t = THREADS.oneOf()
    nondet delay = DELAYS.oneOf()
    nondet ticks = ADVANCES.oneOf()
    any { schedule(delay), elapse(ticks), readClock(t), lockStep(t), call(t, delay), bugCallOnlyQueues(t) }
  }

  // fraktor-added: the walks of `bugCallFilesUnseen`.
  action mutantStepCallFilesUnseen: bool = {
    nondet t = THREADS.oneOf()
    nondet delay = DELAYS.oneOf()
    nondet ticks = ADVANCES.oneOf()
    any { schedule(delay), elapse(ticks), readClock(t), lockStep(t), call(t, delay), bugCallFilesUnseen(t) }
  }

  // fraktor-added: the walks that lead to an overdue task, which free walks seldom do. Thread 1 calls and thread 2
  // steps, and only ticks that are due while a task is queued, so that no step takes it out of the queue. A
  // call that would file its task in time is held, and time passes once the wheel has caught up.
  action walkToOverdue(t: int, delay: int, ticks: int): bool = any {
    all { state.wheel > state.now, elapse(ticks) },
    all { t == 2, state.wheel <= state.now or state.queued == Set(), readClock(t) },
    all { t == 2, lockStep(t) },
    all { t == 1, call(t, delay) },
  }

  // fraktor-added: the walks of `bugFilesBehind`.
  action mutantStepFilesBehind: bool = {
    nondet t = THREADS.oneOf()
    nondet delay = DELAYS.oneOf()
    nondet ticks = ADVANCES.oneOf()
    any { walkToOverdue(t, delay, ticks), all { holdsOverdue(state, t), bugFilesBehind(t) } }
  }

  // fraktor-added: the walks of `bugFilesNextTick`, once the wheel has caught up with the clock.
  action mutantStepFilesNextTick: bool = {
    nondet t = THREADS.oneOf()
    nondet delay = DELAYS.oneOf()
    nondet ticks = ADVANCES.oneOf()
    any { walkToOverdue(t, delay, ticks), all { state.wheel > state.now, holdsOverdue(state, t), bugFilesNextTick(t) } }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/LightArrayRevolverScheduler.scala:291-296
  val neverEarly: bool = neverEarlyIn(state)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/LightArrayRevolverScheduler.scala:335-338
  val aSleepEmptiesTheQueue: bool = aSleepEmptiesTheQueueIn(state)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/LightArrayRevolverScheduler.scala:291-302
  val filedWithinDelay: bool = filedWithinDelayIn(state)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/LightArrayRevolverScheduler.scala:267
  val aThreadPassesNoTask: bool = aThreadPassesNoTaskIn(state)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/LightArrayRevolverScheduler.scala:333-338
  val wheelFollowsClock: bool = wheelFollowsClockIn(state)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f testkit/src/main/scala/org/apache/pekko/testkit/ExplicitlyTriggeredScheduler.scala:114-117
  val noTaskWaitsForADrive: bool = noTaskWaitsForADriveIn(state)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/LightArrayRevolverScheduler.scala:331-369
  val invariant: bool = and { contract::contractHolds(state.told), inductive(state) }

  // fraktor-added: the start of the induction.
  run theStartIsInductiveTest = startWith(false).expect(invariant).then(startWith(true)).expect(invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/LightArrayRevolverScheduler.scala:331-337
  run aTaskScheduledAfterTheReadIsFiledTest = startWith(false)
    .then(readClock(1)).then(elapse(1)).then(schedule(1)).then(lockStep(1))
    .expect(state.queued == Set() and state.filed.map(f => (f.id, f.slot)) == Set((1, 1)) and invariant)
    .expect(state.slept == 1)
    .then(readClock(1)).then(lockStep(1))
    .expect(state.fired == Set((1, 1)) and state.wheel == 2 and state.slept == 0 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/LightArrayRevolverScheduler.scala:267
  run aDriveLeavesTheWheelToItsThreadTest = startWith(false)
    .then(schedule(1)).then(readClock(1)).then(lockStep(1)).then(elapse(1)).then(driveBeside)
    .expect(state.fired == Set() and state.wheel == 1 and invariant)
    .then(readClock(1)).then(lockStep(1))
    .expect(state.fired == Set((1, 1)) and state.wheel == 2 and invariant)

  // fraktor-added: a step is held while another thread steps the wheel up to the clock. It reads the clock again.
  run aStepReadsTheClockAgainOnceTheWheelMovedTest = startWith(true)
    .then(readClock(1)).then(elapse(2)).then(2.reps(_ => readClock(2).then(lockStep(2))))
    .expect(state.wheel == 3 and timeOf(state, 1) == 2 and invariant)
    .then(lockStep(1)).expect(state.wheel == 3 and state.slept == 1 and invariant)

  // fraktor-added: a call moves an empty wheel past the time that a step has read.
  run aCallMovesTheWheelOfAHeldStepTest = startWith(true)
    .then(readClock(1)).then(elapse(2)).then(call(2, 1)).then(fileCall(2)).expect(state.wheel == 3 and invariant)
    .then(lockStep(1)).expect(state.slept == 1 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f testkit/src/main/scala/org/apache/pekko/testkit/ExplicitlyTriggeredScheduler.scala:84-91
  run anOverdueTaskRunsInTheNextStepTest = startWith(true)
    .then(call(1, 1)).then(elapse(1)).then(readClock(2)).then(lockStep(2))
    .expect(state.wheel == 2 and state.queued.size() == 1 and invariant)
    .then(elapse(1)).then(readClock(2)).then(lockStep(2)).expect(state.wheel == 3 and invariant)
    .then(fileCall(1)).expect(state.filed.map(f => f.slot) == Set(1) and invariant)
    .then(readClock(2)).then(lockStep(2))
    .expect(state.fired == Set((1, 2)) and state.wheel == 3 and state.slept == 0 and invariant)
    .then(readClock(2)).then(lockStep(2)).expect(state.slept == 1 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f testkit/src/main/scala/org/apache/pekko/testkit/ExplicitlyTriggeredScheduler.scala:114
  run aHeldCallCountsFromItsReadTest = startWith(true)
    .then(elapse(2)).then(call(1, 2)).expect(state.queued.size() == 1 and state.filed == Set() and invariant)
    .then(elapse(1)).then(fileCall(1))
    .expect(state.queued == Set() and state.filed.map(f => f.slot) == Set(4) and state.wheel == 3 and invariant)
    .then(readClock(2)).then(lockStep(2)).expect(state.wheel == 4 and state.fired == Set() and invariant)
    .then(elapse(1)).then(readClock(2)).then(lockStep(2)).expect(state.fired == Set((1, 4)) and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f testkit/src/main/scala/org/apache/pekko/testkit/ExplicitlyTriggeredScheduler.scala:114
  run aCallFilesIntoAWheelThatIsBehindTest = startWith(true)
    .then(call(1, 2)).then(fileCall(1)).then(elapse(1)).then(call(1, 2)).then(fileCall(1))
    .expect(state.wheel == 1 and state.filed.map(f => (f.id, f.slot)) == Set((1, 2), (2, 3)) and invariant)
    .then(elapse(1)).then(3.reps(_ => readClock(2).then(lockStep(2))))
    .expect(state.fired == Set((1, 2)) and state.wheel == 3 and state.slept == 1 and invariant)
    .then(elapse(1)).then(readClock(2)).then(lockStep(2))
    .expect(state.fired == Set((1, 2), (2, 3)) and invariant)

  // fraktor-added: the negative control keeps the queue.
  run bugLeavesUnseenKeepsTheQueueTest = startWith(false)
    .then(readClock(1)).then(elapse(1)).then(schedule(1)).then(bugLeavesUnseen(1))
    .expect(state.queued.size() == 1 and state.slept == 1 and not(aSleepEmptiesTheQueue) and not(invariant))

  // fraktor-added: the negative control runs the task of the thread.
  run bugStepsBesideRunsTheTaskTest = startWith(false)
    .then(schedule(1)).then(readClock(1)).then(lockStep(1)).then(elapse(1)).then(bugStepsBeside)
    .expect(state.fired == Set((1, 1)) and not(invariant))

  // fraktor-added: the negative control lets an overdue task wait for a turn of the wheel.
  run bugFilesBehindWaitsForATurnTest = startWith(true)
    .then(call(1, 1)).then(elapse(1)).then(readClock(2)).then(lockStep(2)).then(bugFilesBehind(1))
    .expect(state.filed.map(f => f.slot) == Set(5) and not(filedWithinDelay) and not(invariant))

  // fraktor-added: the negative control lets an overdue task wait for the clock.
  run bugFilesNextTickWaitsForTheClockTest = startWith(true)
    .then(call(1, 1)).then(elapse(1)).then(readClock(2)).then(lockStep(2)).then(bugFilesNextTick(1))
    .then(readClock(2)).then(lockStep(2))
    .expect(state.fired == Set() and state.slept == 1)

  // fraktor-added: the negative control leaves the task to the next drive.
  run bugCallOnlyQueuesTest = startWith(true)
    .then(call(1, 1)).then(bugCallOnlyQueues(1))
    .expect(state.queued.size() == 1 and not(noTaskWaitsForADrive) and not(invariant))

  // fraktor-added: the negative control runs the task of the later call too early.
  run bugCallFilesUnseenRunsEarlyTest = startWith(true)
    .then(call(1, 1)).then(elapse(1)).then(call(2, 1)).then(bugCallFilesUnseen(1)).expect(not(neverEarly))
    .then(readClock(1)).then(lockStep(1)).expect(state.early == Set(2) and not(invariant))

  // fraktor-added: the negative control sleeps from a stale time.
  run bugSleepsLongTest = startWith(true)
    .then(readClock(1)).then(elapse(1)).then(readClock(2)).then(lockStep(2)).then(bugSleepsLong(1))
    .expect(state.slept == 2 and not(wheelFollowsClock) and state.told.sleptLong and not(invariant))

  // fraktor-added: tells the contract of a run before the delay, which the model does not take.
  run contractRejectsAnEarlyRunTest = startWith(false).then(schedule(2))
    .expect(not(contract::contractHolds(contract::steps(state.told, Set(1), 1, 0))))

  // fraktor-added: tells the contract of a second run.
  run contractRejectsASecondRunTest = startWith(false).then(schedule(1))
    .expect(contract::contractHolds(contract::steps(state.told, Set(1), 1, 0))
      and not(contract::contractHolds(contract::steps(contract::steps(state.told, Set(1), 1, 0), Set(1), 1, 0))))
}
