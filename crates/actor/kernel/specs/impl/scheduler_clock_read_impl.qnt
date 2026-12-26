// SPDX-License-Identifier: Apache-2.0
// spec-kind: impl

// Two threads that use one scheduler, with the clock read and the change of the
// wheel as separate steps (#2276, #3020, #3044).
//
// Paths are below actor/src/main/scala/org/apache/pekko/ of Pekko v2.0.0 (commit
// 9fbd2283b1cf701c90a1223bf621942c191db61f).
//
// Pekko's `LightArrayRevolverScheduler.nextTick`
// (`actor/LightArrayRevolverScheduler.scala:331-369`) reads the clock (332), and
// when it is to sleep (333-335) it empties the queue (`checkQueue(time)`, 337 and
// 285-305). A task queued after the read is filed as well, and its delay counts
// from the time read (291-296). `lockStep` does the same.
//
// `nextTick` runs on one timer thread (267), so no other thread moves the wheel
// between its clock read and its use of the time. A wheel that has a thread keeps
// to that: thread 1 is the thread, and a drive of the system on another thread
// leaves the wheel alone (`driveBeside`).
//
// A wheel that is moved by hand has no thread. It moves on every thread that
// drives the system, and a scheduling call moves an empty one. An installed
// clock is code from outside the scheduler and must not run under the
// scheduler's lock, so a thread reads the clock first and takes the lock later. A
// thread paused in between comes back with a stale time. When the wheel has moved
// meanwhile, a step reads the clock again (`timeOf`), so its time is never older
// than the last move, as in Pekko. This part has no upstream counterpart. It is
// written from the Rust path (`SchedulerInner::on_wheel_at`,
// `SchedulerInner::next_tick`, `WheelState::ingest_queue`).
//
// Pekko's `schedule` only queues the task (235-236), and the timer thread looks
// at the queue before each sleep (335-338). So a delay starts within a tick of
// the call. A system that is driven by hand has no timer thread, and hours may pass before its next
// drive. There the call takes the look at the queue itself (`byHand`). Pekko's
// actor module has no such system. The scheduler of its test kit is driven by
// hand, and there a delay starts at the call too
// (testkit/src/main/scala/org/apache/pekko/testkit/ExplicitlyTriggeredScheduler.scala:114-117).
// Each call there counts from the time of its own task, so a call leaves the task
// of a later call alone. A call does not read the clock again, because the delay
// counts from the call. The wheel may have passed the due tick by then, and the
// next step runs the task. An overdue task of the test kit runs in the next drive
// too (ExplicitlyTriggeredScheduler.scala:83-90).
//
// Time is counted in ticks and the clock only stands on tick boundaries.
// `wheel` is the wheel's `total_tick`, the next tick it steps. `readClock(t)`
// takes the time and the number of tasks scheduled so far; `lockStep(t)` is
// the part of `next_tick` under the wheel lock. It steps one tick when the
// wheel is due by the time read, and otherwise files the queue into the wheel
// and sleeps. Tasks are numbered in the order they are scheduled, so the
// tasks a call may file are those with a number up to `seen`.
//
// `call(t, delay)` is a scheduling call on a wheel moved by hand, up to the
// time it reads. `fileCall(t)` files the queue at that time, also into a wheel
// that is behind it. An empty wheel first passes over the ticks up to that time.
// A pause between the push of a call and its read is left out: the delay then
// only starts later in the call.
//
// The model starts with a wheel that has caught up with the clock at time 0.
//
// | spec | Rust |
// |---|---|
// | `readClock` | `next_tick` up to the wheel lock: the clock. `seen` is only for `bugLeavesUnseen` |
// | `lockStep` | the closure `next_tick` runs under the wheel lock, after a second read when the wheel moved |
// | `driveBeside` | `LightArrayRevolverScheduler::fire_due_tasks` and `next_tick` on a wheel that has a thread |
// | `Reading.wheel` | `WheelState::position` |
// | `byHand` | `SchedulerInner::moved_by_hand` |
// | `schedule` | `schedule_raw` on a wheel that a thread moves |
// | `call` | `schedule_raw` on a wheel moved by hand, up to the wheel lock |
// | `fileCall` | the closure `SchedulerInner::file_queue` runs under the wheel lock (`WheelState::file`) |
// | `queued` | `ScheduledTasks` |
// | `filed`, `slot` | the buckets of `WheelState` |
// | `slept` | the duration in `TickOutcome::Sleep`, 0 for `Advanced` |
//
// Rust-specific transitions (docs/guides/testing-and-verification.md 4.1): the
// in-flight states are a thread between `readClock` and `lockStep` and one
// between `call` and `fileCall`. A step has no value whose drop matters here,
// and no callback runs under the wheel lock.
//
// Broken steps, each the negative control of one invariant:
// - `bugLeavesUnseen`: leaves a task scheduled after the clock was read in the
//   queue (`aSleepEmptiesTheQueue`). This is the order before #3020.
// - `bugStepsBeside`: a drive steps the wheel beside its thread, as before #3044
//   (`onlyTheThreadMovesItsWheel`).
// - `bugFilesBehind`: a call files its task into a tick the wheel has passed,
//   where it waits for the wheel to come round (`filedWithinDelay`).
// - `bugSleepsLong`: a step uses the time it read although the wheel has moved,
//   and sleeps from the stale time (`sleepsAtMostOneTick`).
// - `bugCallOnlyQueues`: a call on a wheel moved by hand only queues its task,
//   as on a wheel with a thread. The delay then starts at the next drive
//   (`noTaskWaitsForADrive`).
// - `bugCallFilesUnseen`: a call files a task of another call that came after
//   its read (`neverEarly`).
//
// What a caller sees is the contract `scheduler_clock_read_boundary.qnt`. A broken
// step does not tell the contract: `quint run` would stop at the broken contract,
// before the replay can refuse the step. The invariant named above catches it.
module scheduler_clock_read {
  import scheduler_clock_read_rules as contract from "../boundary/scheduler_clock_read_boundary"

  // `wheel`: where the wheel stood. `call`: the task of the call that read the
  // clock, 0 for a step.
  type Reading = { taken: bool, at: int, seen: int, wheel: int, call: int }
  type Entry = { id: int, delay: int, pushedAt: int }
  // `slot`: the tick that runs the task. `filedAt`: the clock when it was filed.
  // `from`: the time the delay counts from, which is the read of a step, and
  // the call itself for a task that a call files.
  type Filed = { id: int, delay: int, pushedAt: int, from: int, slot: int, filedAt: int }

  pure val THREADS = Set(1, 2)
  pure val DELAYS = Set(1, 2)
  pure val WHEEL_SIZE = 4
  pure val MAX_TASKS = 2
  pure val MAX_NOW = 8
  pure val NO_READING: Reading = { taken: false, at: 0, seen: 0, wheel: 0, call: 0 }
  // The thread of a wheel that has one.
  pure val DRIVER = 1

  // No thread moves the wheel. This does not change during a run.
  var byHand: bool
  var now: int
  var wheel: int
  var reading1: Reading
  var reading2: Reading
  var scheduled: int
  var queued: Set[Entry]
  var filed: Set[Filed]
  // `(id, at)`: the task ran while the clock stood at `at`.
  var fired: Set[(int, int)]
  // Tasks that ran before their delay had passed since `from`.
  var early: Set[int]
  var slept: int
  // A drive changed the wheel beside its thread.
  var intruded: bool
  var lastAction: str
  var told: contract::Contract

  pure def maxOf(a: int, b: int): int = if (a > b) a else b
  pure def minOf(a: int, b: int): int = if (a < b) a else b
  def readingOf(t: int): Reading = if (t == 1) reading1 else reading2

  // The oldest time that a thread holds, or the time now.
  val oldest = THREADS.fold(now, (o, t) => if (readingOf(t).taken) minOf(o, readingOf(t).at) else o)

  // The time a step uses: the one it read, or that of a second read once the
  // wheel has moved.
  def timeOf(t: int): int = if (readingOf(t).wheel == wheel) readingOf(t).at else now

  // The next tick from `w` on that visits the bucket of `slot`.
  pure def nextVisit(slot: int, w: int): int =
    if (slot >= w) slot else slot + ((w - slot + WHEEL_SIZE - 1) / WHEEL_SIZE) * WHEEL_SIZE

  action initWith(hand: bool): bool = all {
    byHand' = hand,
    now' = 0,
    wheel' = 1,
    reading1' = NO_READING,
    reading2' = NO_READING,
    scheduled' = 0,
    queued' = Set(),
    filed' = Set(),
    fired' = Set(),
    early' = Set(),
    slept' = 0,
    intruded' = false,
    lastAction' = "init",
    told' = contract::fresh(1.to(MAX_TASKS)),
  }

  action init = {
    nondet hand = Set(false, true).oneOf()
    initWith(hand)
  }

  action schedule(delay: int): bool = all {
    not(byHand),
    scheduled < MAX_TASKS,
    scheduled' = scheduled + 1,
    queued' = queued.union(Set({ id: scheduled + 1, delay: delay, pushedAt: now })),
    byHand' = byHand,
    now' = now,
    wheel' = wheel,
    reading1' = reading1,
    reading2' = reading2,
    filed' = filed,
    fired' = fired,
    early' = early,
    slept' = 0,
    intruded' = intruded,
    lastAction' = "schedule",
    told' = contract::schedules(told, scheduled + 1, delay, oldest),
  }

  action elapse(ticks: int): bool = all {
    now + ticks <= MAX_NOW,
    byHand' = byHand,
    now' = now + ticks,
    wheel' = wheel,
    reading1' = reading1,
    reading2' = reading2,
    scheduled' = scheduled,
    queued' = queued,
    filed' = filed,
    fired' = fired,
    early' = early,
    slept' = 0,
    intruded' = intruded,
    lastAction' = "elapse",
    told' = told,
  }

  action readClock(t: int): bool = all {
    byHand or t == DRIVER,
    not(readingOf(t).taken),
    reading1' = if (t == 1) { taken: true, at: now, seen: scheduled, wheel: wheel, call: 0 } else reading1,
    reading2' = if (t == 2) { taken: true, at: now, seen: scheduled, wheel: wheel, call: 0 } else reading2,
    byHand' = byHand,
    now' = now,
    wheel' = wheel,
    scheduled' = scheduled,
    queued' = queued,
    filed' = filed,
    fired' = fired,
    early' = early,
    slept' = 0,
    intruded' = intruded,
    lastAction' = "readClock",
    told' = told,
  }

  // A call on a wheel moved by hand queues its task, and then notes the count
  // and reads the clock as a step does.
  action call(t: int, delay: int): bool = all {
    byHand,
    not(readingOf(t).taken),
    scheduled < MAX_TASKS,
    scheduled' = scheduled + 1,
    queued' = queued.union(Set({ id: scheduled + 1, delay: delay, pushedAt: now })),
    reading1' = if (t == 1) { taken: true, at: now, seen: scheduled + 1, wheel: wheel, call: scheduled + 1 } else reading1,
    reading2' = if (t == 2) { taken: true, at: now, seen: scheduled + 1, wheel: wheel, call: scheduled + 1 } else reading2,
    byHand' = byHand,
    now' = now,
    wheel' = wheel,
    filed' = filed,
    fired' = fired,
    early' = early,
    slept' = 0,
    intruded' = intruded,
    lastAction' = "call",
    told' = contract::schedules(told, scheduled + 1, delay, oldest),
  }

  // `files`: the call files the queue. `unseen`: the tasks scheduled after the
  // read too. `behind`: files into a tick the wheel has passed.
  action fileCallWith(t: int, files: bool, unseen: bool, behind: bool, label: str): bool = all {
    readingOf(t).call > 0,
    val at = readingOf(t).at
    val seen = readingOf(t).seen
    val taken = queued.filter(e => files and (unseen or e.id <= seen))
    val start = if (filed == Set() and taken != Set()) maxOf(wheel, at + 1) else wheel
    all {
      queued' = queued.exclude(taken),
      filed' = filed.union(taken.map(e => {
        id: e.id,
        delay: e.delay,
        pushedAt: e.pushedAt,
        from: e.pushedAt,
        slot: if (behind) nextVisit(at + e.delay, start) else maxOf(at + e.delay, start),
        filedAt: now,
      })),
      wheel' = start,
    },
    reading1' = if (t == 1) NO_READING else reading1,
    reading2' = if (t == 2) NO_READING else reading2,
    byHand' = byHand,
    now' = now,
    scheduled' = scheduled,
    fired' = fired,
    early' = early,
    slept' = 0,
    intruded' = intruded,
    lastAction' = label,
    told' = told,
  }

  action fileCall(t: int): bool = fileCallWith(t, true, false, false, "fileCall")
  action bugCallOnlyQueues(t: int): bool = fileCallWith(t, false, false, false, "bugCallOnlyQueues")
  action bugCallFilesUnseen(t: int): bool = fileCallWith(t, true, true, false, "bugCallFilesUnseen")
  action bugFilesBehind(t: int): bool = fileCallWith(t, true, false, true, "bugFilesBehind")

  // `leaves`: leaves the tasks scheduled after the read. `stale`: uses the time
  // read although the wheel has moved.
  action lockStepWith(t: int, leaves: bool, stale: bool, label: str): bool = all {
    readingOf(t).taken,
    readingOf(t).call == 0,
    val at = if (stale) readingOf(t).at else timeOf(t)
    val seen = readingOf(t).seen
    val sleeps = wheel > at
    val taken = if (sleeps) queued.filter(e => not(leaves) or e.id <= seen) else Set()
    val due = if (sleeps) Set() else filed.filter(f => f.slot == wheel)
    all {
      queued' = queued.exclude(taken),
      filed' = filed.exclude(due).union(taken.map(e => {
        id: e.id,
        delay: e.delay,
        pushedAt: e.pushedAt,
        from: at,
        slot: maxOf(at + e.delay, wheel),
        filedAt: now,
      })),
      fired' = fired.union(due.map(f => (f.id, now))),
      early' = early.union(due.filter(f => now < f.from + f.delay).map(f => f.id)),
      wheel' = if (sleeps) wheel else wheel + 1,
      slept' = if (sleeps) wheel - at else 0,
      told' = if (leaves or stale) told
        else contract::steps(told, due.map(f => f.id), now, if (sleeps) wheel - at else 0),
    },
    reading1' = if (t == 1) NO_READING else reading1,
    reading2' = if (t == 2) NO_READING else reading2,
    byHand' = byHand,
    now' = now,
    scheduled' = scheduled,
    intruded' = intruded,
    lastAction' = label,
  }

  action lockStep(t: int): bool = lockStepWith(t, false, false, "lockStep")
  action bugLeavesUnseen(t: int): bool = lockStepWith(t, true, false, "bugLeavesUnseen")
  action bugSleepsLong(t: int): bool = lockStepWith(t, false, true, "bugSleepsLong")

  // Another thread drives a system whose wheel has a thread. The drive leaves the
  // wheel and the queue alone.
  action driveBeside: bool = all {
    not(byHand),
    byHand' = byHand,
    now' = now,
    wheel' = wheel,
    reading1' = reading1,
    reading2' = reading2,
    scheduled' = scheduled,
    queued' = queued,
    filed' = filed,
    fired' = fired,
    early' = early,
    slept' = 0,
    intruded' = intruded,
    lastAction' = "driveBeside",
    told' = told,
  }

  // The drive takes a step at the time now. A step that would only count a tick is
  // left out, because nobody sees it.
  action bugStepsBeside: bool = all {
    not(byHand),
    val sleeps = wheel > now
    val taken = if (sleeps) queued else Set()
    val due = if (sleeps) Set() else filed.filter(f => f.slot == wheel)
    all {
      taken != Set() or due != Set(),
      queued' = queued.exclude(taken),
      filed' = filed.exclude(due).union(taken.map(e => {
        id: e.id,
        delay: e.delay,
        pushedAt: e.pushedAt,
        from: now,
        slot: now + e.delay,
        filedAt: now,
      })),
      fired' = fired.union(due.map(f => (f.id, now))),
      wheel' = if (sleeps) wheel else wheel + 1,
    },
    byHand' = byHand,
    now' = now,
    reading1' = reading1,
    reading2' = reading2,
    scheduled' = scheduled,
    early' = early,
    slept' = 0,
    intruded' = true,
    lastAction' = "bugStepsBeside",
    told' = told,
  }

  action step = {
    nondet t = THREADS.oneOf()
    nondet delay = DELAYS.oneOf()
    nondet ticks = Set(1, 2).oneOf()
    any { schedule(delay), elapse(ticks), readClock(t), lockStep(t), driveBeside, call(t, delay), fileCall(t) }
  }

  action stepBugStepsBeside = {
    nondet t = THREADS.oneOf()
    nondet delay = DELAYS.oneOf()
    nondet ticks = Set(1, 2).oneOf()
    any { schedule(delay), elapse(ticks), readClock(t), lockStep(t), bugStepsBeside, call(t, delay), fileCall(t) }
  }

  action stepBugLeavesUnseen = {
    nondet t = THREADS.oneOf()
    nondet delay = DELAYS.oneOf()
    nondet ticks = Set(1, 2).oneOf()
    any { schedule(delay), elapse(ticks), readClock(t), bugLeavesUnseen(t), call(t, delay), fileCall(t) }
  }

  // The call of thread `t` files a task that the wheel has not passed.
  def filesInTime(t: int): bool = {
    val r = readingOf(t)
    queued.exists(e => e.id <= r.seen and r.at + e.delay >= wheel)
  }

  // The defect needs a call that is held while the wheel passes its task, and a
  // free walk seldom holds one for so long. Here a call that would file its
  // task in time is held, and time passes once the wheel has caught up. Thread 1
  // calls and thread 2 steps, and only a tick that is due, so that no step takes
  // the task out of the queue.
  action stepBugFilesBehind = {
    nondet t = THREADS.oneOf()
    nondet delay = DELAYS.oneOf()
    nondet ticks = Set(1, 2).oneOf()
    any {
      schedule(delay),
      all { wheel > now, elapse(ticks) },
      all { t == 2, wheel <= now, readClock(t) },
      all { t == 2, lockStep(t) },
      all { t == 1, call(t, delay) },
      all { t == 1, not(filesInTime(t)), bugFilesBehind(t) },
    }
  }

  action stepBugSleepsLong = {
    nondet t = THREADS.oneOf()
    nondet delay = DELAYS.oneOf()
    nondet ticks = Set(1, 2).oneOf()
    any { schedule(delay), elapse(ticks), readClock(t), bugSleepsLong(t), call(t, delay), fileCall(t) }
  }

  action stepBugCallOnlyQueues = {
    nondet t = THREADS.oneOf()
    nondet delay = DELAYS.oneOf()
    nondet ticks = Set(1, 2).oneOf()
    any { schedule(delay), elapse(ticks), readClock(t), lockStep(t), call(t, delay), bugCallOnlyQueues(t) }
  }

  action stepBugCallFilesUnseen = {
    nondet t = THREADS.oneOf()
    nondet delay = DELAYS.oneOf()
    nondet ticks = Set(1, 2).oneOf()
    any { schedule(delay), elapse(ticks), readClock(t), lockStep(t), call(t, delay), bugCallFilesUnseen(t) }
  }

  invariant contractKept = contract::contractHolds(told)
  // A task never runs before its delay has passed: since the clock read of the
  // step that filed it, or since its own call when a call filed it.
  val neverEarly = early == Set() and filed.forall(f => f.slot >= f.from + f.delay)
  // A step that goes to sleep has emptied the queue. No other action sets `slept`.
  val aSleepEmptiesTheQueue = slept > 0 implies queued == Set()
  // A task waits at most its delay from the time it was filed, so it never
  // waits for another turn of the wheel.
  val filedWithinDelay = filed.forall(f => f.slot <= f.filedAt + f.delay)
  // The wheel has not passed a task it still holds.
  val nothingPassed = filed.forall(f => f.slot >= wheel)
  // The wheel is never more than one tick ahead of the clock, so a longer
  // sleep would only come from a stale time. No step limits its sleep.
  val wheelFollowsClock = wheel <= now + 1
  val sleepsAtMostOneTick = slept <= 1
  val nothingLost = queued.size() + filed.size() + fired.size() == scheduled
  // On a wheel moved by hand a delay has started when the call returns: only
  // the tasks of calls that have not returned are queued.
  val noTaskWaitsForADrive = byHand implies queued.forall(e => THREADS.exists(t => readingOf(t).call == e.id))
  val onlyTheThreadMovesItsWheel = not(intruded)
  val invariant = contractKept and neverEarly and aSleepEmptiesTheQueue and filedWithinDelay and nothingPassed and wheelFollowsClock
    and sleepsAtMostOneTick and nothingLost and noTaskWaitsForADrive
    and onlyTheThreadMovesItsWheel

  // What holds in every state besides `invariant`, so that a single step from any
  // such state keeps both. The ranges are those that `anywhere` chooses from.
  // Apalache takes a set of numbers only between constant bounds.
  val ids = 1.to(MAX_TASKS).filter(n => n <= scheduled)
  val inRange = and {
    now.in(0.to(MAX_NOW)),
    wheel >= 1,
    scheduled.in(0.to(MAX_TASKS)),
    early == Set(),
    told.notBefore.keys() == 1.to(MAX_TASKS),
    queued.forall(e => e.delay.in(DELAYS) and 0 <= e.pushedAt and e.pushedAt <= now),
    filed.forall(f => and {
      f.delay.in(DELAYS),
      0 <= f.pushedAt and f.pushedAt <= now,
      0 <= f.from and f.from <= now,
      0 <= f.filedAt and f.filedAt <= now,
    }),
    fired.forall(f => 0 <= f._2 and f._2 <= now),
    1.to(MAX_TASKS).forall(n => told.notBefore.get(n).in(0.to(MAX_NOW + 2))),
  }
  // Each scheduled task is in one place, and the contract knows those that ran.
  val eachTaskInOnePlace = and {
    queued.map(e => e.id).union(filed.map(f => f.id)).union(fired.map(f => f._1)) == ids,
    told.ran == fired.map(f => f._1),
  }
  // A held time is not ahead of the clock, and the wheel was at most one tick
  // ahead of it. The tasks a reading has seen were scheduled by that time.
  def readingFits(t: int): bool = {
    val r = readingOf(t)
    if (not(r.taken)) r == NO_READING
    else and {
      byHand or t == DRIVER,
      0 <= r.at and r.at <= now,
      0 <= r.seen and r.seen <= scheduled,
      1 <= r.wheel and r.wheel <= r.at + 1,
      r.wheel <= wheel,
      r.call == 0 or (byHand and r.call == r.seen),
      queued.forall(e => e.id <= r.seen implies e.pushedAt <= r.at),
      // The contract allows a task to run its delay after any time still held.
      queued.forall(e => told.notBefore.get(e.id) <= r.at + e.delay),
    }
  }
  val delaysFitTheContract = and {
    queued.forall(e => told.notBefore.get(e.id) <= e.pushedAt + e.delay),
    filed.forall(f => told.notBefore.get(f.id) <= f.slot),
  }
  val inductive = and {
    invariant,
    inRange,
    eachTaskInOnePlace,
    THREADS.forall(t => readingFits(t)),
    delaysFitTheContract,
  }

  // Any state in the ranges of `inductive`, reachable or not. No action reads
  // `slept` or `lastAction`, and `inductive` fixes `early`, `intruded` and the
  // broken promises of the contract.
  action anywhere = {
    val tasks = 1.to(MAX_TASKS)
    val times = 0.to(MAX_NOW)
    nondet hand = Set(false, true).oneOf()
    nondet clock = times.oneOf()
    nondet position = 1.to(MAX_NOW + 1).oneOf()
    nondet count = 0.to(MAX_TASKS).oneOf()
    nondet place = tasks.setOfMaps(Set("queued", "filed", "fired")).oneOf()
    nondet delay = tasks.setOfMaps(DELAYS).oneOf()
    nondet pushed = tasks.setOfMaps(times).oneOf()
    nondet since = tasks.setOfMaps(times).oneOf()
    nondet tick = tasks.setOfMaps(1.to(MAX_NOW + 2)).oneOf()
    nondet at = tasks.setOfMaps(times).oneOf()
    nondet notBefore = tasks.setOfMaps(0.to(MAX_NOW + 2)).oneOf()
    nondet held = THREADS.setOfMaps(Set(false, true)).oneOf()
    nondet readAt = THREADS.setOfMaps(times).oneOf()
    nondet seen = THREADS.setOfMaps(0.to(MAX_TASKS)).oneOf()
    nondet wheelAt = THREADS.setOfMaps(1.to(MAX_NOW + 1)).oneOf()
    nondet calls = THREADS.setOfMaps(Set(false, true)).oneOf()
    all {
      byHand' = hand,
      now' = clock,
      wheel' = position,
      reading1' = if (held.get(1)) { taken: true, at: readAt.get(1), seen: seen.get(1), wheel: wheelAt.get(1), call: if (calls.get(1)) seen.get(1) else 0 } else NO_READING,
      reading2' = if (held.get(2)) { taken: true, at: readAt.get(2), seen: seen.get(2), wheel: wheelAt.get(2), call: if (calls.get(2)) seen.get(2) else 0 } else NO_READING,
      scheduled' = count,
      queued' = tasks.filter(n => n <= count and place.get(n) == "queued")
        .map(n => { id: n, delay: delay.get(n), pushedAt: pushed.get(n) }),
      filed' = tasks.filter(n => n <= count and place.get(n) == "filed")
        .map(n => { id: n, delay: delay.get(n), pushedAt: pushed.get(n), from: since.get(n), slot: tick.get(n), filedAt: at.get(n) }),
      fired' = tasks.filter(n => n <= count and place.get(n) == "fired").map(n => (n, at.get(n))),
      early' = Set(),
      slept' = 0,
      intruded' = false,
      lastAction' = "anywhere",
      told' = {
        notBefore: notBefore,
        ran: tasks.filter(n => n <= count and place.get(n) == "fired"),
        ranEarly: false,
        ranTwice: false,
        sleptLong: false,
      },
    }
  }

  // The start of the induction. `scheduler_clock_read_induction` checks the step.
  run theStartIsInductiveTest = initWith(false).expect(inductive).then(initWith(true)).expect(inductive)

  // Reachability witnesses, checked as violated invariants.
  val sawFired = fired.size() > 0
  val sawStaleStep = lastAction == "lockStep" and slept == 1 and wheel <= now
  val sawSecondRead = THREADS.exists(t => readingOf(t).taken and readingOf(t).call == 0 and readingOf(t).wheel != wheel)
  val sawUnseenFiled = lastAction == "lockStep" and filed.exists(f => f.slot < f.pushedAt + f.delay)
  val sawOverdueFiled = filed.exists(f => f.slot > f.pushedAt + f.delay and f.slot == f.filedAt + 1)
  val sawCallFileBehind = lastAction == "fileCall" and wheel <= now and filed.size() == 2
  val sawCallPassOverTicks = lastAction == "fileCall" and wheel > 2 and filed.size() == 1

  // A thread reads the time 0 and is paused. The step files the task scheduled
  // at time 1 with a delay of 1 too. Its delay counts from time 0, so it runs at
  // tick 1.
  run aTaskScheduledAfterTheReadIsFiledTest =
    initWith(false)
      .then(readClock(1))
      .then(elapse(1))
      .then(schedule(1))
      .then(lockStep(1))
      .expect(queued == Set() and filed.map(f => (f.id, f.slot)) == Set((1, 1)) and slept == 1 and invariant)
      .then(readClock(1))
      .then(lockStep(1))
      .expect(fired == Set((1, 1)) and wheel == 2 and slept == 0 and invariant)

  // The wheel has a thread, and its task is due. A drive on another thread leaves
  // the task and the wheel to that thread.
  run aDriveLeavesTheWheelToItsThreadTest =
    initWith(false)
      .then(schedule(1))
      .then(readClock(1))
      .then(lockStep(1))
      .then(elapse(1))
      .then(driveBeside)
      .expect(fired == Set() and wheel == 1 and invariant)
      .then(readClock(1))
      .then(lockStep(1))
      .expect(fired == Set((1, 1)) and wheel == 2 and invariant)

  // A step on a wheel moved by hand is held while another thread steps the wheel
  // up to the clock. It reads the clock again and sleeps for a tick.
  run aStepReadsTheClockAgainOnceTheWheelMovedTest =
    initWith(true)
      .then(readClock(1))
      .then(elapse(2))
      .then(2.reps(_ => readClock(2).then(lockStep(2))))
      .expect(wheel == 3 and timeOf(1) == 2 and invariant)
      .then(lockStep(1))
      .expect(wheel == 3 and slept == 1 and invariant)

  // A call moves an empty wheel past the time that a step has read.
  run aCallMovesTheWheelOfAHeldStepTest =
    initWith(true)
      .then(readClock(1))
      .then(elapse(2))
      .then(call(2, 1))
      .then(fileCall(2))
      .expect(wheel == 3 and invariant)
      .then(lockStep(1))
      .expect(slept == 1 and invariant)

  // A task is scheduled at time 0 with a delay of 1, and the call is held.
  // Thread 2 then steps the wheel past tick 1. The call files the task for the
  // next tick of the wheel instead of the one it has passed.
  run aTaskTheWheelPassedRunsAtTheNextTickTest =
    initWith(true)
      .then(call(1, 1))
      .then(elapse(1))
      .then(readClock(2))
      .then(lockStep(2))
      .expect(wheel == 2 and queued.size() == 1 and invariant)
      .then(fileCall(1))
      .expect(filed.forall(f => f.slot == 2) and filed.size() == 1 and invariant)
      .then(elapse(1))
      .then(readClock(2))
      .then(lockStep(2))
      .expect(fired == Set((1, 2)) and invariant)

  // The clock moves while a call is held after its read. The delay of its
  // task still starts at the time of the read. The empty wheel does not have to
  // step through the ticks that passed before the call.
  run aHeldCallCountsFromItsReadTest =
    initWith(true)
      .then(elapse(2))
      .then(call(1, 2))
      .expect(queued.size() == 1 and filed == Set() and invariant)
      .then(elapse(1))
      .then(fileCall(1))
      .expect(queued == Set() and filed.forall(f => f.slot == 4) and wheel == 3 and invariant)
      .then(readClock(2))
      .then(lockStep(2))
      .expect(wheel == 4 and fired == Set() and invariant)
      .then(elapse(1))
      .then(readClock(2))
      .then(lockStep(2))
      .expect(fired == Set((1, 4)) and invariant)

  // The wheel holds a task and is behind the clock when a call files another.
  // Each of the two runs at its own time.
  run aCallFilesIntoAWheelThatIsBehindTest =
    initWith(true)
      .then(call(1, 2))
      .then(fileCall(1))
      .then(elapse(1))
      .then(call(1, 2))
      .then(fileCall(1))
      .expect(wheel == 1 and filed.map(f => (f.id, f.slot)) == Set((1, 2), (2, 3)) and invariant)
      .then(elapse(1))
      .then(3.reps(_ => readClock(2).then(lockStep(2))))
      .expect(fired == Set((1, 2)) and wheel == 3 and slept == 1 and invariant)
      .then(elapse(1))
      .then(readClock(2))
      .then(lockStep(2))
      .expect(fired == Set((1, 2), (2, 3)) and invariant)

  run bugLeavesUnseenKeepsTheQueueTest =
    initWith(false)
      .then(readClock(1))
      .then(elapse(1))
      .then(schedule(1))
      .then(bugLeavesUnseen(1))
      .expect(queued.size() == 1 and slept == 1 and not(aSleepEmptiesTheQueue))

  run bugStepsBesideRunsTheTaskTest =
    initWith(false)
      .then(schedule(1))
      .then(readClock(1))
      .then(lockStep(1))
      .then(elapse(1))
      .then(bugStepsBeside)
      .expect(fired == Set((1, 1)) and not(onlyTheThreadMovesItsWheel))

  run bugFilesBehindWaitsForATurnTest =
    initWith(true)
      .then(call(1, 1))
      .then(elapse(1))
      .then(readClock(2))
      .then(lockStep(2))
      .then(bugFilesBehind(1))
      .expect(filed.forall(f => f.slot == 5) and not(filedWithinDelay))

  run bugCallOnlyQueuesTest =
    initWith(true)
      .then(call(1, 1))
      .then(bugCallOnlyQueues(1))
      .expect(queued.size() == 1 and not(noTaskWaitsForADrive))

  run bugCallFilesUnseenRunsEarlyTest =
    initWith(true)
      .then(call(1, 1))
      .then(elapse(1))
      .then(call(2, 1))
      .then(bugCallFilesUnseen(1))
      .expect(not(neverEarly))
      .then(readClock(1))
      .then(lockStep(1))
      .expect(early == Set(2))

  run bugSleepsLongTest =
    initWith(true)
      .then(readClock(1))
      .then(elapse(1))
      .then(readClock(2))
      .then(lockStep(2))
      .then(bugSleepsLong(1))
      .expect(slept == 2 and not(sleepsAtMostOneTick))

  // Tells the contract of a step that the model does not take. It is part of no
  // `step`, and shows below that each promise can break.
  action tellOnly(tasks: Set[int], at: int, sleep: int): bool = all {
    told' = contract::steps(told, tasks, at, sleep),
    byHand' = byHand,
    now' = now,
    wheel' = wheel,
    reading1' = reading1,
    reading2' = reading2,
    scheduled' = scheduled,
    queued' = queued,
    filed' = filed,
    fired' = fired,
    early' = early,
    slept' = slept,
    intruded' = intruded,
    lastAction' = "tellOnly",
  }

  run contractRejectsAnEarlyRunTest =
    initWith(false)
      .then(schedule(2))
      .then(tellOnly(Set(1), 1, 0))
      .expect(told.ranEarly and not(contractKept))

  run contractRejectsASecondRunTest =
    initWith(false)
      .then(schedule(1))
      .then(tellOnly(Set(1), 1, 0))
      .expect(contractKept)
      .then(tellOnly(Set(1), 1, 0))
      .expect(told.ranTwice and not(contractKept))

  run contractRejectsALongSleepTest =
    initWith(false)
      .then(tellOnly(Set(), 0, 1))
      .expect(contractKept)
      .then(tellOnly(Set(), 0, 2))
      .expect(told.sleptLong and not(contractKept))
}

// Proves `inductive`, and with it `invariant`, for walks of any length by one step
// from any state that has it. `theStartIsInductiveTest` checks the start.
module scheduler_clock_read_induction {
  import scheduler_clock_read as model

  // Whether the state is still the freely chosen one, which need not be inductive.
  var isAnywhere: bool

  action init = all { model::anywhere, isAnywhere' = true }
  action step = all { isAnywhere, model::inductive, isAnywhere' = false, model::step }

  // The chosen state keeps the contract as well.
  val keptByEachStep = and {
    model::contractKept,
    isAnywhere or model::inductive,
  }
}
