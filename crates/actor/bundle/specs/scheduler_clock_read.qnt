// SPDX-License-Identifier: Apache-2.0
// spec-kind: impl

// Two threads that step one scheduler, with the clock read and the change of
// the wheel as separate steps (#2276).
//
// Pekko's `LightArrayRevolverScheduler.nextTick`
// (`LightArrayRevolverScheduler.scala:331-369`) runs on one timer thread, so
// no other thread moves the wheel between its clock read and its use of the
// time. fraktor steps the wheel on the background driver and on every thread
// that drives the system. An installed clock is code from outside the
// scheduler and must not run under the scheduler's lock, so a thread reads
// the clock first and takes the lock later. A thread paused in between comes
// back with a stale time. This path has no upstream counterpart: the spec is
// written from the Rust path (`SchedulerInner::next_tick`,
// `SchedulerInner::take_in_queue`, `WheelState::ingest_queue`).
//
// Time is counted in ticks and the clock only stands on tick boundaries.
// `wheel` is the wheel's `total_tick`, the next tick it steps. `readClock(t)`
// takes the time and the number of tasks scheduled so far; `lockStep(t)` is
// the part of `next_tick` under the wheel lock. It steps one tick when the
// wheel is due by the time read, and otherwise files the queue into the wheel
// and sleeps. Tasks are numbered in the order they are scheduled, so the
// tasks a thread may file are those with a number up to `seen`.
//
// The model starts with a wheel that has caught up with the clock at time 0.
//
// | spec | Rust |
// |---|---|
// | `readClock` | `next_tick` up to the wheel lock: `scheduled_count`, then the clock |
// | `lockStep` | the closure `next_tick` runs under the wheel lock |
// | `queued` | `ScheduledTasks` |
// | `filed`, `slot` | the buckets of `WheelState` |
// | `slept` | the duration in `TickOutcome::Sleep`, 0 for `Advanced` |
//
// Rust-specific transitions (docs/guides/testing-and-verification.md 4.1): the
// in-flight state is a thread between `readClock` and `lockStep`. A step has no
// value whose drop matters here, and no callback runs under the wheel lock.
//
// Broken steps, each the negative control of one invariant:
// - `bugFilesUnseen`: files every queued task, also one scheduled after the
//   clock was read (`neverEarly`). This is the order before #2276.
// - `bugFilesBehind`: files a task into a tick the wheel has passed, where it
//   waits for the wheel to come round (`filedWithinDelay`).
// - `bugSleepsLong`: sleeps from the stale time (`sleepsAtMostOneTick`).
module scheduler_clock_read {
  type Reading = { taken: bool, at: int, seen: int }
  type Entry = { id: int, delay: int, pushedAt: int }
  // `slot`: the tick that runs the task. `filedAt`: the clock when it was filed.
  type Filed = { id: int, delay: int, pushedAt: int, slot: int, filedAt: int }

  pure val THREADS = Set(1, 2)
  pure val DELAYS = Set(1, 2)
  pure val WHEEL_SIZE = 4
  pure val MAX_TASKS = 2
  pure val MAX_NOW = 8
  pure val NO_READING: Reading = { taken: false, at: 0, seen: 0 }

  var now: int
  var wheel: int
  var reading1: Reading
  var reading2: Reading
  var scheduled: int
  var queued: Set[Entry]
  var filed: Set[Filed]
  // `(id, at)`: the task ran while the clock stood at `at`.
  var fired: Set[(int, int)]
  // Tasks that ran before their delay had passed.
  var early: Set[int]
  var slept: int
  var lastAction: str

  pure def maxOf(a: int, b: int): int = if (a > b) a else b
  def readingOf(t: int): Reading = if (t == 1) reading1 else reading2

  // The next tick from `w` on that visits the bucket of `slot`.
  pure def nextVisit(slot: int, w: int): int =
    if (slot >= w) slot else slot + ((w - slot + WHEEL_SIZE - 1) / WHEEL_SIZE) * WHEEL_SIZE

  action init = all {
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
    lastAction' = "init",
  }

  action schedule(delay: int): bool = all {
    scheduled < MAX_TASKS,
    scheduled' = scheduled + 1,
    queued' = queued.union(Set({ id: scheduled + 1, delay: delay, pushedAt: now })),
    now' = now,
    wheel' = wheel,
    reading1' = reading1,
    reading2' = reading2,
    filed' = filed,
    fired' = fired,
    early' = early,
    slept' = 0,
    lastAction' = "schedule",
  }

  action elapse(ticks: int): bool = all {
    now + ticks <= MAX_NOW,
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
    lastAction' = "elapse",
  }

  action readClock(t: int): bool = all {
    not(readingOf(t).taken),
    reading1' = if (t == 1) { taken: true, at: now, seen: scheduled } else reading1,
    reading2' = if (t == 2) { taken: true, at: now, seen: scheduled } else reading2,
    now' = now,
    wheel' = wheel,
    scheduled' = scheduled,
    queued' = queued,
    filed' = filed,
    fired' = fired,
    early' = early,
    slept' = 0,
    lastAction' = "readClock",
  }

  // `unseen`: files the tasks scheduled after the read too. `behind`: files
  // into a tick the wheel has passed. `long`: sleeps from the stale time.
  action lockStepWith(t: int, unseen: bool, behind: bool, long: bool, label: str): bool = all {
    readingOf(t).taken,
    val at = readingOf(t).at
    val seen = readingOf(t).seen
    val sleeps = wheel > at
    val taken = if (sleeps) queued.filter(e => unseen or e.id <= seen) else Set()
    val due = if (sleeps) Set() else filed.filter(f => f.slot == wheel)
    all {
      queued' = queued.exclude(taken),
      filed' = filed.exclude(due).union(taken.map(e => {
        id: e.id,
        delay: e.delay,
        pushedAt: e.pushedAt,
        slot: if (behind) nextVisit(at + e.delay, wheel) else maxOf(at + e.delay, wheel),
        filedAt: now,
      })),
      fired' = fired.union(due.map(f => (f.id, now))),
      early' = early.union(due.filter(f => now < f.pushedAt + f.delay).map(f => f.id)),
      wheel' = if (sleeps) wheel else wheel + 1,
      slept' = if (not(sleeps)) 0 else if (long) wheel - at else 1,
    },
    reading1' = if (t == 1) NO_READING else reading1,
    reading2' = if (t == 2) NO_READING else reading2,
    now' = now,
    scheduled' = scheduled,
    lastAction' = label,
  }

  action lockStep(t: int): bool = lockStepWith(t, false, false, false, "lockStep")
  action bugFilesUnseen(t: int): bool = lockStepWith(t, true, false, false, "bugFilesUnseen")
  action bugFilesBehind(t: int): bool = lockStepWith(t, false, true, false, "bugFilesBehind")
  action bugSleepsLong(t: int): bool = lockStepWith(t, false, false, true, "bugSleepsLong")

  action step = {
    nondet t = THREADS.oneOf()
    nondet delay = DELAYS.oneOf()
    nondet ticks = Set(1, 2).oneOf()
    any { schedule(delay), elapse(ticks), readClock(t), lockStep(t) }
  }

  action stepBugFilesUnseen = {
    nondet t = THREADS.oneOf()
    nondet delay = DELAYS.oneOf()
    nondet ticks = Set(1, 2).oneOf()
    any { schedule(delay), elapse(ticks), readClock(t), bugFilesUnseen(t) }
  }

  action stepBugFilesBehind = {
    nondet t = THREADS.oneOf()
    nondet delay = DELAYS.oneOf()
    nondet ticks = Set(1, 2).oneOf()
    any { schedule(delay), elapse(ticks), readClock(t), bugFilesBehind(t) }
  }

  action stepBugSleepsLong = {
    nondet t = THREADS.oneOf()
    nondet delay = DELAYS.oneOf()
    nondet ticks = Set(1, 2).oneOf()
    any { schedule(delay), elapse(ticks), readClock(t), bugSleepsLong(t) }
  }

  // A task never runs before its delay has passed since it was scheduled.
  val neverEarly = early == Set() and filed.forall(f => f.slot >= f.pushedAt + f.delay)
  // A task waits at most its delay from the time it was filed, so it never
  // waits for another turn of the wheel.
  val filedWithinDelay = filed.forall(f => f.slot <= f.filedAt + f.delay)
  // The wheel has not passed a task it still holds.
  val nothingPassed = filed.forall(f => f.slot >= wheel)
  // The wheel is never more than one tick ahead of the clock, so a longer
  // sleep would only come from a stale time.
  val wheelFollowsClock = wheel <= now + 1
  val sleepsAtMostOneTick = slept <= 1
  val nothingLost = queued.size() + filed.size() + fired.size() == scheduled
  val invariant = neverEarly and filedWithinDelay and nothingPassed and wheelFollowsClock
    and sleepsAtMostOneTick and nothingLost

  // Reachability witnesses, checked as violated invariants.
  val sawFired = fired.size() > 0
  val sawStaleStep = lastAction == "lockStep" and slept == 1 and wheel <= now
  val sawUnseenLeft = lastAction == "lockStep" and slept == 1 and queued.size() > 0
  val sawOverdueFiled = filed.exists(f => f.slot > f.pushedAt + f.delay and f.slot == f.filedAt + 1)

  // A thread reads the time 0 and is paused. The task scheduled at time 1 with
  // a delay of 1 is left in the queue, and the next step files it for tick 2.
  run aTaskScheduledAfterTheReadWaitsTest =
    init
      .then(readClock(1))
      .then(elapse(1))
      .then(schedule(1))
      .then(lockStep(1))
      .expect(queued.size() == 1 and filed == Set() and slept == 1 and invariant)
      .then(readClock(1))
      .then(lockStep(1))
      .expect(wheel == 2 and slept == 0 and invariant)
      .then(readClock(1))
      .then(lockStep(1))
      .expect(queued == Set() and filed.forall(f => f.slot == 2) and invariant)
      .then(elapse(1))
      .then(readClock(1))
      .then(lockStep(1))
      .expect(fired == Set((1, 2)) and invariant)

  // A task is scheduled at time 0 with a delay of 1, and thread 1 reads the
  // time. Thread 2 then steps the wheel past tick 1. Thread 1 files the task
  // for the next tick of the wheel instead of the one it has passed.
  run aTaskTheWheelPassedRunsAtTheNextTickTest =
    init
      .then(schedule(1))
      .then(readClock(1))
      .then(elapse(1))
      .then(readClock(2))
      .then(lockStep(2))
      .expect(wheel == 2 and queued.size() == 1 and invariant)
      .then(lockStep(1))
      .expect(filed.forall(f => f.slot == 2) and filed.size() == 1 and slept == 1 and invariant)
      .then(elapse(1))
      .then(readClock(2))
      .then(lockStep(2))
      .expect(fired == Set((1, 2)) and invariant)

  run bugFilesUnseenRunsEarlyTest =
    init
      .then(readClock(1))
      .then(elapse(1))
      .then(schedule(1))
      .then(bugFilesUnseen(1))
      .expect(not(neverEarly))
      .then(readClock(1))
      .then(lockStep(1))
      .expect(early == Set(1))

  run bugFilesBehindWaitsForATurnTest =
    init
      .then(schedule(1))
      .then(readClock(1))
      .then(elapse(1))
      .then(readClock(2))
      .then(lockStep(2))
      .then(bugFilesBehind(1))
      .expect(filed.forall(f => f.slot == 5) and not(filedWithinDelay))

  run bugSleepsLongTest =
    init
      .then(readClock(1))
      .then(elapse(1))
      .then(readClock(2))
      .then(lockStep(2))
      .then(bugSleepsLong(1))
      .expect(slept == 2 and not(sleepsAtMostOneTick))
}
