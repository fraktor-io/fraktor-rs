// SPDX-License-Identifier: Apache-2.0
// spec-kind: impl

// A switch of the clock that comes while a thread starts a timer (#2486). The
// clock read, the switch and the filing of the timer are separate steps.
//
// Pekko v2.0.0, actor/src/main/scala/org/apache/pekko/actor:
// - FSM.scala:134-150 and 901-904: a machine asks the scheduler for its timers
//   and reads no clock.
// - LightArrayRevolverScheduler.scala:223-240 (`schedule`): a call puts the task
//   into a queue and reads no clock either.
// - LightArrayRevolverScheduler.scala:285-305 (`checkQueue`): the scheduler's
//   thread reads the clock and files the queue into the wheel. No other thread
//   does that, and nothing replaces the clock of a running scheduler (`clock`,
//   103, and `start`, 218). So the time always belongs to the wheel.
//
// What differs from Pekko on purpose:
// - A platform or a test may install a clock here, and then no thread moves the
//   wheel. The thread that starts a timer reads the clock itself and files the
//   queue, so that the delay counts from the call. The scheduler of Pekko's test
//   kit is driven by hand too, and there it counts from the call as well
//   (ExplicitlyTriggeredScheduler.scala:114).
// - An installed clock is code from outside the scheduler and must not run under
//   the wheel's lock. So a thread reads the clock first and takes the lock
//   later. A switch may come in between, and then the time it read no longer
//   belongs to the wheel.
//
// Time is counted in scheduler ticks. A clock shows `now` plus its own offset.
// Thread 0 starts the timer, which is the state timeout of a machine. Threads 1
// and 2 switch the clock. A switch that finds the timer in the queue reads the
// clock once more and files the queue itself.
//
// | spec | Rust |
// |---|---|
// | `startTimer` | `schedule_fsm_message` up to the clock read of the wheel (`SchedulerInner::on_wheel_now`) |
// | `switchClock` | `SharedTables::set_clock`, up to the clock read of `take_over_from_thread` if the queue is not empty |
// | `file` | the filing under the wheel's lock (`SchedulerInner::file_queue`) |
// | `generation` | `SchedulerInner::clock_generation` |
//
// `file` with an old generation changes nothing, and the thread reads the clock
// that is installed now. Every step that does not end in a clock read ends with
// a drive. A drive files the queue too and fires what is due.
//
// Not modeled: two switches that overlap, or a pause between the two clock reads
// of one (`clock_switch.qnt`), a timer without delay, a cancel, closing the
// system, and a clock that goes backwards.
//
// Rust-specific transitions (docs/guides/testing-and-verification.md 4.1): a
// thread that holds a `Reading` is the in-flight state. The task of the timer
// only sends a message, so it calls back into neither the wheel nor the clock.
//
// Broken steps, the negative controls:
// - `bugFileStale`: files the queue without comparing the generation. This is
//   the order before #2486. It breaks `neverEarly` and `countsFromTheFiling`.
// - `bugSwitchKeepsTheDeadline`: the deadline of a filed timer stays a time of
//   the replaced clock. It breaks all three invariants.
module clock_switch_timer_start {
  // The time a thread has read for the wheel, and the generation of the clock.
  type Reading = { held: bool, generation: int, at: int }

  pure val STARTER = 0
  pure val SWITCHING = Set(1, 2)
  pure val DELAYS = Set(1, 2, 4)
  pure val MAX_NOW = 8
  pure val MAX_SWITCHES = 3
  pure val NOT_HELD: Reading = { held: false, generation: 0, at: 0 }
  // Clock 0 is installed first. Thread `t` installs clock `t`.
  pure def offsetOf(clock: int): int = if (clock == 0) 5 else if (clock == 1) 0 else 9

  var now: int
  var installed: int
  var generation: int
  var readings: int -> Reading
  // The timer is not there ("none"), is in the queue, waits on the wheel for its
  // `deadline`, or has fired.
  var phase: str
  var askedAt: int
  var delay: int
  var filedAt: int
  var deadline: int
  var firedAt: int
  var lastAction: str

  // What the installed clock shows.
  def shown: int = now + offsetOf(installed)

  action init = all {
    now' = 0,
    installed' = 0,
    generation' = 0,
    readings' = SWITCHING.union(Set(STARTER)).mapBy(_ => NOT_HELD),
    phase' = "none",
    askedAt' = 0,
    delay' = 0,
    filedAt' = 0,
    deadline' = 0,
    firedAt' = -1,
    lastAction' = "init",
  }

  // One tick passes, and a drive follows. It files the queue, or it fires the
  // timer that is due. A delay is one tick at least, so it does not do both.
  action elapse: bool = all {
    now < MAX_NOW,
    val fires = phase == "waiting" and deadline <= shown + 1
    all {
      phase' = if (phase == "queued") "waiting" else if (fires) "fired" else phase,
      firedAt' = if (fires) now + 1 else firedAt,
    },
    filedAt' = if (phase == "queued") now + 1 else filedAt,
    deadline' = if (phase == "queued") shown + 1 + delay else deadline,
    now' = now + 1,
    installed' = installed,
    generation' = generation,
    readings' = readings,
    askedAt' = askedAt,
    delay' = delay,
    lastAction' = "elapse",
  }

  action startTimer(ticks: int): bool = all {
    phase == "none",
    phase' = "queued",
    askedAt' = now,
    delay' = ticks,
    readings' = readings.set(STARTER, { held: true, generation: generation, at: shown }),
    now' = now,
    installed' = installed,
    generation' = generation,
    filedAt' = filedAt,
    deadline' = deadline,
    firedAt' = firedAt,
    lastAction' = "startTimer",
  }

  // `moves`: what is left of the delay of a filed timer does not change.
  action switchWith(t: int, moves: bool, label: str): bool = all {
    not(readings.get(t).held),
    generation < MAX_SWITCHES,
    installed' = t,
    generation' = generation + 1,
    deadline' = if (moves and phase == "waiting") deadline + offsetOf(t) - offsetOf(installed) else deadline,
    readings' =
      if (phase == "queued") readings.set(t, { held: true, generation: generation + 1, at: now + offsetOf(t) })
      else readings,
    now' = now,
    phase' = phase,
    askedAt' = askedAt,
    delay' = delay,
    filedAt' = filedAt,
    firedAt' = firedAt,
    lastAction' = label,
  }

  action switchClock(t: int): bool = switchWith(t, true, "switchClock")
  action bugSwitchKeepsTheDeadline(t: int): bool = switchWith(t, false, "bugSwitchKeepsTheDeadline")

  // `stale`: a time that belongs to a replaced clock is good enough.
  action fileWith(t: int, stale: bool, label: str): bool = {
    val reading = readings.get(t)
    val ends = stale or reading.generation == generation
    val files = ends and phase == "queued"
    val fires = files and reading.at + delay <= shown
    all {
      reading.held,
      readings' = readings.set(t, if (ends) NOT_HELD else { held: true, generation: generation, at: shown }),
      phase' = if (fires) "fired" else if (files) "waiting" else phase,
      deadline' = if (files) reading.at + delay else deadline,
      filedAt' = if (files) now else filedAt,
      firedAt' = if (fires) now else firedAt,
      now' = now,
      installed' = installed,
      generation' = generation,
      askedAt' = askedAt,
      delay' = delay,
      lastAction' = label,
    }
  }

  action file(t: int): bool = fileWith(t, false, "file")
  action bugFileStale(t: int): bool = fileWith(t, true, "bugFileStale")

  action step = {
    nondet t = SWITCHING.oneOf()
    nondet ticks = DELAYS.oneOf()
    nondet filing = SWITCHING.union(Set(STARTER)).oneOf()
    any { elapse, startTimer(ticks), switchClock(t), file(filing) }
  }

  action stepBugFileStale = {
    nondet t = SWITCHING.oneOf()
    nondet ticks = DELAYS.oneOf()
    nondet filing = SWITCHING.union(Set(STARTER)).oneOf()
    any { elapse, startTimer(ticks), switchClock(t), bugFileStale(filing) }
  }

  action stepBugSwitchKeepsTheDeadline = {
    nondet t = SWITCHING.oneOf()
    nondet ticks = DELAYS.oneOf()
    nondet filing = SWITCHING.union(Set(STARTER)).oneOf()
    any { elapse, startTimer(ticks), bugSwitchKeepsTheDeadline(t), file(filing) }
  }

  // The timer does not fire before its delay has passed.
  val neverEarly = phase == "fired" implies firedAt >= askedAt + delay
  // The timer is filed by the next drive at the latest, and then it waits for its
  // delay, whichever clock is installed meanwhile.
  val countsFromTheFiling = and {
    Set("waiting", "fired").contains(phase) implies filedAt >= askedAt and filedAt <= askedAt + 1,
    phase == "waiting" implies now + deadline - shown == filedAt + delay,
    phase == "fired" implies firedAt == filedAt + delay,
  }
  // A drive leaves nothing due behind.
  val nothingOverdue = phase == "waiting" implies deadline > shown
  val invariant = neverEarly and countsFromTheFiling and nothingOverdue

  // Reachability witnesses, checked as violated invariants.
  val filedNow = lastAction == "file" and phase == "waiting" and filedAt == now
  val sawTheStartReadAgain = lastAction == "file" and phase == "queued" and readings.get(STARTER).held
  val sawTheStartFileAfterASwitch =
    filedNow and not(readings.get(STARTER).held) and SWITCHING.exists(t => readings.get(t).held)
  val sawTheSwitchFile = filedNow and readings.get(STARTER).held
  // The thread holds the time of a clock that it did not install.
  val sawASwitchReadAgain =
    SWITCHING.exists(t => and {
      readings.get(t).held,
      installed != t,
      readings.get(t).generation == generation,
    })
  val sawTheDriveFile = lastAction == "elapse" and phase == "waiting" and filedAt == now
  val sawATimerFireAfterTwoSwitches = lastAction == "elapse" and firedAt == now and generation > 1

  // Clock 0 shows 5. Thread 1 installs clock 1, which shows 0, and thread 0 reads
  // that clock before it files the timer.
  run aTimerThatASwitchOvertakesKeepsItsDelayTest =
    init
      .then(startTimer(2))
      .expect(readings.get(STARTER).at == 5)
      .then(switchClock(1))
      .expect(phase == "queued" and readings.get(1).held)
      .then(file(STARTER))
      .expect(phase == "queued" and readings.get(STARTER) == { held: true, generation: 1, at: 0 })
      .then(file(STARTER))
      .expect(phase == "waiting" and deadline == 2 and invariant)
      .then(file(1))
      .then(2.reps(_ => elapse))
      .expect(firedAt == 2 and invariant)

  run aSwitchFilesWhatIsInTheQueueTest =
    init
      .then(startTimer(2))
      .then(switchClock(2))
      .then(file(2))
      .expect(phase == "waiting" and deadline == 11 and readings.get(STARTER).held and invariant)
      .then(file(STARTER))
      .then(file(STARTER))
      .then(2.reps(_ => elapse))
      .expect(firedAt == 2 and invariant)

  run aDriveFilesWhatIsInTheQueueTest =
    init
      .then(startTimer(2))
      .then(elapse)
      .expect(phase == "waiting" and filedAt == 1 and deadline == 8 and invariant)
      .then(file(STARTER))
      .then(2.reps(_ => elapse))
      .expect(firedAt == 3 and invariant)

  run aSwitchMovesAFiledTimerTest =
    init
      .then(startTimer(2))
      .then(file(STARTER))
      .then(switchClock(2))
      .expect(deadline == 11 and not(readings.get(2).held) and invariant)
      .then(2.reps(_ => elapse))
      .expect(firedAt == 2 and invariant)

  run bugFileStaleFiresEarlyTest =
    init
      .then(startTimer(2))
      .then(switchClock(2))
      .then(bugFileStale(STARTER))
      .expect(firedAt == 0 and not(neverEarly) and not(countsFromTheFiling))

  run bugFileStaleFiresLateTest =
    init
      .then(startTimer(2))
      .then(switchClock(1))
      .then(bugFileStale(STARTER))
      .expect(phase == "waiting" and deadline == 7 and not(countsFromTheFiling))

  run bugSwitchKeepsTheDeadlineLeavesADueTimerTest =
    init
      .then(startTimer(4))
      .then(file(STARTER))
      .then(bugSwitchKeepsTheDeadline(2))
      .expect(phase == "waiting" and deadline == shown and not(nothingOverdue))
      .then(elapse)
      .expect(firedAt == 1 and not(neverEarly))

  run bugSwitchKeepsTheDeadlineFiresLateTest =
    init
      .then(startTimer(2))
      .then(file(STARTER))
      .then(bugSwitchKeepsTheDeadline(1))
      .then(2.reps(_ => elapse))
      .expect(phase == "waiting" and not(countsFromTheFiling))
}
