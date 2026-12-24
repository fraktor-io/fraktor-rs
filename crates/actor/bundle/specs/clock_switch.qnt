// SPDX-License-Identifier: Apache-2.0
// spec-kind: impl

// Two threads that replace the clock of one system while reservations wait,
// with the clock reads and the switch as separate steps (#2301).
//
// Pekko v2.0.0, actor/src/main/scala/org/apache/pekko/actor:
// - LightArrayRevolverScheduler.scala:103 (`clock`) and 218 (`start`): a
//   subclass may override the clock, as SchedulerSpec.scala:812 does, but
//   nothing replaces the clock of a running scheduler, and `start` never moves.
// - LightArrayRevolverScheduler.scala:285-305 (`checkQueue`) and 331-369
//   (`nextTick`): a task never runs before its delay has passed on that clock.
//   A timer thread that dies is started again with the same `start` and wheel
//   (307-329), so a failure moves no reservation either.
// - FSM.scala:141-150 and 901-904, dungeon/ReceiveTimeout.scala:74-78 and
//   pattern/AskSupport.scala:728 (each ask of a scatter-gather): all of them
//   reserve with the scheduler and read no clock of their own.
//
// What differs from Pekko on purpose:
// - Pekko cannot switch a clock while it runs, so `readInstalled`, `readOwn` and `install` have
//   no counterpart. Here a platform or a test may install a clock, and what a
//   waiting reservation keeps is the delay that is left. The spec of a switch
//   is written from the Rust path (`SharedTables::set_clock`).
// - An installed clock is code from outside the executor and must not run
//   under the executor's lock. A switch therefore reads the installed clock,
//   then its own, and takes the lock last. Another switch may come in between,
//   and then the time read no longer belongs to the installed clock.
//
// Time is counted in scheduler ticks. A clock shows `now` plus its own offset.
// `deadline` is on the installed clock, as in Rust. It stands for what a switch
// moves: the tasks on the wheel, the timers of a machine among them, the receive
// timeouts and the scatter-gather timeouts. The replay reserves one of each, with
// a machine's state timeout beside the other task, and compares all four with
// `firedAt`.
//
// | spec | Rust |
// |---|---|
// | `readInstalled` | `set_clock` up to its first clock read: `clock_sample`, then the installed clock |
// | `readOwn` | the read of the clock to install |
// | `install` | the closure `set_clock` runs under the executor's lock |
// | `generation` | `ExecutorState::clock_generation` |
//
// `install` with an old generation changes nothing, and the thread reads the
// clock that is installed now. Every step but a clock read ends with a look
// for due reservations.
//
// A pause between the two reads of a switch makes the reservations late by its
// length (`heldBack`), never early. Two clocks cannot be read at one instant.
//
// Not modeled: a reservation made after a switch and one whose own clock read is
// overtaken by a switch (`clock_switch_timer_start.qnt`), closing the system, and
// a clock that goes backwards.
//
// Rust-specific transitions (docs/guides/testing-and-verification.md 4.1): the
// in-flight states are `"installedRead"` and `"ownRead"`. The replaced clock is
// dropped after the lock is released, and no callback runs in the switch.
//
// Broken step, the negative control of `neverEarly` and `onlyHeldBack`:
// - `bugInstallStale`: installs without comparing the generation. This is the
//   order before #2301.
module clock_switch {
  type Switch = { phase: str, generation: int, previous: int, readAt: int, own: int, ownAt: int }

  pure val THREADS = Set(1, 2)
  pure val DELAYS = Set(1, 2, 4)
  pure val MAX_NOW = 8
  pure val MAX_SWITCHES = 3
  pure val IDLE: Switch = { phase: "idle", generation: 0, previous: 0, readAt: 0, own: 0, ownAt: 0 }
  // Clock 0 is installed first; thread `t` installs clock `t`.
  pure def offsetOf(clock: int): int = if (clock == 0) 5 else if (clock == 1) 0 else 9

  pure def maxOf(a: int, b: int): int = if (a > b) a else b

  var now: int
  var installed: int
  var generation: int
  var switch1: Switch
  var switch2: Switch
  // The reservations: none, waiting for `deadline`, or fired.
  var phase: str
  var deadline: int
  // When the reservations are due with no pause inside a switch.
  var due: int
  var heldBack: int
  var firedAt: int
  var lastAction: str

  def switchOf(t: int): Switch = if (t == 1) switch1 else switch2
  def readingOf(clock: int): int = now + offsetOf(clock)

  action init = all {
    now' = 0,
    installed' = 0,
    generation' = 0,
    switch1' = IDLE,
    switch2' = IDLE,
    phase' = "none",
    deadline' = 0,
    due' = 0,
    heldBack' = 0,
    firedAt' = -1,
    lastAction' = "init",
  }

  // The look for due reservations at the time `at`, where the installed clock
  // shows `reading`.
  action look(at: int, reading: int, moved: int): bool = {
    val fires = phase == "waiting" and moved <= reading
    all {
      phase' = if (fires) "fired" else phase,
      firedAt' = if (fires) at else firedAt,
      deadline' = moved,
    }
  }

  action setSwitch(t: int, value: Switch): bool = all {
    switch1' = if (t == 1) value else switch1,
    switch2' = if (t == 2) value else switch2,
  }

  action arm(delay: int): bool = all {
    phase == "none",
    generation == 0,
    phase' = "waiting",
    deadline' = readingOf(installed) + delay,
    due' = now + delay,
    now' = now,
    installed' = installed,
    generation' = generation,
    switch1' = switch1,
    switch2' = switch2,
    heldBack' = heldBack,
    firedAt' = firedAt,
    lastAction' = "arm",
  }

  action elapse: bool = all {
    now < MAX_NOW,
    now' = now + 1,
    look(now + 1, readingOf(installed) + 1, deadline),
    installed' = installed,
    generation' = generation,
    switch1' = switch1,
    switch2' = switch2,
    due' = due,
    heldBack' = heldBack,
    lastAction' = "elapse",
  }

  def firstRead: Switch =
    { phase: "installedRead", generation: generation, previous: readingOf(installed), readAt: now, own: 0, ownAt: 0 }

  action readInstalled(t: int): bool = all {
    switchOf(t).phase == "idle",
    generation < MAX_SWITCHES,
    setSwitch(t, firstRead),
    now' = now,
    installed' = installed,
    generation' = generation,
    phase' = phase,
    deadline' = deadline,
    due' = due,
    heldBack' = heldBack,
    firedAt' = firedAt,
    lastAction' = "readInstalled",
  }

  action readOwn(t: int): bool = all {
    switchOf(t).phase == "installedRead",
    setSwitch(t, { ...switchOf(t), phase: "ownRead", own: readingOf(t), ownAt: now }),
    now' = now,
    installed' = installed,
    generation' = generation,
    phase' = phase,
    deadline' = deadline,
    due' = due,
    heldBack' = heldBack,
    firedAt' = firedAt,
    lastAction' = "readOwn",
  }

  action replaceWith(t: int, label: str): bool = {
    val switch = switchOf(t)
    all {
      installed' = t,
      generation' = generation + 1,
      setSwitch(t, IDLE),
      look(now, readingOf(t), switch.own + maxOf(deadline - switch.previous, 0)),
      heldBack' = if (phase == "waiting") heldBack + switch.ownAt - switch.readAt else heldBack,
      now' = now,
      due' = due,
      lastAction' = label,
    }
  }

  action install(t: int): bool = all {
    switchOf(t).phase == "ownRead",
    if (switchOf(t).generation == generation) replaceWith(t, "install")
    else all {
      setSwitch(t, firstRead),
      look(now, readingOf(installed), deadline),
      now' = now,
      installed' = installed,
      generation' = generation,
      due' = due,
      heldBack' = heldBack,
      lastAction' = "install",
    },
  }

  action bugInstallStale(t: int): bool = all {
    switchOf(t).phase == "ownRead",
    replaceWith(t, "bugInstallStale"),
  }

  action step = {
    nondet t = THREADS.oneOf()
    nondet delay = DELAYS.oneOf()
    any { arm(delay), elapse, readInstalled(t), readOwn(t), install(t) }
  }

  action stepBugInstallStale = {
    nondet t = THREADS.oneOf()
    nondet delay = DELAYS.oneOf()
    any { arm(delay), elapse, readInstalled(t), readOwn(t), bugInstallStale(t) }
  }

  // No reservation fires before its delay has passed.
  val neverEarly = phase == "fired" implies firedAt >= due
  // What is left of the delay changes only by a pause between the two reads of
  // a switch that was installed.
  val onlyHeldBack = and {
    phase == "waiting" implies now + deadline - readingOf(installed) == due + heldBack,
    phase == "fired" implies firedAt == due + heldBack,
  }
  // A look leaves nothing due behind.
  val nothingOverdue = phase == "waiting" implies deadline > readingOf(installed)
  val invariant = neverEarly and onlyHeldBack and nothingOverdue

  // Reachability witnesses, checked as violated invariants.
  val sawRetry = lastAction == "install" and (switch1.phase == "installedRead" or switch2.phase == "installedRead")
    and phase == "waiting"
  val sawFiredAfterTwoSwitches = phase == "fired" and generation >= 2 and lastAction == "elapse"

  // Both threads read clock 0, which shows 5. Thread 1 installs clock 1, which
  // shows 0. Thread 2 finds a new generation and reads clock 1 instead.
  run overlappingSwitchesKeepTheDelayTest =
    init
      .then(arm(2))
      .then(readInstalled(1))
      .then(readInstalled(2))
      .then(readOwn(1))
      .then(readOwn(2))
      .then(install(1))
      .expect(deadline == 2 and invariant)
      .then(install(2))
      .expect(installed == 1 and switch2.phase == "installedRead" and switch2.previous == 0 and invariant)
      .then(readOwn(2))
      .then(install(2))
      .expect(installed == 2 and deadline == 11 and phase == "waiting" and invariant)
      .then(elapse)
      .expect(phase == "waiting")
      .then(elapse)
      .expect(firedAt == 2 and invariant)

  run aPauseBetweenTheReadsOnlyDelaysTest =
    init
      .then(arm(2))
      .then(readInstalled(1))
      .then(elapse)
      .then(readOwn(1))
      .then(install(1))
      .expect(heldBack == 1 and phase == "waiting" and invariant)
      .then(elapse)
      .then(elapse)
      .expect(firedAt == 3 and invariant)

  run bugInstallStaleFiresEarlyTest =
    init
      .then(arm(2))
      .then(readInstalled(1))
      .then(readInstalled(2))
      .then(readOwn(1))
      .then(readOwn(2))
      .then(bugInstallStale(1))
      .then(bugInstallStale(2))
      .expect(firedAt == 0 and not(neverEarly) and not(onlyHeldBack))

  run bugInstallStaleFiresLateTest =
    init
      .then(arm(2))
      .then(readInstalled(1))
      .then(readInstalled(2))
      .then(readOwn(1))
      .then(readOwn(2))
      .then(bugInstallStale(2))
      .then(bugInstallStale(1))
      .expect(phase == "waiting" and deadline == 6 and not(onlyHeldBack))
}
