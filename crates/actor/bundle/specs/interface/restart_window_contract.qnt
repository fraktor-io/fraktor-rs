// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2009-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

// Supervision restart-window semantics (#1542), derived clean-room from
// Apache Pekko v2.0.0:
// - actor/src/main/scala/org/apache/pekko/actor/FaultHandling.scala:47-87
//   (ChildRestartStats.requestRestartPermission, retriesInWindowOkay)
// - actor-tests/src/test/scala/org/apache/pekko/actor/RestartStrategySpec.scala:42-276
//
// Pekko v2.0.0 rules for (maxNrOfRetries, withinTimeRange):
//   1. (Some(r), _) if r < 1  => false (no restarts allowed; stops on 1st failure)
//   2. (Some(r), None)        => count += 1; count <= r (lifetime cap, never resets)
//   3. (x, Some(win))         => retriesInWindowOkay(x.getOrElse(1), win):
//      - first failure initializes windowStart = now
//      - insideWindow = (now - windowStart) <= win  (inclusive boundary)
//      - if insideWindow: count += 1; allowed = (count <= retries)
//      - else: count = 1; windowStart = now; allowed = true
//   4. (None, None)           => true (immortal; unlimited restarts)
//
// Broken modes (negative controls):
//   StrictWindowBoundary : uses `<` instead of `<=` on (now - windowStart <= win)
//   NoWindowReset        : never resets count/windowStart after (now - windowStart > win)
//   WindowOnlyUnlimited  : treats (None, Some(win)) as unlimited instead of 1 retry
//   ZeroRetriesAllowsOne : allows 1 restart when maxNrOfRetries == Some(0)
//   ResetWithoutWindow   : resets count after time advances even when withinTimeRange == None
//   ImmortalCapsAtOne    : caps (None, None) at 1 retry instead of unlimited restarts
//   DeadRevives          : allows a stopped child to crash again and revive
module restart_window {
  type Retries = Unlimited | Bounded(int)
  type Window = NoWindow | Within(int)
  type Decision = Restarted | Stopped

  type Mode =
    | Fixed
    | StrictWindowBoundary
    | NoWindowReset
    | WindowOnlyUnlimited
    | ZeroRetriesAllowsOne
    | ResetWithoutWindow
    | ImmortalCapsAtOne
    | DeadRevives

  type StepResult = {
    allowed: bool,
    count: int,
    windowStart: int,
    windowStarted: bool,
  }

  type FailEvent = {
    time: int,
    prevCount: int,
    prevWindowStart: int,
    prevWindowStarted: bool,
    decision: Decision,
    countAfter: int,
    windowStartAfter: int,
    windowStartedAfter: bool,
  }

  type World = {
    mode: Mode,
    maxRetries: Retries,
    window: Window,
    now: int,
    windowStart: int,
    windowStarted: bool,
    count: int,
    alive: bool,
    restarts: int,
    stops: int,
    // The last failure, if any. The invariants are checked in every state,
    // so checking the last failure checks each one once; keeping only the
    // last keeps Apalache's check small (#1542).
    hasLast: bool,
    last: FailEvent,
  }

  var w: World

  // Reference Pekko v2.0.0 ChildRestartStats.requestRestartPermission
  // (FaultHandling.scala:56-86).
  pure def expectedPermission(
      maxRetries: Retries,
      window: Window,
      prevCount: int,
      prevWindowStart: int,
      prevWindowStarted: bool,
      t: int
  ): StepResult =
    match maxRetries {
      | Bounded(r) =>
        if (r < 1) {
          allowed: false,
          count: prevCount,
          windowStart: prevWindowStart,
          windowStarted: prevWindowStarted,
        } else {
          match window {
            | NoWindow =>
              val nextCount = prevCount + 1
              {
                allowed: nextCount <= r,
                count: nextCount,
                windowStart: prevWindowStart,
                windowStarted: prevWindowStarted,
              }
            | Within(win) =>
              val wStart = if (not(prevWindowStarted)) t else prevWindowStart
              val inside = (t - wStart) <= win
              if (inside) {
                val nextCount = prevCount + 1
                {
                  allowed: nextCount <= r,
                  count: nextCount,
                  windowStart: wStart,
                  windowStarted: true,
                }
              } else {
                {
                  allowed: true,
                  count: 1,
                  windowStart: t,
                  windowStarted: true,
                }
              }
          }
        }
      | Unlimited =>
        match window {
          | NoWindow => {
              allowed: true,
              count: prevCount,
              windowStart: prevWindowStart,
              windowStarted: prevWindowStarted,
            }
          | Within(win) =>
            val wStart = if (not(prevWindowStarted)) t else prevWindowStart
            val inside = (t - wStart) <= win
            if (inside) {
              val nextCount = prevCount + 1
              {
                allowed: nextCount <= 1,
                count: nextCount,
                windowStart: wStart,
                windowStarted: true,
              }
            } else {
              {
                allowed: true,
                count: 1,
                windowStart: t,
                windowStarted: true,
              }
            }
        }
    }

  // Model transition including broken-mode injections.
  pure def computePermission(x: World): StepResult =
    match x.maxRetries {
      | Bounded(r) =>
        if (r < 1) {
          if (x.mode == ZeroRetriesAllowsOne) {
            val nextCount = x.count + 1
            {
              allowed: nextCount <= 1,
              count: nextCount,
              windowStart: x.windowStart,
              windowStarted: x.windowStarted,
            }
          } else {
            {
              allowed: false,
              count: x.count,
              windowStart: x.windowStart,
              windowStarted: x.windowStarted,
            }
          }
        } else {
          match x.window {
            | NoWindow =>
              if (x.mode == ResetWithoutWindow and x.windowStarted and (x.now - x.windowStart) > 2) {
                {
                  allowed: true,
                  count: 1,
                  windowStart: x.now,
                  windowStarted: true,
                }
              } else {
                val nextCount = x.count + 1
                val wStart = if (not(x.windowStarted)) x.now else x.windowStart
                {
                  allowed: nextCount <= r,
                  count: nextCount,
                  windowStart: if (x.mode == ResetWithoutWindow) wStart else x.windowStart,
                  windowStarted: if (x.mode == ResetWithoutWindow) true else x.windowStarted,
                }
              }
            | Within(win) =>
              val wStart = if (not(x.windowStarted)) x.now else x.windowStart
              val inside =
                if (x.mode == StrictWindowBoundary) (x.now - wStart) < win
                else (x.now - wStart) <= win
              if (inside or x.mode == NoWindowReset) {
                val nextCount = x.count + 1
                {
                  allowed: nextCount <= r,
                  count: nextCount,
                  windowStart: wStart,
                  windowStarted: true,
                }
              } else {
                {
                  allowed: true,
                  count: 1,
                  windowStart: x.now,
                  windowStarted: true,
                }
              }
          }
        }
      | Unlimited =>
        match x.window {
          | NoWindow =>
            if (x.mode == ImmortalCapsAtOne) {
              val nextCount = x.count + 1
              {
                allowed: nextCount <= 1,
                count: nextCount,
                windowStart: x.windowStart,
                windowStarted: x.windowStarted,
              }
            } else {
              {
                allowed: true,
                count: x.count,
                windowStart: x.windowStart,
                windowStarted: x.windowStarted,
              }
            }
          | Within(win) =>
            if (x.mode == WindowOnlyUnlimited) {
              val wStart = if (not(x.windowStarted)) x.now else x.windowStart
              {
                allowed: true,
                count: x.count + 1,
                windowStart: wStart,
                windowStarted: true,
              }
            } else {
              val wStart = if (not(x.windowStarted)) x.now else x.windowStart
              val inside =
                if (x.mode == StrictWindowBoundary) (x.now - wStart) < win
                else (x.now - wStart) <= win
              if (inside or x.mode == NoWindowReset) {
                val nextCount = x.count + 1
                {
                  allowed: nextCount <= 1,
                  count: nextCount,
                  windowStart: wStart,
                  windowStarted: true,
                }
              } else {
                {
                  allowed: true,
                  count: 1,
                  windowStart: x.now,
                  windowStarted: true,
                }
              }
            }
        }
    }

  pure def applyCrash(x: World): World = {
    val res = computePermission(x)
    val dec = if (res.allowed) Restarted else Stopped
    val ev = {
      time: x.now,
      prevCount: x.count,
      prevWindowStart: x.windowStart,
      prevWindowStarted: x.windowStarted,
      decision: dec,
      countAfter: res.count,
      windowStartAfter: res.windowStart,
      windowStartedAfter: res.windowStarted,
    }
    {
      ...x,
      count: res.count,
      windowStart: res.windowStart,
      windowStarted: res.windowStarted,
      alive: res.allowed,
      restarts: x.restarts + (if (res.allowed) 1 else 0),
      stops: x.stops + (if (res.allowed) 0 else 1),
      hasLast: true,
      last: ev,
    }
  }

  action initWith(mode: Mode, maxRetries: Retries, window: Window): bool =
    w' = {
      mode: mode,
      maxRetries: maxRetries,
      window: window,
      now: 1,
      windowStart: 0,
      windowStarted: false,
      count: 0,
      alive: true,
      restarts: 0,
      stops: 0,
      hasLast: false,
      last: {
        time: 0, prevCount: 0, prevWindowStart: 0, prevWindowStarted: false,
        decision: Restarted, countAfter: 0, windowStartAfter: 0, windowStartedAfter: false,
      },
    }

  action init = {
    nondet r = oneOf(Set(Unlimited, Bounded(0), Bounded(1), Bounded(2)))
    nondet win = oneOf(Set(NoWindow, Within(2), Within(4)))
    initWith(Fixed, r, win)
  }

  action tick(delta: int): bool = all {
    delta >= 1,
    w.now + delta <= 25,
    w' = { ...w, now: w.now + delta },
  }

  action crash: bool = all {
    w.alive or w.mode == DeadRevives,
    w' = applyCrash(w),
  }

  // Pekko's finishTerminate runs postStop before detaching the cell
  // (dungeon/FaultHandling.scala:247-276, dispatch/AbstractDispatcher.scala:280-286).
  action stopAgain: bool = all {
    not(w.alive),
    w' = w,
  }

  action step = any {
    { nondet d = oneOf(Set(1, 2, 3)) tick(d) },
    crash,
    stopAgain,
  }

  // --- Invariants ---

  // 1. maxNrOfRetries < 1 never permits any restart (FaultHandling.scala:58).
  val zeroRetriesNeverRestarts = match w.maxRetries {
    | Bounded(r) => (r < 1) implies w.restarts == 0
    | Unlimited => true
  }

  // 2. (None, None) is immortal and never stops (FaultHandling.scala:61, RestartStrategySpec:90).
  val immortalNeverStops =
    (w.maxRetries == Unlimited and w.window == NoWindow) implies (w.alive and w.stops == 0)

  // 3. (Some(r), None) has a lifetime cap of r restarts and never resets (FaultHandling.scala:59, RestartStrategySpec:172).
  val lifetimeBoundWithoutWindow = match w.maxRetries {
    | Bounded(r) =>
      (r >= 1 and w.window == NoWindow) implies (
        w.restarts <= r and (w.stops == 1 implies w.restarts == r)
      )
    | Unlimited => true
  }

  // 4. (None, Some(win)) defaults to 1 retry per window (FaultHandling.scala:60, RestartStrategySpec:223).
  val windowOnlyDefaultsToOne = match w.window {
    | Within(win) =>
      (w.maxRetries == Unlimited and w.hasLast) implies {
        val ev = w.last
        val exp = expectedPermission(Unlimited, Within(win), ev.prevCount, ev.prevWindowStart, ev.prevWindowStarted, ev.time)
        (ev.decision == Restarted) == exp.allowed
      }
    | NoWindow => true
  }

  // 5. Every failure event matches Pekko's ChildRestartStats transition (inclusive <= boundary and window reset).
  val windowBoundaryAndResetMatchPekko = w.hasLast implies {
    val ev = w.last
    val exp = expectedPermission(w.maxRetries, w.window, ev.prevCount, ev.prevWindowStart, ev.prevWindowStarted, ev.time)
    and {
      (ev.decision == Restarted) == exp.allowed,
      ev.countAfter == exp.count,
      ev.windowStartAfter == exp.windowStart,
      ev.windowStartedAfter == exp.windowStarted,
    }
  }

  // 6. Once stopped, the child stays dead and stops at most once.
  val deadStaysDead = w.stops <= 1 and (not(w.alive) == (w.stops == 1))

  val invariant = and {
    zeroRetriesNeverRestarts,
    immortalNeverStops,
    lifetimeBoundWithoutWindow,
    windowOnlyDefaultsToOne,
    windowBoundaryAndResetMatchPekko,
    deadStaysDead,
  }

  // --- Positive Witnesses (RestartStrategySpec.scala + boundary/zero cases) ---

  // RestartStrategySpec.scala:42: maxNrOfRetries = 2, withinTimeRange = 1s -> 2 restarts, 3rd stops.
  run staysDeadAfterMaxRestartsWithinWindowTest =
    initWith(Fixed, Bounded(2), Within(4))
      .then(crash)
      .then(tick(1))
      .then(crash)
      .then(tick(1))
      .then(crash)
      .expect(and {
        invariant,
        not(w.alive),
        w.restarts == 2,
        w.stops == 1,
      })

  // RestartStrategySpec.scala:90: (None, None) -> immortal across repeated crashes and ticks.
  run immortalWithoutMaxOrWindowTest =
    initWith(Fixed, Unlimited, NoWindow)
      .then(crash)
      .then(crash)
      .then(tick(3))
      .then(crash)
      .then(crash)
      .expect(and {
        invariant,
        w.alive,
        w.restarts == 4,
        w.stops == 0,
      })

  // RestartStrategySpec.scala:114: maxNrOfRetries = 2, withinTimeRange = 2 -> 2 crashes,
  // advance past window (delta 3 > 2), 3rd crash resets window and restarts.
  run restartsAfterWindowExpiresTest =
    initWith(Fixed, Bounded(2), Within(2))
      .then(crash)
      .then(tick(1))
      .then(crash)
      .then(tick(3))
      .then(crash)
      .expect(and {
        invariant,
        w.alive,
        w.restarts == 3,
        w.count == 1,
        w.windowStart == 5,
      })

  // RestartStrategySpec.scala:172: maxNrOfRetries = 2, withinTimeRange = None ->
  // 2 crashes restart, time advances, 3rd crash still stops (no window reset).
  run stopsAfterMaxRetriesWithoutWindowTest =
    initWith(Fixed, Bounded(2), NoWindow)
      .then(crash)
      .then(crash)
      .then(tick(5))
      .then(crash)
      .expect(and {
        invariant,
        not(w.alive),
        w.restarts == 2,
        w.stops == 1,
      })

  // RestartStrategySpec.scala:223: maxNrOfRetries = None, withinTimeRange = 4 ->
  // defaults to 1 retry; 1st restarts, 2nd within window stops.
  run windowOnlyDefaultsToOneRetryTest =
    initWith(Fixed, Unlimited, Within(4))
      .then(crash)
      .then(tick(2))
      .then(crash)
      .expect(and {
        invariant,
        not(w.alive),
        w.restarts == 1,
        w.stops == 1,
      })

  // FaultHandling.scala:73: inclusive boundary (now - windowStart) <= window stays inside window.
  run boundaryIsInclusiveTest =
    initWith(Fixed, Bounded(1), Within(2))
      .then(crash)
      .then(tick(2))
      .then(crash)
      .expect(and {
        invariant,
        not(w.alive),
        w.restarts == 1,
        w.stops == 1,
      })

  // FaultHandling.scala:58: maxNrOfRetries = 0 stops immediately on first failure.
  run zeroRetriesStopsImmediatelyTest =
    initWith(Fixed, Bounded(0), Within(4))
      .then(crash)
      .expect(and {
        invariant,
        not(w.alive),
        w.restarts == 0,
        w.stops == 1,
      })

  run stoppedChildStopsOnlyOnceTest =
    initWith(Fixed, Bounded(0), Within(4))
      .then(crash)
      .expect(invariant and not(w.alive) and w.stops == 1)
      .then(stopAgain)
      .expect(invariant and not(w.alive) and w.stops == 1)

  // --- Negative Controls (Broken Modes) ---

  // StrictWindowBoundary: `<` resets prematurely when (now - windowStart) == window.
  run strictWindowBoundaryViolatesInvariantTest =
    initWith(StrictWindowBoundary, Bounded(1), Within(2))
      .then(crash)
      .then(tick(2))
      .then(crash)
      .expect(w.alive and not(windowBoundaryAndResetMatchPekko) and not(invariant))

  // NoWindowReset: fails to reset after window expires, stopping prematurely.
  run noWindowResetViolatesInvariantTest =
    initWith(NoWindowReset, Bounded(2), Within(2))
      .then(crash)
      .then(tick(1))
      .then(crash)
      .then(tick(3))
      .then(crash)
      .expect(not(w.alive) and not(windowBoundaryAndResetMatchPekko) and not(invariant))

  // WindowOnlyUnlimited: treats (None, Some(win)) as unlimited instead of 1 retry.
  run windowOnlyUnlimitedViolatesInvariantTest =
    initWith(WindowOnlyUnlimited, Unlimited, Within(4))
      .then(crash)
      .then(tick(1))
      .then(crash)
      .expect(w.alive and not(windowOnlyDefaultsToOne) and not(invariant))

  // ZeroRetriesAllowsOne: allows 1 restart when maxNrOfRetries == 0.
  run zeroRetriesAllowsOneViolatesInvariantTest =
    initWith(ZeroRetriesAllowsOne, Bounded(0), Within(4))
      .then(crash)
      .expect(w.alive and not(zeroRetriesNeverRestarts) and not(invariant))

  // ResetWithoutWindow: resets retry count after time passes despite withinTimeRange == None.
  run resetWithoutWindowViolatesInvariantTest =
    initWith(ResetWithoutWindow, Bounded(2), NoWindow)
      .then(crash)
      .then(crash)
      .then(tick(5))
      .then(crash)
      .expect(w.alive and not(lifetimeBoundWithoutWindow) and not(invariant))

  // ImmortalCapsAtOne: caps (None, None) at 1 retry instead of unlimited restarts.
  run immortalCapsAtOneViolatesInvariantTest =
    initWith(ImmortalCapsAtOne, Unlimited, NoWindow)
      .then(crash)
      .then(crash)
      .expect(not(w.alive) and w.stops == 1 and not(immortalNeverStops) and not(invariant))

  // DeadRevives: allows a stopped child to crash again and revive after window expires.
  run deadRevivesViolatesInvariantTest =
    initWith(DeadRevives, Bounded(1), Within(2))
      .then(crash)
      .then(tick(1))
      .then(crash)
      .then(tick(3))
      .then(crash)
      .expect(w.alive and w.stops == 1 and not(deadStaysDead) and not(invariant))

  action stopTwice: bool = all {
    not(w.alive),
    w' = { ...w, stops: w.stops + 1 },
  }

  run stopTwiceViolatesInvariantTest =
    initWith(Fixed, Bounded(0), Within(4))
      .then(crash)
      .expect(invariant and not(w.alive) and w.stops == 1)
      .then(stopTwice)
      .expect(not(w.alive) and w.stops == 2 and not(deadStaysDead) and not(invariant))
}
