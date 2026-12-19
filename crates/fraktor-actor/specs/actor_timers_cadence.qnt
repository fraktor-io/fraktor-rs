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
// Copyright (C) 2017-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

// Clean-room Quint model of when classic actor `Timers` send their messages and
// of `cancelAll` (#1115), written solely from Apache Pekko v2.0.0:
// - `actor/src/main/scala/org/apache/pekko/actor/Timers.scala`
// - `actor/src/main/scala/org/apache/pekko/actor/dungeon/TimerSchedulerImpl.scala`
// - `actor/src/main/scala/org/apache/pekko/actor/Scheduler.scala`
// - `actor/src/main/scala/org/apache/pekko/actor/LightArrayRevolverScheduler.scala`
//
// `actor_timers.qnt` models the keys, generations, incarnations, restarts and
// the stash of the same scheduler without a clock. This spec adds the clock:
// the initial delay of a repeating timer, the cadence of a fixed-rate and a
// fixed-delay timer after the scheduler runs late, and `cancelAll`. It keeps
// out what `actor_timers.qnt` checks, so each spec stays within its Apalache
// budget. Design memo: `docs/design/issue-1540-actor-timers-qnt.md` (section 8).
module actor_timers_cadence {
  type TimerKey = str

  // The payload `n` stands for the message `Tick(n)` of actor_timers.qnt.
  type Payload = int

  // One slot per key of KEYS; `active` says whether the key holds a registered
  // timer. `due` is when the scheduler next runs its task, which sends the
  // message. `firstDue` (the start plus the initial delay), `fired` (whether
  // the task sent a message), `lastDue` (when the latest message was due) and
  // `lastRun` (when the task sent it) are what Timers.scala promises the next
  // message by, for the invariants.
  type TimerEntry = {
    active: bool,
    payload: Payload,
    gen: int,
    fixedRate: bool,
    due: int,
    firstDue: int,
    fired: bool,
    lastDue: int,
    lastRun: int,
  }

  type TimerEnvelope = { key: TimerKey, gen: int }

  // "Fixed", or the name of a broken mode: "BugCancelAllKeepsOne",
  // "BugRateIgnoresInitial", "BugDelayIgnoresInitial", "BugRateDrifts" or
  // "BugDelayKeepsRate". A misspelt name breaks nothing, so its negative
  // control fails.
  type Mode = str

  type World = {
    // The clock, in units of DELAY / 2.
    now: int,
    timerGen: int,
    timers: TimerKey -> TimerEntry,
    enqueued: List[TimerEnvelope],
    // The payloads receive took, as their number and the latest one.
    deliveredCount: int,
    lastDelivered: Payload,
    discarded: int,
    cancelAllLeftActive: bool,
  }

  pure val KEYS: Set[TimerKey] = Set("T", "A")
  pure val MAX_MAILBOX: int = 2
  // Every timer's delay or interval. An initial delay differs from it, so a
  // timer that ignores its initial delay fires at another time.
  pure val DELAY: int = 2
  pure val INITIAL_DELAYS: Set[int] = Set(1, 3)
  // How late a late scheduler runs a task, less than DELAY.
  pure val LAG: int = 1
  pure val NO_TIMER: TimerEntry = {
    active: false,
    payload: 0,
    gen: 0,
    fixedRate: false,
    due: 0,
    firstDue: 0,
    fired: false,
    lastDue: 0,
    lastRun: 0,
  }
  pure val NO_TIMERS: TimerKey -> TimerEntry = KEYS.mapBy(_ => NO_TIMER)

  // The mode the spec runs in; the fixture's mutants
  // (scripts/quint_fixtures/actor_timers_cadence.py) set it. As a constant
  // string, Apalache folds each comparison with a broken mode.
  pure val MODE: Mode = "Fixed"

  var w: World

  action init: bool = {
    w' = {
      now: 0,
      timerGen: 0,
      timers: NO_TIMERS,
      enqueued: List(),
      deliveredCount: 0,
      lastDelivered: 0,
      discarded: 0,
      cancelAllLeftActive: false,
    }
  }

  pure def isActive(m: TimerKey -> TimerEntry, key: TimerKey): bool = m.get(key).active

  pure def anyActive(m: TimerKey -> TimerEntry): bool = KEYS.exists(k => isActive(m, k))

  pure def tailOf(xs: List[a]): List[a] =
    if (xs.length() <= 1) List() else xs.slice(1, xs.length())

  // TimerSchedulerImpl.scala:70-80, 85-109: a repeating start cancels the key's
  // timer, takes the next generation, and schedules the first message `initial`
  // after now (by default the interval or delay).
  action startRepeatingIn(mode: Mode, key: TimerKey, payload: Payload, fixedRate: bool, initial: int): bool = {
    val nextGen = w.timerGen + 1
    val ignoresInitial = if (fixedRate) mode == "BugRateIgnoresInitial" else mode == "BugDelayIgnoresInitial"
    w' = {
      ...w,
      timerGen: nextGen,
      timers: w.timers.set(key, {
        active: true,
        payload: payload,
        gen: nextGen,
        fixedRate: fixedRate,
        due: w.now + if (ignoresInitial) DELAY else initial,
        firstDue: w.now + initial,
        fired: false,
        lastDue: 0,
        lastRun: 0,
      }),
    }
  }

  // Every repeating start, as one step for Apalache.
  action startRepeatingTimer(key: TimerKey, payload: Payload, fixedRate: bool, initial: int): bool =
    startRepeatingIn(MODE, key, payload, fixedRate, initial)

  // TimerSchedulerImpl.scala:79-80 (`startTimerWithFixedDelay(key, msg, initialDelay, delay)`)
  action startFixedDelayWithInitial(key: TimerKey, payload: Payload, initial: int): bool =
    startRepeatingIn(MODE, key, payload, false, initial)

  // TimerSchedulerImpl.scala:70-71 (`startTimerAtFixedRate(key, msg, interval)`)
  action startFixedRate(key: TimerKey, payload: Payload): bool =
    startRepeatingIn(MODE, key, payload, true, DELAY)

  // TimerSchedulerImpl.scala:73-74 (`startTimerAtFixedRate(key, msg, initialDelay, interval)`)
  action startFixedRateWithInitial(key: TimerKey, payload: Payload, initial: int): bool =
    startRepeatingIn(MODE, key, payload, true, initial)

  // The scheduler runs the task of `key` at its `due`, or LAG after it when it
  // runs `late`, and the task enqueues the timer's message
  // (TimerSchedulerImpl.scala:98-105). The model lets the scheduler run the
  // tasks of two keys in either order; the invariants hold timer by timer.
  // Scheduler.scala:81-91: a fixed-delay task schedules its next run `delay`
  // after this run. Scheduler.scala:223-225 + LightArrayRevolverScheduler.scala:
  // 143-157, 288-300: a fixed-rate task subtracts its drift from the interval,
  // so it next runs one interval after `due`.
  action fireTimerIn(mode: Mode, key: TimerKey, late: bool): bool = all {
    isActive(w.timers, key),
    w.enqueued.length() < MAX_MAILBOX,
    val entry = w.timers.get(key)
    val at = entry.due + if (late) LAG else 0
    val countsFromDue = if (entry.fixedRate) mode != "BugRateDrifts" else mode == "BugDelayKeepsRate"
    all {
      w.now <= at,
      w' = {
        ...w,
        now: at,
        timers: w.timers.set(key, {
          ...entry,
          due: if (countsFromDue) entry.due + DELAY else at + DELAY,
          fired: true,
          lastDue: entry.due,
          lastRun: at,
        }),
        enqueued: w.enqueued.append({ key: key, gen: entry.gen }),
      },
    }
  }

  action fireTimer(key: TimerKey): bool = fireTimerIn(MODE, key, false)

  action fireTimerLate(key: TimerKey): bool = fireTimerIn(MODE, key, true)

  // TimerSchedulerImpl.scala:126-131 (`cancelAll`): cancels every task and
  // forgets every key.
  action cancelAllIn(mode: Mode): bool = {
    val kept = if (mode == "BugCancelAllKeepsOne") NO_TIMERS.set("A", w.timers.get("A")) else NO_TIMERS
    w' = {
      ...w,
      timers: kept,
      cancelAllLeftActive: w.cancelAllLeftActive or anyActive(kept),
    }
  }

  action cancelAll: bool = cancelAllIn(MODE)

  // Timers.scala:51-67 + TimerSchedulerImpl.scala:133-159: a message whose key
  // is gone or holds another generation is discarded; any other is received.
  action deliverNext: bool = all {
    w.enqueued.length() > 0,
    val tm = w.enqueued[0]
    val t = w.timers.get(tm.key)
    val rest = { ...w, enqueued: tailOf(w.enqueued) }
    w' = if (t.active and t.gen == tm.gen) {
      ...rest,
      deliveredCount: w.deliveredCount + 1,
      lastDelivered: t.payload,
    } else {
      ...rest,
      discarded: w.discarded + 1,
    }
  }

  action step: bool = any {
    nondet k = oneOf(KEYS)
    nondet p = oneOf(Set(1, 2))
    nondet fixedRate = oneOf(Set(true, false))
    nondet initial = oneOf(INITIAL_DELAYS.union(Set(DELAY)))
    startRepeatingTimer(k, p, fixedRate, initial),
    nondet k = oneOf(KEYS)
    fireTimer(k),
    nondet k = oneOf(KEYS)
    fireTimerLate(k),
    cancelAll,
    deliverNext,
  }

  // --- Invariants ---

  // Timers.scala:162-180, 251-276: a timer sends its first message its
  // initial delay after it starts.
  val firstMessageWaitsForInitialDelay: bool =
    KEYS.forall(k => {
      val e = w.timers.get(k)
      (e.active and not(e.fired)) implies e.due == e.firstDue
    })

  // Timers.scala:162-180, 224-249: a fixed-rate timer sends each later message
  // an interval after the one before was due, however late the scheduler ran
  // it; a fixed-delay timer sends it a delay after the one before was sent.
  val repeatingTimersKeepTheirCadence: bool =
    KEYS.forall(k => {
      val e = w.timers.get(k)
      (e.active and e.fired) implies e.due == DELAY + if (e.fixedRate) e.lastDue else e.lastRun
    })

  // Timers.scala:377-380 (`cancelAll`) leaves no timer active.
  val cancelAllCancelsEveryTimer: bool = not(w.cancelAllLeftActive)

  val invariant: bool = all {
    firstMessageWaitsForInitialDelay,
    repeatingTimersKeepTheirCadence,
    cancelAllCancelsEveryTimer,
  }

  // --- Positive runs ---

  // Timers.scala:224-249 (`startTimerAtFixedRate(key, msg, interval)`): the
  // scheduler runs the first task LAG late, and the next message still comes
  // one interval after the first was due.
  run fixedRateKeepsItsCadenceAfterALateRunTest =
    init
      .then(startFixedRate("T", 1))
      .then(fireTimerLate("T"))
      .expect(invariant and w.now == DELAY + LAG and w.timers.get("T").due == 2 * DELAY)
      .then(deliverNext)
      .then(fireTimer("T"))
      .expect(invariant and w.now == 2 * DELAY)
      .then(deliverNext)
      .expect(invariant and w.deliveredCount == 2 and w.lastDelivered == 1)

  // Timers.scala:251-276 (`startTimerAtFixedRate(key, msg, initialDelay, interval)`)
  run fixedRateWaitsForItsInitialDelayTest =
    init
      .then(startFixedRateWithInitial("T", 1, 3))
      .then(fireTimer("T"))
      .expect(invariant and w.now == 3)
      .then(deliverNext)
      .then(fireTimer("T"))
      .expect(invariant and w.now == 3 + DELAY)
      .then(deliverNext)
      .expect(invariant and w.deliveredCount == 2)

  // Timers.scala:162-180 (`startTimerWithFixedDelay(key, msg, initialDelay, delay)`):
  // the first message comes after the initial delay, and after a late run the
  // next one comes a delay after that run.
  run fixedDelayWaitsForItsInitialDelayTest =
    init
      .then(startFixedDelayWithInitial("T", 2, 1))
      .then(fireTimer("T"))
      .expect(invariant and w.now == 1)
      .then(deliverNext)
      .then(fireTimerLate("T"))
      .expect(invariant and w.now == 1 + DELAY + LAG and w.timers.get("T").due == 1 + 2 * DELAY + LAG)
      .then(deliverNext)
      .then(fireTimer("T"))
      .then(deliverNext)
      .expect(invariant and w.deliveredCount == 3 and w.lastDelivered == 2)

  // Timers.scala:377-380 + TimerSchedulerImpl.scala:126-138 (`cancelAll`): every
  // key is forgotten, and the message already enqueued is discarded.
  run cancelAllCancelsEveryTimerTest =
    init
      .then(startFixedRate("T", 1))
      .then(fireTimer("T"))
      .then(startFixedDelayWithInitial("A", 2, 3))
      .expect(isActive(w.timers, "A") and isActive(w.timers, "T"))
      .then(cancelAll)
      .expect(invariant and not(anyActive(w.timers)))
      .then(deliverNext)
      .expect(invariant and w.discarded == 1 and w.deliveredCount == 0)

  // --- Negative controls (broken modes must violate `invariant`) ---

  run bugCancelAllKeepsOneViolatesInvariantTest =
    init
      .then(startFixedRate("T", 1))
      .then(startFixedDelayWithInitial("A", 2, 3))
      .then(cancelAllIn("BugCancelAllKeepsOne"))
      .expect(not(cancelAllCancelsEveryTimer) and isActive(w.timers, "A"))

  run bugRateIgnoresInitialViolatesInvariantTest =
    init
      .then(startRepeatingIn("BugRateIgnoresInitial", "T", 1, true, 3))
      .expect(not(firstMessageWaitsForInitialDelay) and w.timers.get("T").due == DELAY)

  run bugDelayIgnoresInitialViolatesInvariantTest =
    init
      .then(startRepeatingIn("BugDelayIgnoresInitial", "T", 1, false, 1))
      .expect(not(firstMessageWaitsForInitialDelay) and w.timers.get("T").due == DELAY)

  run bugRateDriftsViolatesInvariantTest =
    init
      .then(startFixedRate("T", 1))
      .then(fireTimerIn("BugRateDrifts", "T", true))
      .expect(not(repeatingTimersKeepTheirCadence) and w.timers.get("T").due == 2 * DELAY + LAG)

  run bugDelayKeepsRateViolatesInvariantTest =
    init
      .then(startFixedDelayWithInitial("T", 1, 1))
      .then(fireTimerIn("BugDelayKeepsRate", "T", true))
      .expect(not(repeatingTimersKeepTheirCadence) and w.timers.get("T").due == 1 + DELAY)
}
