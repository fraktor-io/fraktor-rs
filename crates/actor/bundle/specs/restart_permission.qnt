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

// restart_permission: whether a supervisor may restart one child once more,
// from Apache Pekko v2.0.0
// actor/src/main/scala/org/apache/pekko/actor/FaultHandling.scala:
//
//   47-50  ChildRestartStats(child, maxNrOfRetriesCount: Int = 0,
//                            restartTimeWindowStartNanos: Long = 0L)
//   56-62  requestRestartPermission(retriesWindow: (Option[Int], Option[Int]))
//            58  (Some(retries), _) if retries < 1 => false
//            59  (Some(retries), None) => maxNrOfRetriesCount += 1;
//                                         maxNrOfRetriesCount <= retries
//            60  (x, Some(window)) => retriesInWindowOkay(x.getOrElse(1), window)
//            61  (None, _) => true
//   64-86  retriesInWindowOkay(retries, window)
//            70  retriesDone = maxNrOfRetriesCount + 1
//            72-76  windowStart = now when restartTimeWindowStartNanos == 0
//                   (and stored), else the stored start
//            77  insideWindow = (now - windowStart) <= window in nanoseconds
//            78-80  inside: maxNrOfRetriesCount = retriesDone;
//                   retriesDone <= retries
//            81-84  outside: maxNrOfRetriesCount = 1;
//                   restartTimeWindowStartNanos = now; true
//
// The code is crates/actor/kernel/src/kernel/supervision/
// restart_history.rs (`RestartHistory::request_permission`), and the Lean
// proof tools/lean/product/RestartHistory translates the action `requestWith("none",
// ...)` and the invariants below (#1687).
//
// Encoding: an omitted limit or window (`None`) is -1. The window is in
// nanoseconds, as line 77 compares it; the conversion from milliseconds is
// RestartWindow's and is not modeled. `now` is the monotonic clock, which
// starts at 1 and never goes back, so a stored start is never the 0 that
// means "no window" (line 73).
module restart_permission {
  pure val NoValue = -1
  pure val Limits: Set[int] = Set(-1, 0, 1, 2, 3)
  pure val Windows: Set[int] = Set(-1, 0, 2, 5)

  var maxNrOfRetriesCount: int
  var restartTimeWindowStartNanos: int
  var now: int
  // Ghosts of the last request, for the invariants that speak about it.
  var requested: bool
  var lastRetries: int
  var lastWindow: int
  var lastPermitted: bool
  var prevCount: int
  var prevStart: int
  // The clock when the last request was made; `now` moves on after it.
  var lastNow: int

  action init = all {
    maxNrOfRetriesCount' = 0,
    restartTimeWindowStartNanos' = 0,
    now' = 1,
    requested' = false,
    lastRetries' = NoValue,
    lastWindow' = NoValue,
    lastPermitted' = false,
    prevCount' = 0,
    prevStart' = 0,
    lastNow' = 0,
  }

  action advanceBy(d: int): bool = all {
    d >= 0,
    maxNrOfRetriesCount' = maxNrOfRetriesCount,
    restartTimeWindowStartNanos' = restartTimeWindowStartNanos,
    now' = now + d,
    requested' = requested,
    lastRetries' = lastRetries,
    lastWindow' = lastWindow,
    lastPermitted' = lastPermitted,
    prevCount' = prevCount,
    prevStart' = prevStart,
    lastNow' = lastNow,
  }

  // The start of the window this request reads (lines 72-76).
  def openedStart: int =
    if (restartTimeWindowStartNanos == 0) now else restartTimeWindowStartNanos

  // bug is "none" for Pekko's rule, or the name of a defect for the negative
  // controls:
  //   "exclusive"     the window boundary does not count (< for <=, line 77)
  //   "noReset"       an expired window keeps counting (lines 81-84)
  //   "plainNoCount"  a refused request without a window is not counted (line 59)
  //   "zeroAllows"    a limit below one does not deny (line 58)
  //   "windowUnlimited" an omitted limit with a window permits always (line 60)
  action requestWith(bug: str, retries: int, window: int): bool = {
    val retriesDone = maxNrOfRetriesCount + 1
    val inside =
      if (bug == "exclusive") now - openedStart < window
      else now - openedStart <= window
    val windowLimit = if (retries == NoValue) 1 else retries
    // (permitted, count, start) after the request.
    val result: (bool, int, int) =
      if (retries != NoValue and retries < 1 and bug != "zeroAllows")
        (false, maxNrOfRetriesCount, restartTimeWindowStartNanos)
      else if (retries != NoValue and window == NoValue)
        if (bug == "plainNoCount" and not(retriesDone <= retries))
          (false, maxNrOfRetriesCount, restartTimeWindowStartNanos)
        else
          (retriesDone <= retries, retriesDone, restartTimeWindowStartNanos)
      else if (window != NoValue)
        if (retries == NoValue and bug == "windowUnlimited")
          (true, maxNrOfRetriesCount, restartTimeWindowStartNanos)
        else if (inside)
          (retriesDone <= windowLimit, retriesDone, openedStart)
        else if (bug == "noReset")
          (true, retriesDone, now)
        else
          (true, 1, now)
      else
        (true, maxNrOfRetriesCount, restartTimeWindowStartNanos)
    all {
      maxNrOfRetriesCount' = result._2,
      restartTimeWindowStartNanos' = result._3,
      now' = now,
      requested' = true,
      lastRetries' = retries,
      lastWindow' = window,
      lastPermitted' = result._1,
      prevCount' = maxNrOfRetriesCount,
      prevStart' = restartTimeWindowStartNanos,
      lastNow' = now,
    }
  }

  action advanceStep = {
    nondet d = 0.to(4).oneOf()
    advanceBy(d)
  }

  action requestStep = {
    nondet retries = Limits.oneOf()
    nondet window = Windows.oneOf()
    requestWith("none", retries, window)
  }

  action step = any { advanceStep, requestStep }

  // A limit below one denies and changes nothing (line 58).
  val belowOneDenies =
    (requested and lastRetries != NoValue and lastRetries < 1) implies
      (not(lastPermitted) and maxNrOfRetriesCount == prevCount
        and restartTimeWindowStartNanos == prevStart)

  // Neither a limit nor a window permits and changes nothing (line 61).
  val noLimitNoWindowPermits =
    (requested and lastRetries == NoValue and lastWindow == NoValue) implies
      (lastPermitted and maxNrOfRetriesCount == prevCount
        and restartTimeWindowStartNanos == prevStart)

  // A limit without a window counts every request, refused ones too, and
  // permits up to the limit (line 59).
  val plainCountsEveryRequest =
    (requested and lastRetries >= 1 and lastWindow == NoValue) implies
      (maxNrOfRetriesCount == prevCount + 1
        and lastPermitted == (maxNrOfRetriesCount <= lastRetries)
        and restartTimeWindowStartNanos == prevStart)

  // Inside the window, its boundary included, the request is counted and
  // permitted up to the limit, which is one when it is omitted (lines 60,
  // 70-80). A request with no open window is inside the window it opens.
  val insideWindowCounts =
    (requested and lastWindow != NoValue and (lastRetries == NoValue or lastRetries >= 1)
      and (prevStart == 0 or lastNow - prevStart <= lastWindow)) implies
      (maxNrOfRetriesCount == prevCount + 1
        and lastPermitted == (maxNrOfRetriesCount <= (if (lastRetries == NoValue) 1 else lastRetries))
        and restartTimeWindowStartNanos == (if (prevStart == 0) lastNow else prevStart))

  // Past the window the request is permitted, and the window opens again at
  // `now` with a count of one (lines 81-84).
  val expiredWindowReopens =
    (requested and lastWindow != NoValue and (lastRetries == NoValue or lastRetries >= 1)
      and prevStart != 0 and lastNow - prevStart > lastWindow) implies
      (lastPermitted and maxNrOfRetriesCount == 1 and restartTimeWindowStartNanos == lastNow)

  // A stored start is a former `now`, so it is never 0 once a window opened
  // and never in the future (lines 73-75, 83).
  val startIsAPastInstant =
    restartTimeWindowStartNanos == 0 or
      (restartTimeWindowStartNanos >= 1 and restartTimeWindowStartNanos <= now)

  val invariant =
    belowOneDenies and noLimitNoWindowPermits and plainCountsEveryRequest
      and insideWindowCounts and expiredWindowReopens and startIsAPastInstant

  run plainLimitTest =
    init
      .then(requestWith("none", 2, NoValue)).expect(lastPermitted and maxNrOfRetriesCount == 1)
      .then(requestWith("none", 2, NoValue)).expect(lastPermitted and maxNrOfRetriesCount == 2)
      .then(requestWith("none", 2, NoValue)).expect(not(lastPermitted) and maxNrOfRetriesCount == 3)

  run boundaryIsInsideTest =
    init
      .then(requestWith("none", 1, 5)).expect(lastPermitted and restartTimeWindowStartNanos == 1)
      .then(advanceBy(5))
      .then(requestWith("none", 1, 5)).expect(not(lastPermitted) and maxNrOfRetriesCount == 2)

  run expiredWindowReopensTest =
    init
      .then(requestWith("none", 1, 5))
      .then(advanceBy(6))
      .then(requestWith("none", 1, 5))
      .expect(lastPermitted and maxNrOfRetriesCount == 1 and restartTimeWindowStartNanos == 7)

  run omittedLimitWithWindowIsOneTest =
    init
      .then(requestWith("none", NoValue, 5)).expect(lastPermitted)
      .then(requestWith("none", NoValue, 5)).expect(not(lastPermitted))

  run bugExclusiveTest =
    init
      .then(requestWith("none", 2, 5))
      .then(advanceBy(5))
      .then(requestWith("exclusive", 2, 5))
      .expect(not(insideWindowCounts))

  run bugNoResetTest =
    init
      .then(requestWith("none", 1, 2))
      .then(advanceBy(3))
      .then(requestWith("noReset", 1, 2))
      .expect(not(expiredWindowReopens))

  run bugPlainNoCountTest =
    init
      .then(requestWith("none", 1, NoValue))
      .then(requestWith("plainNoCount", 1, NoValue))
      .expect(not(plainCountsEveryRequest))

  run bugZeroAllowsTest =
    init.then(requestWith("zeroAllows", 0, NoValue)).expect(not(belowOneDenies))

  run bugWindowUnlimitedTest =
    init
      .then(requestWith("none", NoValue, 5))
      .then(requestWith("windowUnlimited", NoValue, 5))
      .expect(not(insideWindowCounts))
}
