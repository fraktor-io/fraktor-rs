// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface

// How a counter of restarts decides whether one more restart is allowed.
//
// Pekko v2.0.0 (9fbd2283b1cf701c90a1223bf621942c191db61f),
// remote/src/test/scala/org/apache/pekko/remote/artery/RestartCounterSpec.scala:
// - "count max restarts within duration" (:25-32), "allow sporadic restarts" (:34-40),
//   "reset count after timeout" (:42-50).
//
// The same commit, remote/src/main/scala/org/apache/pekko/remote/artery/RestartCounter.scala:
// - `State.count` (:26), `maxRestarts` (:32) and `count()` (:40) are `Int`s. `maxRestarts` comes from
//   `getInt` without a check (ArterySettings.scala:221, :230), so it can be zero or negative.
// - The window starts with the counter (:35).
// - `restart()` (:48-61) adds one to `count` while `deadline.hasTimeLeft()` (:52-53). The sum is an
//   `Int`: it wraps from `Int.MaxValue` to `Int.MinValue`. Otherwise it starts a new window with the
//   count one (:55).
// - It answers `newState.count <= maxRestarts` (:58), so a wrapped count allows restarts again.
//
// `Deadline.hasTimeLeft()` of the Scala library is true at the deadline itself. It turns false when
// the deadline is over.
//
// Left out: callers that race for the state (:57-60), because the counter of fraktor belongs to one
// owner (`&mut self`), and times that do not fit into the clock.
module remote_restart_counter_rules {
  pure val INT_MIN = -2147483648
  pure val INT_MAX = 2147483647
  pure val INT_VALUES = 4294967296

  // What the owner of the counter sees: `count()`, and the answer of the last `restart()`.
  type Observation = { count: int, allowed: bool }

  // `inWindow` counts the restarts of the window without any limit of a number type. `wasOver` says
  // whether the window was over at the last restart.
  type Contract = { seen: Observation, maxRestarts: int, inWindow: int, wasOver: bool }

  // The `Int` that is left of a whole number.
  pure def asInt(n: int): int = (n - INT_MIN) % INT_VALUES + INT_MIN

  pure def countsLikeAnInt(c: Contract): bool = c.seen.count == asInt(c.inWindow)
  pure def startsAgainWithOne(c: Contract): bool = c.wasOver implies c.seen.count == 1
  pure def comparesWithTheLimit(c: Contract): bool =
    c.inWindow > 0 implies c.seen.allowed == (c.seen.count <= c.maxRestarts)

  pure def contractHolds(c: Contract): bool =
    and { countsLikeAnInt(c), startsAgainWithOne(c), comparesWithTheLimit(c) }
}

module remote_restart_counter_contract {
  import remote_restart_counter_rules.*

  var s: Observation
  var maxRestarts: int
  var restartTimeout: int
  var now: int
  var deadline: int
  // The other fields of `Contract`. The steps write them for the invariants and decide nothing by them.
  var inWindow: int
  var wasOver: bool
  // The rule that the replayed walks of a negative control break; "none" otherwise.
  var mutant: str

  // `count + 1` of two `Int`s (:53).
  pure def plusOne(count: int, broken: str): int =
    if (count != INT_MAX) count + 1 else if (broken == "saturates") INT_MAX else INT_MIN

  // `deadline.hasTimeLeft()` (:52).
  pure def hasTimeLeft(until: int, time: int, broken: str): bool = or {
    time < until,
    time == until and broken != "endsAtTheDeadline",
    broken == "neverEnds",
  }

  pure def isAllowed(count: int, limit: int, broken: str): bool =
    if (broken == "excludesTheLimit") count < limit else count <= limit

  action initWith(limit: int, span: int, broken: str): bool = all {
    s' = { count: 0, allowed: true },
    maxRestarts' = limit,
    restartTimeout' = span,
    now' = 0,
    deadline' = span,
    inWindow' = 0,
    wasOver' = false,
    mutant' = broken,
  }

  action init: bool = {
    nondet limit = Set(INT_MIN, -1, 0, 1, 3, INT_MAX).oneOf()
    nondet span = Set(0, 1, 3).oneOf()
    initWith(limit, span, "none")
  }

  // One window that is long enough for `Int.MaxValue` restarts, see `longStep`.
  action initLongWindowWith(broken: str): bool = {
    nondet limit = Set(3).oneOf()
    nondet span = Set(5).oneOf()
    initWith(limit, span, broken)
  }

  action initLongWindow = initLongWindowWith("none")
  action initSaturates = initLongWindowWith("saturates")
  action initEndsAtTheDeadline = initLongWindowWith("endsAtTheDeadline")
  action initNeverEnds = initLongWindowWith("neverEnds")
  action initResetsToZero = initLongWindowWith("resetsToZero")
  action initExcludesTheLimit = initLongWindowWith("excludesTheLimit")

  action advance(delta: int): bool = all {
    now' = now + delta,
    s' = s,
    maxRestarts' = maxRestarts,
    restartTimeout' = restartTimeout,
    deadline' = deadline,
    inWindow' = inWindow,
    wasOver' = wasOver,
    mutant' = mutant,
  }

  action restart: bool = {
    val left = hasTimeLeft(deadline, now, mutant)
    val first = if (mutant == "resetsToZero") 0 else 1
    val count = if (left) plusOne(s.count, mutant) else first
    all {
      s' = { count: count, allowed: isAllowed(count, maxRestarts, mutant) },
      deadline' = if (left) deadline else now + restartTimeout,
      inWindow' = if (now > deadline) 1 else inWindow + 1,
      wasOver' = (now > deadline),
      now' = now,
      maxRestarts' = maxRestarts,
      restartTimeout' = restartTimeout,
      mutant' = mutant,
    }
  }

  // `Int.MaxValue` times `restart` on a new counter, while no time passes.
  action restartIntMaxTimes: bool = all {
    inWindow == 0,
    now <= deadline,
    s' = { count: INT_MAX, allowed: isAllowed(INT_MAX, maxRestarts, mutant) },
    inWindow' = INT_MAX,
    wasOver' = false,
    now' = now,
    deadline' = deadline,
    maxRestarts' = maxRestarts,
    restartTimeout' = restartTimeout,
    mutant' = mutant,
  }

  action step: bool = {
    nondet delta = 1.to(4).oneOf()
    any { restart, advance(delta) }
  }

  action longStep: bool = {
    nondet delta = 1.to(4).oneOf()
    any { restart, restartIntMaxTimes, advance(delta) }
  }

  val contract: Contract = { seen: s, maxRestarts: maxRestarts, inWindow: inWindow, wasOver: wasOver }

  val countIsTheIntOfTheRestartsInTheWindow = countsLikeAnInt(contract)
  val restartAfterTheWindowCountsOne = startsAgainWithOne(contract)
  val allowedMatchesLimit = comparesWithTheLimit(contract)

  val invariant = contractHolds(contract)

  run countMaxRestartsWithinDurationTest =
    initWith(3, 3000, "none")
      .then(3.reps(_ => restart.then(all { s.allowed, advance(0) })))
      .then(restart).expect(and { s == { count: 4, allowed: false }, invariant })

  run allowSporadicRestartsTest =
    initWith(3, 10, "none")
      .then(10.reps(_ => restart.then(all { s == { count: 1, allowed: true }, advance(20) })))
      .expect(invariant)

  run resetCountAfterTimeoutTest =
    initWith(3, 500, "none")
      .then(restart).then(restart).expect(and { s.count == 2, invariant })
      .then(advance(600)).then(restart).expect(and { s.count == 1, invariant })

  // `s.count + 1` (:53) wraps, and the wrapped count is below every limit (:58).
  run restartAfterIntMaxIsAllowedAgainTest =
    initWith(3, 5, "none")
      .then(restartIntMaxTimes).expect(and { s == { count: INT_MAX, allowed: false }, invariant })
      .then(restart).expect(and { s == { count: INT_MIN, allowed: true }, invariant })
      .then(restart).expect(and { s == { count: INT_MIN + 1, allowed: true }, invariant })
      .then(advance(6)).then(restart).expect(and { s == { count: 1, allowed: true }, invariant })

  run restartAtTheDeadlineIsInTheWindowTest =
    initWith(1, 5, "none")
      .then(restart).then(advance(5)).then(restart).expect(and { s == { count: 2, allowed: false }, invariant })
      .then(advance(1)).then(restart).expect(and { s == { count: 1, allowed: true }, invariant })

  run limitBelowOneAllowsNoFirstRestartTest =
    initWith(0, 5, "none").then(restart).expect(and { s == { count: 1, allowed: false }, invariant })
      .then(initWith(-1, 5, "none")).then(restart).expect(and { s == { count: 1, allowed: false }, invariant })

  // Each broken rule breaks an invariant.
  run brokenSaturatesTest =
    initSaturates.then(restartIntMaxTimes).then(restart)
      .expect(and { s == { count: INT_MAX, allowed: false }, not(countIsTheIntOfTheRestartsInTheWindow) })

  run brokenEndsAtTheDeadlineTest =
    initEndsAtTheDeadline.then(restart).then(advance(5)).then(restart)
      .expect(and { s.count == 1, not(countIsTheIntOfTheRestartsInTheWindow) })

  run brokenNeverEndsTest =
    initNeverEnds.then(restart).then(advance(6)).then(restart)
      .expect(and { s.count == 2, not(restartAfterTheWindowCountsOne) })

  run brokenResetsToZeroTest =
    initResetsToZero.then(advance(6)).then(restart)
      .expect(and { s.count == 0, not(restartAfterTheWindowCountsOne) })

  run brokenExcludesTheLimitTest =
    initExcludesTheLimit.then(3.reps(_ => restart))
      .expect(and { s == { count: 3, allowed: false }, not(allowedMatchesLimit) })
}

// The proof by induction, for walks of any span. A trace starts in any state in which `invariant`
// holds, with every `Int` as the count and as the limit, and takes one step.
//
// `asInt` repeats after `INT_VALUES` restarts, so more restarts in the window give no new case.
module remote_restart_counter_induction {
  import remote_restart_counter_rules.*
  import remote_restart_counter_contract as counter

  pure val LONGEST = 8

  action init = {
    nondet inWindow = 0.to(INT_VALUES).oneOf()
    nondet limit = INT_MIN.to(INT_MAX).oneOf()
    nondet span = 0.to(LONGEST).oneOf()
    nondet deadline = 0.to(2 * LONGEST).oneOf()
    nondet now = 0.to(3 * LONGEST).oneOf()
    all {
      counter::s' = { count: asInt(inWindow), allowed: asInt(inWindow) <= limit },
      counter::maxRestarts' = limit,
      counter::restartTimeout' = span,
      counter::now' = now,
      counter::deadline' = deadline,
      counter::inWindow' = inWindow,
      counter::wasOver' = false,
      counter::mutant' = "none",
    }
  }

  action step = counter::longStep

  val invariant = counter::invariant
}
