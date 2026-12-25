// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
module remote_restart_counter {
  // Pekko v2.0.0 `remote/src/main/scala/org/apache/pekko/remote/artery/RestartCounter.scala:32-61`.
  // Initial state: `State(0, now + restartTimeout)` (:35). On `restart()` (:48-61): if `now < deadline`
  // (`deadline.hasTimeLeft()`, :52), increment `count` and keep `deadline` (:53); else reset to
  // `State(1, now + restartTimeout)` (:55). Returns `newState.count <= maxRestarts` (:58).
  // Counter overflow difference (#550): Pekko's `Int` wraps; Rust's `u32` saturates at `u32::MAX`.
  var maxRestarts: int
  var timeout: int
  var now: int
  var count: int
  var deadline: int
  var allowed: bool
  var restarted: bool

  pure def decideWith(
    maxR: int, tout: int, c: int, dl: int, t: int,
    resetOnExpiry: bool, resetToOne: bool, inclusiveLimit: bool
  ): (int, int, bool) = {
    val keep = (t < dl) or not(resetOnExpiry)
    val nextCount = if (keep) c + 1 else if (resetToOne) 1 else 0
    val nextDeadline = if (keep) dl else t + tout
    val isAllowed = if (inclusiveLimit) nextCount <= maxR else nextCount < maxR
    (nextCount, nextDeadline, isAllowed)
  }

  action initWith(m: int, t: int): bool = all {
    maxRestarts' = m, timeout' = t, now' = 0, count' = 0, deadline' = t, allowed' = true, restarted' = false,
  }

  action init: bool = {
    nondet m = Set(0, 1, 2, 3).oneOf()
    nondet t = Set(1, 3, 5).oneOf()
    initWith(m, t)
  }

  action advance(delta: int): bool = all {
    delta >= 0, maxRestarts' = maxRestarts, timeout' = timeout, now' = now + delta,
    count' = count, deadline' = deadline, allowed' = allowed, restarted' = restarted,
  }

  action restartWith(resetOnExpiry: bool, resetToOne: bool, inclusiveLimit: bool): bool = {
    val res = decideWith(maxRestarts, timeout, count, deadline, now, resetOnExpiry, resetToOne, inclusiveLimit)
    all {
      maxRestarts' = maxRestarts, timeout' = timeout, now' = now,
      count' = res._1, deadline' = res._2, allowed' = res._3, restarted' = true,
    }
  }

  action restart: bool = restartWith(true, true, true)

  action step: bool = {
    nondet delta = Set(0, 1, 2, 3, 5, 6).oneOf()
    any { all { now < 25, advance(delta) }, all { count < 8, restart } }
  }

  // Safety invariants translated to Lean 4 in `tools/lean/product/RemoteDomain/Proofs.lean`.
  val countNonNegative: bool = count >= 0
  val restartedCountPositive: bool = restarted implies count >= 1
  val deadlineAtLeastTimeout: bool = deadline >= timeout
  val allowedMatchesLimit: bool = restarted implies (allowed == (count <= maxRestarts))
  val deadlineCoversWindow: bool = restarted implies (deadline <= now + timeout)
  val invariant: bool = and {
    countNonNegative, restartedCountPositive, deadlineAtLeastTimeout, allowedMatchesLimit, deadlineCoversWindow,
  }

  // Positive runs matching `RestartCounterSpec.scala` and boundary cases.
  run countMaxRestartsWithinDurationTest =
    initWith(3, 3000)
      .then(restart).expect(count == 1 and allowed)
      .then(restart).expect(count == 2 and allowed)
      .then(restart).expect(count == 3 and allowed)
      .then(restart).expect(count == 4 and not(allowed))

  run allowSporadicRestartsTest =
    initWith(3, 10)
      .then(restart).expect(count == 1 and allowed and deadline == 10)
      .then(advance(20)).then(restart).expect(count == 1 and allowed and deadline == 30)
      .then(advance(20)).then(restart).expect(count == 1 and allowed and deadline == 50)
      .then(advance(20)).then(restart).expect(count == 1 and allowed and deadline == 70)

  run resetCountAfterTimeoutTest =
    initWith(3, 500)
      .then(restart).then(restart).expect(count == 2 and allowed and deadline == 500)
      .then(advance(600)).then(restart).expect(count == 1 and allowed and deadline == 1100)

  run exactDeadlineExpiryResetsTest =
    initWith(2, 100)
      .then(restart).then(restart).expect(count == 2 and allowed)
      .then(advance(100)).then(restart).expect(count == 1 and allowed and deadline == 200)

  run zeroMaxRestartsAlwaysDeniesTest =
    initWith(0, 100)
      .then(restart).expect(count == 1 and not(allowed))
      .then(advance(100)).then(restart).expect(count == 1 and not(allowed))

  // Negative controls (mutants) for MBT divergence verification.
  run bugNoResetOnExpiryTest =
    initWith(2, 100).then(restart).then(restart).then(advance(150))
      .then(restartWith(false, true, true)).expect(count == 3 and not(allowed))

  run bugResetToZeroTest =
    initWith(2, 100).then(restart).then(advance(150))
      .then(restartWith(true, false, true)).expect(count == 0 and not(restartedCountPositive))

  run bugStrictLimitTest =
    initWith(2, 100).then(restart)
      .then(restartWith(true, true, false)).expect(count == 2 and not(allowed) and not(allowedMatchesLimit))
}
