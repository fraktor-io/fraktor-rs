// SPDX-License-Identifier: Apache-2.0
// spec-kind: boundary
// Bounded exponential backoff policy and delay planner mirroring
// `tools/xtask/retry-backoff-domain` (#2090).
module retry_backoff {
  // `-1` encodes `None` for `maxTotalWaitMs` and `remainingMs`; `maxAttempts == 0` is unbounded.
  type Case = {
    initialDelayMs: int,
    maxDelayMs: int,
    multiplier: int,
    maxAttempts: int,
    maxTotalWaitMs: int,
    attemptIdx: int,
    totalWaitedMs: int,
    remainingMs: int,
  }

  pure def clampDelay(d: int, cap: int): int =
    if (d < cap) d else cap

  pure def capRemaining(d: int, rem: int): int =
    if (rem < 0) d else clampDelay(d, rem)

  pure def nextStepDelay(curr: int, cap: int, mult: int): int = {
    val c = clampDelay(curr, cap)
    if (mult <= 1) c
    else clampDelay(c * mult, cap)
  }

  // Bounded fold over at most 6 steps (sufficient for all cases in `cases`).
  pure def delayForAttempt(initMs: int, cap: int, mult: int, attempt: int): int =
    [0, 1, 2, 3, 4, 5].foldl(clampDelay(initMs, cap), (acc, step) =>
      if (step < attempt) nextStepDelay(acc, cap, mult) else acc
    )

  // Returns `-1` when stopped (attempt budget or cumulative wait cap exhausted), or wait ms >= 0.
  pure def planWait(c: Case): int = {
    val attemptsExhausted = c.maxAttempts > 0 and (c.maxAttempts <= 1 or c.attemptIdx >= c.maxAttempts - 1)
    if (attemptsExhausted) -1
    else {
      val stepDelay = delayForAttempt(c.initialDelayMs, c.maxDelayMs, c.multiplier, c.attemptIdx)
      val clamped = clampDelay(stepDelay, c.maxDelayMs)
      if (c.maxTotalWaitMs >= 0 and c.totalWaitedMs >= c.maxTotalWaitMs) -1
      else {
        val budgeted =
          if (c.maxTotalWaitMs >= 0) clampDelay(clamped, c.maxTotalWaitMs - c.totalWaitedMs)
          else clamped
        capRemaining(budgeted, c.remainingMs)
      }
    }
  }

  pure def mkCase(
    initialDelayMs: int,
    maxDelayMs: int,
    multiplier: int,
    maxAttempts: int,
    maxTotalWaitMs: int,
    attemptIdx: int,
    totalWaitedMs: int,
    remainingMs: int
  ): Case = {
    initialDelayMs: initialDelayMs,
    maxDelayMs: maxDelayMs,
    multiplier: multiplier,
    maxAttempts: maxAttempts,
    maxTotalWaitMs: maxTotalWaitMs,
    attemptIdx: attemptIdx,
    totalWaitedMs: totalWaitedMs,
    remainingMs: remainingMs,
  }

  // Cases covering pr-readiness, lean-lock, draft-ready, heavy-dispatch, and boundary conditions.
  pure val cases = [
    // 0: pr-readiness attempt 0 -> 1000ms
    mkCase(1000, 2000, 2, 3, 3000, 0, 0, -1),
    // 1: pr-readiness attempt 1 -> 2000ms (strict doubling)
    mkCase(1000, 2000, 2, 3, 3000, 1, 1000, -1),
    // 2: pr-readiness attempt 2 -> stop (attempt cap exhausted)
    mkCase(1000, 2000, 2, 3, 3000, 2, 3000, -1),
    // 3: lean-lock attempt 0 -> 10ms
    mkCase(10, 250, 2, 0, -1, 0, 0, -1),
    // 4: lean-lock attempt 4 -> 160ms
    mkCase(10, 250, 2, 0, -1, 4, 150, -1),
    // 5: lean-lock attempt 5 -> 250ms (capped at maxDelayMs)
    mkCase(10, 250, 2, 0, -1, 5, 310, -1),
    // 6: lean-lock remaining deadline clamp -> 15ms
    mkCase(10, 250, 2, 0, -1, 1, 10, 15),
    // 7: lean-lock zero remaining deadline -> 0ms
    mkCase(10, 250, 2, 0, -1, 2, 25, 0),
    // 8: cumulative wait budget partial truncation -> 500ms
    mkCase(1000, 4000, 2, 4, 3500, 2, 3000, -1),
    // 9: cumulative wait budget exhausted -> stop
    mkCase(1000, 4000, 2, 4, 3500, 2, 3500, -1),
    // 10: single-attempt policy -> immediate stop
    mkCase(100, 500, 2, 1, -1, 0, 0, -1),
    // 11: multiplier == 1 stays constant
    mkCase(50, 250, 1, 0, -1, 3, 150, -1),
    // 12: initialDelayMs > maxDelayMs clamps immediately
    mkCase(500, 250, 2, 0, -1, 0, 0, -1),
    // 13: draft-ready attempt 1 with 4s cap and 3s total wait cap -> 2000ms
    mkCase(1000, 4000, 2, 3, 3000, 1, 1000, -1),
  ]

  var index: int
  var current: Case
  var result: int

  action visit(i: int): bool = all {
    index' = i,
    current' = cases[i],
    result' = planWait(cases[i]),
  }

  action init = visit(0)
  action step = visit((index + 1) % cases.length())

  val boundedByMax = result >= 0 implies result <= current.maxDelayMs
  val boundedByRemaining = (result >= 0 and current.remainingMs >= 0) implies result <= current.remainingMs
  val boundedByTotalCap = (result >= 0 and current.maxTotalWaitMs >= 0) implies
    current.totalWaitedMs + result <= current.maxTotalWaitMs
  val stopsAtAttemptCap = (current.maxAttempts > 0 and (current.maxAttempts <= 1 or current.attemptIdx >= current.maxAttempts - 1)) implies
    result == -1
  val stopsAtTotalCap = (current.maxTotalWaitMs >= 0 and current.totalWaitedMs >= current.maxTotalWaitMs) implies
    result == -1
  val lowerBoundUncapped = (
    current.initialDelayMs <= current.maxDelayMs and
    result >= 0 and
    current.remainingMs < 0 and
    (current.maxTotalWaitMs < 0 or current.totalWaitedMs + current.maxDelayMs <= current.maxTotalWaitMs)
  ) implies current.initialDelayMs <= result
  val monotoneNextStep =
    nextStepDelay(current.initialDelayMs, current.maxDelayMs, current.multiplier) >=
      clampDelay(current.initialDelayMs, current.maxDelayMs)
  val strictDoublingBelowCap = (current.multiplier == 2 and 2 * current.initialDelayMs <= current.maxDelayMs) implies
    nextStepDelay(current.initialDelayMs, current.maxDelayMs, 2) == 2 * current.initialDelayMs

  val safe = and {
    boundedByMax,
    boundedByRemaining,
    boundedByTotalCap,
    stopsAtAttemptCap,
    stopsAtTotalCap,
    lowerBoundUncapped,
    monotoneNextStep,
    strictDoublingBelowCap,
  }

  run scheduleTest = init
    .expect(safe and result == 1000)
    .then(step).expect(safe and result == 2000)
    .then(step).expect(safe and result == -1)
    .then(step).expect(safe and result == 10)
    .then(step).expect(safe and result == 160)
    .then(step).expect(safe and result == 250)
    .then(step).expect(safe and result == 15)
    .then(step).expect(safe and result == 0)
    .then(step).expect(safe and result == 500)
    .then(step).expect(safe and result == -1)
    .then(step).expect(safe and result == -1)
    .then(step).expect(safe and result == 50)
    .then(step).expect(safe and result == 250)
    .then(step).expect(safe and result == 2000)
}
