// SPDX-License-Identifier: Apache-2.0
// spec-kind: boundary
// Asymmetric hysteresis Merge Queue concurrency controller with floor=2 and cooldown-gated
// non-scheduled scale-up (#2104, #2118, #2176).
module mq_concurrency {
  type StepInput = {
    onlineRunners: int,
    slotsPerEntry: int,
    minConcurrency: int,
    maxConcurrency: int,
    scaleUpThreshold: int,
    current: int,
    upStreak: int,
    mode: str,
    eventName: str,
    elapsedSecs: int,
    cooldownSecs: int,
  }

  type Verdict = {
    desired: int,
    decision: str,
    target: int,
    nextUpStreak: int,
    mutatesRuleset: bool,
    preservesUnrelated: bool,
  }

  pure def computeDesired(online: int, slots: int, minC: int, maxC: int): int = {
    val raw = online / slots
    if (raw < minC) minC
    else if (raw > maxC) maxC
    else raw
  }

  pure def isScheduled(eventName: str): bool = eventName == "schedule"

  pure def canAdvanceScaleUp(eventName: str, elapsedSecs: int, cooldownSecs: int): bool =
    isScheduled(eventName) or (cooldownSecs > 0 and elapsedSecs >= cooldownSecs)

  pure def evaluate(c: StepInput): Verdict = {
    val desired = computeDesired(c.onlineRunners, c.slotsPerEntry, c.minConcurrency, c.maxConcurrency)
    val allowScaleUp = canAdvanceScaleUp(c.eventName, c.elapsedSecs, c.cooldownSecs)
    val step =
      if (desired < c.current) {
        { decision: "scale_down", target: desired, nextUpStreak: 0, wantsMutate: true }
      } else if (desired == c.current) {
        { decision: "noop", target: c.current, nextUpStreak: 0, wantsMutate: false }
      } else if (not(allowScaleUp)) {
        { decision: "hold_for_scale_up", target: c.current, nextUpStreak: c.upStreak, wantsMutate: false }
      } else {
        val candidateStreak = c.upStreak + 1
        if (candidateStreak >= c.scaleUpThreshold) {
          { decision: "scale_up", target: c.current + 1, nextUpStreak: 0, wantsMutate: true }
        } else {
          { decision: "hold_for_scale_up", target: c.current, nextUpStreak: candidateStreak, wantsMutate: false }
        }
      }
    {
      desired: desired,
      decision: step.decision,
      target: step.target,
      nextUpStreak: step.nextUpStreak,
      mutatesRuleset: c.mode == "act" and step.wantsMutate,
      preservesUnrelated: true,
    }
  }

  pure def mk(
    onlineRunners: int,
    slotsPerEntry: int,
    minConcurrency: int,
    maxConcurrency: int,
    scaleUpThreshold: int,
    current: int,
    upStreak: int,
    mode: str,
    eventName: str,
    elapsedSecs: int,
    cooldownSecs: int
  ): StepInput = {
    onlineRunners: onlineRunners,
    slotsPerEntry: slotsPerEntry,
    minConcurrency: minConcurrency,
    maxConcurrency: maxConcurrency,
    scaleUpThreshold: scaleUpThreshold,
    current: current,
    upStreak: upStreak,
    mode: mode,
    eventName: eventName,
    elapsedSecs: elapsedSecs,
    cooldownSecs: cooldownSecs,
  }

  pure val cases = [
    // 0: Steady state (desired == current == 2): idempotent NoOp, resets streak.
    mk(4, 2, 2, 4, 3, 2, 0, "act", "schedule", 0, 240),
    // 1: Scale-up observation 1 (damped): HoldForScaleUp, streak 0 -> 1, no mutation.
    mk(8, 2, 2, 4, 3, 2, 0, "act", "schedule", 0, 240),
    // 2: Scale-up observation 2 (damped): HoldForScaleUp, streak 1 -> 2, no mutation.
    mk(8, 2, 2, 4, 3, 2, 1, "act", "schedule", 0, 240),
    // 3: Scale-up observation 3 (threshold reached): smooth +1 ScaleUp (2 -> 3), streak -> 0, preserves unrelated fields.
    mk(8, 2, 2, 4, 3, 2, 2, "act", "schedule", 0, 240),
    // 4: Post-step observation 1 at current=3: streak was reset, so 3 -> 4 also waits.
    mk(8, 2, 2, 4, 3, 3, 0, "act", "schedule", 0, 240),
    // 5: Immediate scale-down on first drop (even with pending up_streak=2): drops 3 -> 2, streak -> 0.
    mk(4, 2, 2, 4, 3, 3, 2, "act", "schedule", 0, 240),
    // 6: Zero online runners clamps to min_concurrency=2 (never 0 or 1) and scales down immediately.
    mk(0, 2, 2, 4, 3, 4, 1, "act", "schedule", 0, 240),
    // 7: Shadow mode on scale-down computes decision without mutating ruleset.
    mk(2, 2, 2, 4, 3, 4, 0, "shadow", "schedule", 0, 240),
    // 8: Shadow mode on scale-up threshold computes decision without mutating ruleset.
    mk(8, 2, 2, 4, 3, 2, 2, "shadow", "schedule", 0, 240),
    // 9: Excess online runners clamp to max_concurrency; steady state is NoOp and resets streak.
    mk(20, 2, 2, 4, 3, 4, 2, "act", "schedule", 0, 240),
    // 10: Rapid workflow_run burst within cooldown at threshold-1 streak holds streak unchanged and never scales up (#2118, #2176).
    mk(8, 2, 2, 4, 3, 2, 2, "act", "workflow_run", 30, 240),
    // 11: Rapid workflow_run burst within cooldown at streak=0 holds streak unchanged (never increments).
    mk(8, 2, 2, 4, 3, 2, 0, "act", "workflow_run", 30, 240),
    // 12: Event-driven workflow_run within cooldown on capacity drop executes immediate ScaleDown to floor=2 and resets streak to 0.
    mk(2, 2, 2, 4, 3, 3, 2, "act", "workflow_run", 30, 240),
    // 13: Manual workflow_dispatch within cooldown at threshold-1 streak holds streak unchanged and never scales up.
    mk(8, 2, 2, 4, 3, 2, 2, "act", "workflow_dispatch", 30, 240),
    // 14: Transient 3-runner observation at current=2 stays at floor=2 (NoOp, never drops to 1, #2176).
    mk(3, 2, 2, 4, 3, 2, 0, "act", "workflow_run", 30, 240),
    // 15: Cooled-down workflow_run recovers a ruleset stuck at current=1 up to floor=2 (#2176).
    mk(4, 2, 2, 4, 3, 1, 2, "act", "workflow_run", 240, 240),
  ]

  var index: int
  var current: StepInput
  var result: Verdict

  action visit(i: int): bool = all {
    index' = i,
    current' = cases[i],
    result' = evaluate(cases[i]),
  }

  action init = visit(0)
  action step = visit((index + 1) % cases.length())

  val desiredInBounds =
    current.minConcurrency <= result.desired and result.desired <= current.maxConcurrency

  val floorAtLeastTwo =
    2 <= result.desired

  val zeroRunnersClampsToMin =
    (current.onlineRunners == 0) implies (result.desired == current.minConcurrency)

  val scaleDownImmediate =
    (result.desired < current.current) implies
      (result.decision == "scale_down" and result.target == result.desired and result.nextUpStreak == 0)

  val scaleUpDamped =
    (canAdvanceScaleUp(current.eventName, current.elapsedSecs, current.cooldownSecs)
      and result.desired > current.current
      and current.upStreak + 1 < current.scaleUpThreshold) implies
      (result.decision == "hold_for_scale_up" and result.nextUpStreak == current.upStreak + 1 and not(result.mutatesRuleset))

  val burstWithinCooldownNeverScalesUp =
    (not(canAdvanceScaleUp(current.eventName, current.elapsedSecs, current.cooldownSecs))
      and result.desired > current.current) implies
      (result.decision == "hold_for_scale_up" and result.nextUpStreak == current.upStreak and not(result.mutatesRuleset))

  val scaleUpSafe =
    (result.decision == "scale_up") implies
      (canAdvanceScaleUp(current.eventName, current.elapsedSecs, current.cooldownSecs)
        and current.current < result.target
        and result.target == current.current + 1
        and result.target <= result.desired
        and result.desired <= current.maxConcurrency
        and result.nextUpStreak == 0)

  val steadyNoOp =
    (result.desired == current.current) implies
      (result.decision == "noop" and result.nextUpStreak == 0 and not(result.mutatesRuleset))

  val shadowNeverMutates =
    (current.mode == "shadow") implies not(result.mutatesRuleset)

  val preservesUnrelatedFields = result.preservesUnrelated

  val safe = and {
    desiredInBounds,
    floorAtLeastTwo,
    zeroRunnersClampsToMin,
    scaleDownImmediate,
    scaleUpDamped,
    burstWithinCooldownNeverScalesUp,
    scaleUpSafe,
    steadyNoOp,
    shadowNeverMutates,
    preservesUnrelatedFields,
  }

  val invariant = safe

  run verdictsTest = init
    .expect(result.decision == "noop" and not(result.mutatesRuleset) and result.nextUpStreak == 0)
    .then(step).expect(result.decision == "hold_for_scale_up" and result.nextUpStreak == 1 and not(result.mutatesRuleset))
    .then(step).expect(result.decision == "hold_for_scale_up" and result.nextUpStreak == 2 and not(result.mutatesRuleset))
    .then(step).expect(result.decision == "scale_up" and result.target == 3 and result.nextUpStreak == 0 and result.mutatesRuleset)
    .then(step).expect(result.decision == "hold_for_scale_up" and result.nextUpStreak == 1 and not(result.mutatesRuleset))
    .then(step).expect(result.decision == "scale_down" and result.target == 2 and result.nextUpStreak == 0 and result.mutatesRuleset)
    .then(step).expect(result.decision == "scale_down" and result.target == 2 and result.desired == 2 and result.mutatesRuleset)
    .then(step).expect(result.decision == "scale_down" and result.target == 2 and not(result.mutatesRuleset))
    .then(step).expect(result.decision == "scale_up" and result.target == 3 and not(result.mutatesRuleset))
    .then(step).expect(result.decision == "noop" and result.desired == 4 and result.nextUpStreak == 0 and not(result.mutatesRuleset))
    .then(step).expect(result.decision == "hold_for_scale_up" and result.nextUpStreak == 2 and not(result.mutatesRuleset))
    .then(step).expect(result.decision == "hold_for_scale_up" and result.nextUpStreak == 0 and not(result.mutatesRuleset))
    .then(step).expect(result.decision == "scale_down" and result.target == 2 and result.nextUpStreak == 0 and result.mutatesRuleset)
    .then(step).expect(result.decision == "hold_for_scale_up" and result.nextUpStreak == 2 and not(result.mutatesRuleset))
    .then(step).expect(result.decision == "noop" and result.desired == 2 and result.target == 2 and not(result.mutatesRuleset))
    .then(step).expect(result.decision == "scale_up" and result.desired == 2 and result.target == 2 and result.nextUpStreak == 0 and result.mutatesRuleset)
}
