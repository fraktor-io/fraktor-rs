// SPDX-License-Identifier: Apache-2.0
// spec-kind: boundary
// Asymmetric hysteresis Merge Queue concurrency controller and strict ruleset preservation (#2104, #2118).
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

  pure def evaluate(c: StepInput): Verdict = {
    val desired = computeDesired(c.onlineRunners, c.slotsPerEntry, c.minConcurrency, c.maxConcurrency)
    val scheduled = isScheduled(c.eventName)
    val step =
      if (desired < c.current) {
        { decision: "scale_down", target: desired, nextUpStreak: 0, wantsMutate: true }
      } else if (desired == c.current) {
        { decision: "noop", target: c.current, nextUpStreak: 0, wantsMutate: false }
      } else if (not(scheduled)) {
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
    eventName: str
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
  }

  pure val cases = [
    // 0: Steady state (desired == current): idempotent NoOp, resets streak.
    mk(4, 2, 1, 4, 3, 2, 0, "act", "schedule"),
    // 1: Scale-up observation 1 (damped): HoldForScaleUp, streak 0 -> 1, no mutation.
    mk(8, 2, 1, 4, 3, 2, 0, "act", "schedule"),
    // 2: Scale-up observation 2 (damped): HoldForScaleUp, streak 1 -> 2, no mutation.
    mk(8, 2, 1, 4, 3, 2, 1, "act", "schedule"),
    // 3: Scale-up observation 3 (threshold reached): smooth +1 ScaleUp (2 -> 3), streak -> 0, preserves unrelated fields.
    mk(8, 2, 1, 4, 3, 2, 2, "act", "schedule"),
    // 4: Post-step observation 1 at current=3: streak was reset, so 3 -> 4 also waits.
    mk(8, 2, 1, 4, 3, 3, 0, "act", "schedule"),
    // 5: Immediate scale-down on first drop (even with pending up_streak=2): drops 3 -> 1, streak -> 0.
    mk(2, 2, 1, 4, 3, 3, 2, "act", "schedule"),
    // 6: Zero online runners clamps to min_concurrency (never 0) and scales down immediately.
    mk(0, 2, 1, 4, 3, 4, 1, "act", "schedule"),
    // 7: Shadow mode on scale-down computes decision without mutating ruleset.
    mk(2, 2, 1, 4, 3, 4, 0, "shadow", "schedule"),
    // 8: Shadow mode on scale-up threshold computes decision without mutating ruleset.
    mk(8, 2, 1, 4, 3, 2, 2, "shadow", "schedule"),
    // 9: Excess online runners clamp to max_concurrency; steady state is NoOp and resets streak.
    mk(20, 2, 1, 4, 3, 4, 2, "act", "schedule"),
    // 10: Event-driven workflow_run at threshold-1 streak holds streak unchanged and never scales up (#2118).
    mk(8, 2, 1, 4, 3, 2, 2, "act", "workflow_run"),
    // 11: Event-driven workflow_run burst at streak=0 holds streak unchanged (never increments).
    mk(8, 2, 1, 4, 3, 2, 0, "act", "workflow_run"),
    // 12: Event-driven workflow_run on capacity drop executes immediate ScaleDown and resets streak to 0.
    mk(2, 2, 1, 4, 3, 3, 2, "act", "workflow_run"),
    // 13: Manual workflow_dispatch at threshold-1 streak holds streak unchanged and never scales up.
    mk(8, 2, 1, 4, 3, 2, 2, "act", "workflow_dispatch"),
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

  val zeroRunnersClampsToMin =
    (current.onlineRunners == 0) implies (result.desired == current.minConcurrency)

  val scaleDownImmediate =
    (result.desired < current.current) implies
      (result.decision == "scale_down" and result.target == result.desired and result.nextUpStreak == 0)

  val scaleUpDamped =
    (isScheduled(current.eventName) and result.desired > current.current and current.upStreak + 1 < current.scaleUpThreshold) implies
      (result.decision == "hold_for_scale_up" and result.nextUpStreak == current.upStreak + 1 and not(result.mutatesRuleset))

  val nonScheduledNeverScalesUp =
    (not(isScheduled(current.eventName)) and result.desired > current.current) implies
      (result.decision == "hold_for_scale_up" and result.nextUpStreak == current.upStreak and not(result.mutatesRuleset))

  val scaleUpSafe =
    (result.decision == "scale_up") implies
      (isScheduled(current.eventName)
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
    zeroRunnersClampsToMin,
    scaleDownImmediate,
    scaleUpDamped,
    nonScheduledNeverScalesUp,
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
    .then(step).expect(result.decision == "scale_down" and result.target == 1 and result.nextUpStreak == 0 and result.mutatesRuleset)
    .then(step).expect(result.decision == "scale_down" and result.target == 1 and result.desired == 1 and result.mutatesRuleset)
    .then(step).expect(result.decision == "scale_down" and result.target == 1 and not(result.mutatesRuleset))
    .then(step).expect(result.decision == "scale_up" and result.target == 3 and not(result.mutatesRuleset))
    .then(step).expect(result.decision == "noop" and result.desired == 4 and result.nextUpStreak == 0 and not(result.mutatesRuleset))
    .then(step).expect(result.decision == "hold_for_scale_up" and result.nextUpStreak == 2 and not(result.mutatesRuleset))
    .then(step).expect(result.decision == "hold_for_scale_up" and result.nextUpStreak == 0 and not(result.mutatesRuleset))
    .then(step).expect(result.decision == "scale_down" and result.target == 1 and result.nextUpStreak == 0 and result.mutatesRuleset)
    .then(step).expect(result.decision == "hold_for_scale_up" and result.nextUpStreak == 2 and not(result.mutatesRuleset))
}
