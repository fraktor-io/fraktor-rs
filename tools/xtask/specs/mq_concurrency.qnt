// SPDX-License-Identifier: Apache-2.0
// spec-kind: boundary
// Asymmetric hysteresis Merge Queue concurrency controller with floor=2, cooldown-gated
// non-scheduled scale-up (#2104, #2118, #2176) and a confirmed scale-down (#2494).
//
// Pekko v2.0.0 has no counterpart. This models a repository tool that sets the concurrency of the
// GitHub merge queue.
//
// The runners are ephemeral: each one unregisters after a job and registers again, so one count can
// be too low although no machine is lost. A cycle whose first count would lower the concurrency
// therefore counts again until one count is enough, or until a count that started at least 180
// seconds after the first is still too low.
//
// One state is one count of a cycle. `init` and `step` choose every recount and its time freely and
// are what `quint verify` checks: any case, then any recounts until the cycle ends. `replayInit` and `replayStep` follow the recounts written in
// `recountsOf` and are what the replay runs through the real code.
module mq_concurrency {
  // Seconds between two counts, and seconds for which the runners must stay too few.
  pure val recountIntervalSecs = 15
  pure val recountWindowSecs = 180

  // A recount that started `elapsedSecs` after the first count. `ok` is false when the read failed.
  type Recount = { online: int, elapsedSecs: int, ok: bool }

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

  pure def desiredFor(c: StepInput, online: int): int =
    computeDesired(online, c.slotsPerEntry, c.minConcurrency, c.maxConcurrency)

  // `peak` is the highest count of the cycle, `recounted` says whether it counted again, and
  // `waited` is when its latest count started. Shadow mode previews from the first count.
  pure def evaluate(c: StepInput, peak: int, recounted: bool, waited: int): Verdict = {
    val desired = desiredFor(c, peak)
    val allowScaleUp = not(recounted) and canAdvanceScaleUp(c.eventName, c.elapsedSecs, c.cooldownSecs)
    val windowPassed = recounted and waited >= recountWindowSecs
    val step =
      if (desired < c.current and c.mode == "act" and not(windowPassed)) {
        { decision: "recount", target: c.current, nextUpStreak: c.upStreak, wantsMutate: false }
      } else if (desired < c.current) {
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

  pure def at(elapsedSecs: int, online: int): Recount = { online: online, elapsedSecs: elapsedSecs, ok: true }
  pure def failedAt(elapsedSecs: int): Recount = { online: 0, elapsedSecs: elapsedSecs, ok: false }

  // One machine of six is lost: every count of the window sees five.
  pure val fiveUntilWindow = [
    at(15, 5), at(30, 5), at(45, 5), at(60, 5), at(75, 5), at(90, 5),
    at(105, 5), at(120, 5), at(135, 5), at(150, 5), at(165, 5), at(180, 5),
  ]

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
    // 5: One machine of six is lost: five on every count for 180s, so 3 -> 2 (even with pending up_streak=2), streak -> 0.
    mk(5, 2, 2, 4, 3, 3, 2, "act", "schedule", 0, 240),
    // 6: Zero online runners clamps to min_concurrency=2 (never 0 or 1); a slow API leaves only two recounts before the window ends.
    mk(0, 2, 2, 4, 3, 4, 1, "act", "schedule", 0, 240),
    // 7: Shadow mode previews the scale-down from the first count, without a recount or a mutation.
    mk(2, 2, 2, 4, 3, 4, 0, "shadow", "schedule", 0, 240),
    // 8: Shadow mode on scale-up threshold computes decision without mutating ruleset.
    mk(8, 2, 2, 4, 3, 2, 2, "shadow", "schedule", 0, 240),
    // 9: Excess online runners clamp to max_concurrency; steady state is NoOp and resets streak.
    mk(20, 2, 2, 4, 3, 4, 2, "act", "schedule", 0, 240),
    // 10: Rapid workflow_run burst within cooldown at threshold-1 streak holds streak unchanged and never scales up (#2118, #2176).
    mk(8, 2, 2, 4, 3, 2, 2, "act", "workflow_run", 30, 240),
    // 11: Rapid workflow_run burst within cooldown at streak=0 holds streak unchanged (never increments).
    mk(8, 2, 2, 4, 3, 2, 0, "act", "workflow_run", 30, 240),
    // 12: Event-driven workflow_run within cooldown lowers to floor=2 once the shortage outlasts the window, and resets streak to 0.
    mk(2, 2, 2, 4, 3, 3, 2, "act", "workflow_run", 30, 240),
    // 13: Manual workflow_dispatch within cooldown at threshold-1 streak holds streak unchanged and never scales up.
    mk(8, 2, 2, 4, 3, 2, 2, "act", "workflow_dispatch", 30, 240),
    // 14: A 3-runner count at current=2 stays at floor=2 (NoOp, never drops to 1, #2176).
    mk(3, 2, 2, 4, 3, 2, 0, "act", "workflow_run", 30, 240),
    // 15: Cooled-down workflow_run recovers a ruleset stuck at current=1 up to floor=2 (#2176).
    mk(4, 2, 2, 4, 3, 1, 2, "act", "workflow_run", 240, 240),
    // 16: A runner is being replaced: five, then six again. Keeps 3 (#2494).
    mk(5, 2, 2, 4, 3, 3, 0, "act", "workflow_run", 30, 240),
    // 17: The runner returns only in the count that ends the window. Keeps 3.
    mk(5, 2, 2, 4, 3, 3, 0, "act", "workflow_run", 30, 240),
    // 18: A count at 179s does not end the window; the next one at 194s does.
    mk(5, 2, 2, 4, 3, 3, 0, "act", "workflow_run", 30, 240),
    // 19: Two machines of eight are lost while others are replaced: 3, 6, 4. Lowers 4 -> 3 for the highest count, not to 2.
    mk(3, 2, 2, 4, 3, 4, 0, "act", "schedule", 0, 240),
    // 20: More runners than needed appear during a recount: holds the streak at 2 and never raises in this cycle.
    mk(5, 2, 2, 4, 3, 3, 2, "act", "schedule", 0, 240),
    // 21: A recount fails: the cycle fails and nothing is written.
    mk(5, 2, 2, 4, 3, 3, 2, "act", "schedule", 0, 240),
  ]

  // The recounts that `replayStep` takes in each case that counts again.
  pure def recountsOf(i: int): List[Recount] =
    if (i == 5) fiveUntilWindow
    else if (i == 6) [at(90, 0), at(180, 0)]
    else if (i == 12) [at(60, 2), at(120, 2), at(195, 2)]
    else if (i == 16) [at(15, 6)]
    else if (i == 17) [at(90, 5), at(179, 5), at(194, 6)]
    else if (i == 18) [at(179, 5), at(194, 5)]
    else if (i == 19) [at(90, 6), at(180, 4)]
    else if (i == 20) [at(15, 5), at(30, 8)]
    else if (i == 21) [at(15, 5), failedAt(30)]
    else []

  var index: int
  var current: StepInput
  // Number of recounts that this cycle has started, and the highest count so far.
  var recounts: int
  var peak: int
  // Whether any count of this cycle was enough for the current concurrency.
  var enoughOnce: bool
  // When the latest count of this cycle started, in seconds since the first one.
  var waitedSecs: int
  var result: Verdict

  pure def enough(c: StepInput, online: int): bool = desiredFor(c, online) >= c.current

  pure def max(a: int, b: int): int = if (a > b) a else b

  action visit(i: int): bool = all {
    index' = i,
    current' = cases[i],
    recounts' = 0,
    peak' = cases[i].onlineRunners,
    enoughOnce' = enough(cases[i], cases[i].onlineRunners),
    waitedSecs' = 0,
    result' = evaluate(cases[i], cases[i].onlineRunners, false, 0),
  }

  action recount(r: Recount): bool = all {
    result.decision == "recount",
    index' = index,
    current' = current,
    recounts' = recounts + 1,
    peak' = if (r.ok) max(peak, r.online) else peak,
    enoughOnce' = (enoughOnce or (r.ok and enough(current, r.online))),
    waitedSecs' = r.elapsedSecs,
    result' =
      if (r.ok) evaluate(current, max(peak, r.online), true, r.elapsedSecs)
      else { ...result, decision: "recount_failed" },
  }

  action init = {
    nondet i = cases.indices().oneOf()
    visit(i)
  }

  action step =
    if (result.decision == "recount") {
      nondet online = 0.to(9).oneOf()
      nondet pause = Set(recountIntervalSecs, 16, 44, 90, 240).oneOf()
      nondet ok = Set(true, false).oneOf()
      recount({ online: online, elapsedSecs: waitedSecs + pause, ok: ok })
    } else all {
      index' = index,
      current' = current,
      recounts' = recounts,
      peak' = peak,
      enoughOnce' = enoughOnce,
      waitedSecs' = waitedSecs,
      result' = result,
    }

  action replayInit = visit(0)

  action replayStep =
    if (result.decision == "recount") recount(recountsOf(index)[recounts])
    else visit((index + 1) % cases.length())

  val desiredInBounds =
    current.minConcurrency <= result.desired and result.desired <= current.maxConcurrency

  val floorAtLeastTwo =
    2 <= result.desired

  val zeroRunnersClampsToMin =
    (peak == 0) implies (result.desired == current.minConcurrency)

  // The next four state the promise on the counts themselves, not on the rule that `evaluate` uses.
  val failed = result.decision == "recount_failed"

  // The runners stayed too few for the whole window: the concurrency always drops, to the value for
  // the highest count.
  val lastingShortageLowers =
    (current.mode == "act" and not(failed) and not(enoughOnce) and waitedSecs >= recountWindowSecs) implies
      (result.decision == "scale_down" and result.mutatesRuleset and result.nextUpStreak == 0
        and result.target == desiredFor(current, peak))

  // One count was enough, or the window has not passed: the concurrency never drops.
  val shortGapNeverLowers =
    (current.mode == "act" and (enoughOnce or waitedSecs < recountWindowSecs or recounts == 0)) implies
      result.decision != "scale_down"

  // A cycle that counted again lowers, keeps or fails. It never raises and never advances the streak.
  val recountNeverRaises =
    (waitedSecs > 0) implies
      (result.decision != "scale_up" and result.nextUpStreak <= current.upStreak
        and (result.mutatesRuleset implies result.target < current.current))

  val undecidedOrFailedWritesNothing =
    (result.decision == "recount" or failed) implies
      (not(result.mutatesRuleset) and result.target == current.current and result.nextUpStreak == current.upStreak)

  // Only a first count that would lower the concurrency in act mode starts recounting.
  val onlyAShortageRecounts =
    (result.decision == "recount" or waitedSecs > 0) implies
      (current.mode == "act" and desiredFor(current, current.onlineRunners) < current.current)

  val scaleDownStepsToDesired =
    (result.decision == "scale_down") implies
      (result.target == result.desired and result.desired < current.current and result.nextUpStreak == 0)

  val scaleUpDamped =
    (waitedSecs == 0 and canAdvanceScaleUp(current.eventName, current.elapsedSecs, current.cooldownSecs)
      and result.desired > current.current
      and current.upStreak + 1 < current.scaleUpThreshold) implies
      (result.decision == "hold_for_scale_up" and result.nextUpStreak == current.upStreak + 1 and not(result.mutatesRuleset))

  val burstWithinCooldownNeverScalesUp =
    ((waitedSecs > 0 or not(canAdvanceScaleUp(current.eventName, current.elapsedSecs, current.cooldownSecs)))
      and not(failed)
      and result.desired > current.current) implies
      (result.decision == "hold_for_scale_up" and result.nextUpStreak == current.upStreak and not(result.mutatesRuleset))

  val scaleUpSafe =
    (result.decision == "scale_up") implies
      (waitedSecs == 0
        and canAdvanceScaleUp(current.eventName, current.elapsedSecs, current.cooldownSecs)
        and current.current < result.target
        and result.target == current.current + 1
        and result.target <= result.desired
        and result.desired <= current.maxConcurrency
        and result.nextUpStreak == 0)

  val steadyNoOp =
    (result.desired == current.current and not(failed)) implies
      (result.decision == "noop" and result.nextUpStreak == 0 and not(result.mutatesRuleset))

  val shadowNeverMutates =
    (current.mode == "shadow") implies not(result.mutatesRuleset)

  val preservesUnrelatedFields = result.preservesUnrelated

  val safe = and {
    desiredInBounds,
    floorAtLeastTwo,
    zeroRunnersClampsToMin,
    lastingShortageLowers,
    shortGapNeverLowers,
    recountNeverRaises,
    undecidedOrFailedWritesNothing,
    onlyAShortageRecounts,
    scaleDownStepsToDesired,
    scaleUpDamped,
    burstWithinCooldownNeverScalesUp,
    scaleUpSafe,
    steadyNoOp,
    shadowNeverMutates,
    preservesUnrelatedFields,
  }

  val invariant = safe

  run verdictsTest = replayInit
    .expect(result.decision == "noop" and not(result.mutatesRuleset) and result.nextUpStreak == 0)
    .then(replayStep).expect(result.decision == "hold_for_scale_up" and result.nextUpStreak == 1 and not(result.mutatesRuleset))
    .then(replayStep).expect(result.decision == "hold_for_scale_up" and result.nextUpStreak == 2 and not(result.mutatesRuleset))
    .then(replayStep).expect(result.decision == "scale_up" and result.target == 3 and result.nextUpStreak == 0 and result.mutatesRuleset)
    .then(replayStep).expect(result.decision == "hold_for_scale_up" and result.nextUpStreak == 1 and not(result.mutatesRuleset))
    // Case 5: 12 recounts before the decision.
    .then(12.reps(_ => replayStep.expect(result.decision == "recount" and not(result.mutatesRuleset) and result.nextUpStreak == current.upStreak)))
    .then(replayStep).expect(result.decision == "scale_down" and result.target == 2 and result.nextUpStreak == 0 and result.mutatesRuleset)
    // Case 6: 2 recounts before the decision.
    .then(2.reps(_ => replayStep.expect(result.decision == "recount" and not(result.mutatesRuleset) and result.nextUpStreak == current.upStreak)))
    .then(replayStep).expect(result.decision == "scale_down" and result.target == 2 and result.desired == 2 and result.mutatesRuleset)
    .then(replayStep).expect(result.decision == "scale_down" and result.target == 2 and not(result.mutatesRuleset))
    .then(replayStep).expect(result.decision == "scale_up" and result.target == 3 and not(result.mutatesRuleset))
    .then(replayStep).expect(result.decision == "noop" and result.desired == 4 and result.nextUpStreak == 0 and not(result.mutatesRuleset))
    .then(replayStep).expect(result.decision == "hold_for_scale_up" and result.nextUpStreak == 2 and not(result.mutatesRuleset))
    .then(replayStep).expect(result.decision == "hold_for_scale_up" and result.nextUpStreak == 0 and not(result.mutatesRuleset))
    // Case 12: 3 recounts before the decision.
    .then(3.reps(_ => replayStep.expect(result.decision == "recount" and not(result.mutatesRuleset) and result.nextUpStreak == current.upStreak)))
    .then(replayStep).expect(result.decision == "scale_down" and result.target == 2 and result.nextUpStreak == 0 and result.mutatesRuleset)
    .then(replayStep).expect(result.decision == "hold_for_scale_up" and result.nextUpStreak == 2 and not(result.mutatesRuleset))
    .then(replayStep).expect(result.decision == "noop" and result.desired == 2 and result.target == 2 and not(result.mutatesRuleset))
    .then(replayStep).expect(result.decision == "scale_up" and result.desired == 2 and result.target == 2 and result.nextUpStreak == 0 and result.mutatesRuleset)
    // Case 16: one count of six ends the cycle and keeps 3.
    .then(replayStep).expect(result.decision == "recount")
    .then(replayStep).expect(result.decision == "noop" and result.target == 3 and not(result.mutatesRuleset))
    // Case 17: the count that ends the window finds six.
    .then(3.reps(_ => replayStep.expect(result.decision == "recount")))
    .then(replayStep).expect(result.decision == "noop" and result.target == 3 and not(result.mutatesRuleset))
    // Case 18: not at 179s, but at 194s.
    .then(2.reps(_ => replayStep.expect(result.decision == "recount")))
    .then(replayStep).expect(result.decision == "scale_down" and result.target == 2 and result.mutatesRuleset)
    // Case 19: the highest count decides.
    .then(2.reps(_ => replayStep.expect(result.decision == "recount")))
    .then(replayStep).expect(result.decision == "scale_down" and result.target == 3 and result.mutatesRuleset)
    // Case 20: no raise and no streak step after a recount.
    .then(2.reps(_ => replayStep.expect(result.decision == "recount")))
    .then(replayStep).expect(result.decision == "hold_for_scale_up" and result.nextUpStreak == 2 and result.target == 3)
    // Case 21: a failed recount writes nothing.
    .then(2.reps(_ => replayStep.expect(result.decision == "recount")))
    .then(replayStep).expect(result.decision == "recount_failed" and result.target == 3 and not(result.mutatesRuleset))
}
