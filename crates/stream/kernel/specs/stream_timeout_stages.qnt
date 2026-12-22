// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// Clean-room Quint specification of the timeout and delay stages of Timers.scala:
// initialTimeout, completionTimeout, idleTimeout, backpressureTimeout and initialDelay
// (Pekko v2.0.0, commit 9fbd2283b1cf701c90a1223bf621942c191db61f).
//
// Sources:
//   - stream/src/main/scala/org/apache/pekko/stream/impl/Timers.scala:44-52 (timeoutCheckInterval)
//   - stream/src/main/scala/org/apache/pekko/stream/impl/Timers.scala:54-80 (Initial)
//   - stream/src/main/scala/org/apache/pekko/stream/impl/Timers.scala:82-101 (Completion)
//   - stream/src/main/scala/org/apache/pekko/stream/impl/Timers.scala:103-131 (Idle)
//   - stream/src/main/scala/org/apache/pekko/stream/impl/Timers.scala:133-166 (BackpressureTimeout)
//   - stream/src/main/scala/org/apache/pekko/stream/impl/Timers.scala:210-235 (DelayInitial)
//
// Time moves in ticks of one check interval. The timeout and the initial delay are
// TIMEOUT_TICKS ticks; a 300 ms timeout has a 100 ms check interval, so it is 3 ticks.
// Initial, Completion and DelayInitial schedule one timer for the timeout at preStart.
// Idle and BackpressureTimeout check their deadline on a fixed-delay timer of one tick and
// fail only once the deadline has passed (`nextDeadline - now < 0`).
module stream_timeout_stages {
  pure val TIMEOUT_TICKS = 3
  pure val MAX_TICKS = 6
  pure val MAX_ELEMENTS = 2

  // 0 = Initial, 1 = Completion, 2 = Idle, 3 = BackpressureTimeout, 4 = DelayInitial
  var stage: int
  var now: int
  // Downstream pulled and waits for an element.
  var demand: bool
  // The stage pulled upstream and waits for an element.
  var upstreamPulled: bool
  var emitted: int
  // The tick at which the stage failed with its timeout, or -1.
  var failedAt: int
  var completed: bool
  // Initial: `initialHasPassed`.
  var firstPassed: bool
  // Idle and BackpressureTimeout: `nextDeadline`, in ticks.
  var nextDeadline: int
  // BackpressureTimeout: `waitingDemand`.
  var waitingDemand: bool
  // DelayInitial: `open`.
  var open: bool

  pure def timesOut(s: int, t: int, passed: bool, deadline: int, waiting: bool): bool = or {
    s == 0 and t == TIMEOUT_TICKS and not(passed),
    s == 1 and t == TIMEOUT_TICKS,
    s == 2 and t > deadline,
    s == 3 and waiting and t > deadline,
  }

  // preStart: the deadlines start at the timeout, and BackpressureTimeout waits for demand.
  action start(s: int): bool = all {
    0 <= s,
    s <= 4,
    stage' = s,
    now' = 0,
    demand' = false,
    upstreamPulled' = false,
    emitted' = 0,
    failedAt' = -1,
    completed' = false,
    firstPassed' = false,
    nextDeadline' = TIMEOUT_TICKS,
    waitingDemand' = true,
    open' = false,
  }

  action init: bool = {
    nondet s = 0.to(4).oneOf()
    start(s)
  }

  // onPull: every stage pulls upstream, except DelayInitial before it opens.
  // BackpressureTimeout stops waiting for demand.
  action downstreamPull: bool = all {
    failedAt < 0,
    not(completed),
    not(demand),
    stage' = stage,
    now' = now,
    demand' = true,
    upstreamPulled' = (upstreamPulled or stage != 4 or open),
    emitted' = emitted,
    failedAt' = failedAt,
    completed' = completed,
    firstPassed' = firstPassed,
    nextDeadline' = nextDeadline,
    waitingDemand' = if (stage == 3) false else waitingDemand,
    open' = open,
  }

  // onPush: the element passes downstream. Initial records that it passed, Idle moves its
  // deadline, and BackpressureTimeout moves its deadline and waits for demand again.
  action upstreamPush: bool = all {
    failedAt < 0,
    not(completed),
    upstreamPulled,
    emitted < MAX_ELEMENTS,
    stage' = stage,
    now' = now,
    demand' = false,
    upstreamPulled' = false,
    emitted' = emitted + 1,
    failedAt' = failedAt,
    completed' = completed,
    firstPassed' = true,
    nextDeadline' = if (stage == 2 or stage == 3) now + TIMEOUT_TICKS else nextDeadline,
    waitingDemand' = if (stage == 3) true else waitingDemand,
    open' = open,
  }

  // onUpstreamFinish completes the stage, which stops its timers.
  action upstreamFinish: bool = all {
    failedAt < 0,
    not(completed),
    stage' = stage,
    now' = now,
    demand' = demand,
    upstreamPulled' = upstreamPulled,
    emitted' = emitted,
    failedAt' = failedAt,
    completed' = true,
    firstPassed' = firstPassed,
    nextDeadline' = nextDeadline,
    waitingDemand' = waitingDemand,
    open' = open,
  }

  // One check interval passes. A running stage's due timer fires: the timeouts fail the
  // stage, and DelayInitial opens and pulls upstream when downstream already waits.
  action tick: bool = {
    val t = now + 1
    val running = failedAt < 0 and not(completed)
    all {
      now < MAX_TICKS,
      stage' = stage,
      now' = t,
      demand' = demand,
      upstreamPulled' = (upstreamPulled or (running and stage == 4 and t == TIMEOUT_TICKS and demand)),
      emitted' = emitted,
      failedAt' = if (running and timesOut(stage, t, firstPassed, nextDeadline, waitingDemand)) t else failedAt,
      completed' = completed,
      firstPassed' = firstPassed,
      nextDeadline' = nextDeadline,
      waitingDemand' = waitingDemand,
      open' = (open or (running and stage == 4 and t == TIMEOUT_TICKS)),
    }
  }

  action step: bool = any {
    downstreamPull,
    upstreamPush,
    upstreamFinish,
    tick,
  }

  // --- Invariants ---
  val initialFailsOnlyWithoutElementAtTimeout =
    (stage == 0 and failedAt >= 0) implies (failedAt == TIMEOUT_TICKS and not(firstPassed))
  val completionFailsAtTimeout = (stage == 1 and failedAt >= 0) implies failedAt == TIMEOUT_TICKS
  val idleFailsOnlyPastDeadline = (stage == 2 and failedAt >= 0) implies failedAt > nextDeadline
  val backpressureFailsOnlyWhileWaiting =
    (stage == 3 and failedAt >= 0) implies (waitingDemand and failedAt > nextDeadline)
  val delayHoldsUpstreamUntilOpen =
    (stage == 4) implies (failedAt < 0 and ((now < TIMEOUT_TICKS) implies (not(upstreamPulled) and emitted == 0)))
  val terminalIsExclusive = not(failedAt >= 0 and completed)

  val invariant = and {
    initialFailsOnlyWithoutElementAtTimeout,
    completionFailsAtTimeout,
    idleFailsOnlyPastDeadline,
    backpressureFailsOnlyWhileWaiting,
    delayHoldsUpstreamUntilOpen,
    terminalIsExclusive,
  }

  // --- Positive witness runs ---
  run initialTimeoutFailsWithoutFirstElementTest =
    start(0)
      .then(downstreamPull)
      .then(tick)
      .then(tick)
      .then(tick)
      .then(tick)
      .expect(and { invariant, failedAt == TIMEOUT_TICKS, emitted == 0 })

  run initialTimeoutPassesAfterFirstElementTest =
    start(0)
      .then(downstreamPull)
      .then(upstreamPush)
      .then(downstreamPull)
      .then(tick)
      .then(tick)
      .then(tick)
      .then(tick)
      .expect(and { invariant, failedAt < 0, emitted == 1 })

  run completionTimeoutFailsWhileElementsFlowTest =
    start(1)
      .then(downstreamPull)
      .then(upstreamPush)
      .then(downstreamPull)
      .then(tick)
      .then(tick)
      .then(tick)
      .then(tick)
      .expect(and { invariant, failedAt == TIMEOUT_TICKS, emitted == 1 })

  run completionBeforeTimeoutTest =
    start(1)
      .then(downstreamPull)
      .then(upstreamPush)
      .then(upstreamFinish)
      .then(tick)
      .then(tick)
      .then(tick)
      .then(tick)
      .expect(and { invariant, completed, failedAt < 0 })

  run idleTimeoutResetByElementTest =
    start(2)
      .then(downstreamPull)
      .then(tick)
      .then(upstreamPush)
      .then(downstreamPull)
      .then(tick)
      .then(tick)
      .then(tick)
      .then(tick)
      .then(tick)
      .expect(and { invariant, failedAt == 5, emitted == 1 })

  run backpressureTimeoutWithoutDemandTest =
    start(3)
      .then(downstreamPull)
      .then(upstreamPush)
      .then(tick)
      .then(tick)
      .then(tick)
      .then(tick)
      .then(tick)
      .expect(and { invariant, failedAt == 4, emitted == 1 })

  run backpressureDemandKeepsStreamTest =
    start(3)
      .then(downstreamPull)
      .then(upstreamPush)
      .then(downstreamPull)
      .then(tick)
      .then(tick)
      .then(tick)
      .then(tick)
      .then(tick)
      .expect(and { invariant, failedAt < 0, emitted == 1 })

  run initialDelayHoldsDemandTest =
    start(4)
      .then(downstreamPull)
      .then(tick)
      .then(tick)
      .then(tick)
      .then(upstreamPush)
      .then(downstreamPull)
      .then(upstreamPush)
      .expect(and { invariant, emitted == 2, failedAt < 0 })
}
