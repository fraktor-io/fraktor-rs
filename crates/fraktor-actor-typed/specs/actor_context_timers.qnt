// spec-kind: interface
// Typed ActorContext timers (`Behaviors.withTimers` / `TimerScheduler`) and
// `scheduleOnce` in BehaviorTestKit (#1335), from Pekko v2.0.0 only:
// - `actor-testkit-typed/src/main/scala/org/apache/pekko/actor/testkit/typed/internal/EffectfulActorContext.scala`
//   (`scheduleOnce`, `mkTimer`, lines 158-209)
// - `actor-testkit-typed/src/main/scala/org/apache/pekko/actor/testkit/typed/Effect.scala`
//   (`Scheduled`, `TimerScheduled`, `TimerCancelled`)
// - `actor-testkit-typed/src/main/scala/org/apache/pekko/actor/testkit/typed/internal/StubbedActorContext.scala`
//   (`spawn`, lines 115-129: a child is a `BehaviorTestKitImpl` of its own,
//   which starts the child's behavior and records its timers in its own
//   effect queue, #1989)
//
// `phase` 0 is the behavior starting (its `setup`, where `withTimers` takes
// the scheduler the later actions use), and `takeOver` is the test kit taking
// the started actor over (`BehaviorTestKitImpl` for the root, `childTestKit`
// for a child). The records and the active timers of the start carry over.
//
// Scope & check size:
// - 2 timer keys ("k1", "k2"), 3 modes (1 = single, 2 = fixedDelay, 3 = fixedRate),
//   bounded by `max_steps = 6` (`full_max_steps = 7`) in
//   `quint-verify/actor_context_timers.json`; `takeOver` takes one of the steps.
// - Every action (`startTimer`, `takeOver`, `sendTimer`, `cancelTimer`,
//   `cancelAllTimers`, `scheduleOnce`) is exercised by the `run` tests and
//   reachable from `init`.
// - What is NOT modeled here: real wall-clock scheduling in
//   `ActorContextAdapter` (tracked by #1967) and arbitrary key hash collisions.
module actor_context_timers {
  pure val Keys = Set("k1", "k2")
  // 0 = inactive, 1 = single, 2 = fixedDelay, 3 = fixedRate
  pure val Modes = Set(1, 2, 3)
  pure val MaxEffects = 6

  var phase: int
  var k1Mode: int
  var k2Mode: int
  var activeCount: int
  // The timers started and not ended yet, by key, independent of the table
  // the test kit reads.
  var k1Live: bool
  var k2Live: bool

  var timerScheduledCalls: int
  var timerCancelledEffects: int
  var scheduledOnceCalls: int
  var overridingCount: int
  var deliveredCount: int

  // Recorded effect tags in emission order:
  // "TimerScheduled:k1:1:false", "TimerCancelled:k1", "Scheduled", etc.
  var effects: List[str]
  // Last action parameters for MBT replay projection.
  var lastKey: str
  var lastMode: int

  pure def modeOf(key: str, m1: int, m2: int): int =
    if (key == "k1") m1 else m2

  pure def isActiveInt(m: int): int =
    if (m != 0) 1 else 0

  pure def modeTag(m: int): str =
    if (m == 1) "single" else if (m == 2) "fixedDelay" else "fixedRate"

  pure def schedTag(key: str, mode: int, overriding: bool): str =
    if (key == "k1")
      if (mode == 1) (if (overriding) "TimerScheduled:k1:single:true" else "TimerScheduled:k1:single:false")
      else if (mode == 2) (if (overriding) "TimerScheduled:k1:fixedDelay:true" else "TimerScheduled:k1:fixedDelay:false")
      else (if (overriding) "TimerScheduled:k1:fixedRate:true" else "TimerScheduled:k1:fixedRate:false")
    else
      if (mode == 1) (if (overriding) "TimerScheduled:k2:single:true" else "TimerScheduled:k2:single:false")
      else if (mode == 2) (if (overriding) "TimerScheduled:k2:fixedDelay:true" else "TimerScheduled:k2:fixedDelay:false")
      else (if (overriding) "TimerScheduled:k2:fixedRate:true" else "TimerScheduled:k2:fixedRate:false")

  action init = all {
    phase' = 0,
    k1Live' = false,
    k2Live' = false,
    k1Mode' = 0,
    k2Mode' = 0,
    activeCount' = 0,
    timerScheduledCalls' = 0,
    timerCancelledEffects' = 0,
    scheduledOnceCalls' = 0,
    overridingCount' = 0,
    deliveredCount' = 0,
    effects' = [],
    lastKey' = "",
    lastMode' = 0,
  }

  // `TimerScheduler.startSingleTimer` / `startTimerWithFixedDelay` / `startTimerAtFixedRate`
  action startTimer(key: str, mode: int): bool = all {
    key == "k1" or key == "k2",
    mode == 1 or mode == 2 or mode == 3,
    effects.length() < MaxEffects,
    val wasActive = modeOf(key, k1Mode, k2Mode) != 0
    all {
      phase' = phase,
      k1Live' = (k1Live or key == "k1"),
      k2Live' = (k2Live or key == "k2"),
      k1Mode' = if (key == "k1") mode else k1Mode,
      k2Mode' = if (key == "k2") mode else k2Mode,
      activeCount' = if (wasActive) activeCount else activeCount + 1,
      timerScheduledCalls' = timerScheduledCalls + 1,
      timerCancelledEffects' = timerCancelledEffects,
      scheduledOnceCalls' = scheduledOnceCalls,
      overridingCount' = if (wasActive) overridingCount + 1 else overridingCount,
      deliveredCount' = deliveredCount,
      effects' = effects.append(schedTag(key, mode, wasActive)),
      lastKey' = key,
      lastMode' = mode,
    }
  }

  // `Effect.TimerScheduled.send()`: delivers if active; deactivates only SingleMode.
  action sendTimer(key: str): bool = all {
    phase == 1,
    key == "k1" or key == "k2",
    val m = modeOf(key, k1Mode, k2Mode)
    val deactivates = m == 1
    all {
      phase' = phase,
      k1Live' = (k1Live and not(key == "k1" and deactivates)),
      k2Live' = (k2Live and not(key == "k2" and deactivates)),
      k1Mode' = if (key == "k1" and deactivates) 0 else k1Mode,
      k2Mode' = if (key == "k2" and deactivates) 0 else k2Mode,
      activeCount' = if (deactivates) activeCount - 1 else activeCount,
      timerScheduledCalls' = timerScheduledCalls,
      timerCancelledEffects' = timerCancelledEffects,
      scheduledOnceCalls' = scheduledOnceCalls,
      overridingCount' = overridingCount,
      deliveredCount' = if (m != 0) deliveredCount + 1 else deliveredCount,
      effects' = effects,
      lastKey' = key,
      lastMode' = 0,
    }
  }

  // `TimerScheduler.cancel(key)`: emits `TimerCancelled(key)` only if `key` is active.
  action cancelTimer(key: str): bool = all {
    phase == 1,
    key == "k1" or key == "k2",
    val wasActive = modeOf(key, k1Mode, k2Mode) != 0
    all {
      not(wasActive) or effects.length() < MaxEffects,
      phase' = phase,
      k1Live' = (k1Live and key != "k1"),
      k2Live' = (k2Live and key != "k2"),
      k1Mode' = if (key == "k1") 0 else k1Mode,
      k2Mode' = if (key == "k2") 0 else k2Mode,
      activeCount' = if (wasActive) activeCount - 1 else activeCount,
      timerScheduledCalls' = timerScheduledCalls,
      timerCancelledEffects' = if (wasActive) timerCancelledEffects + 1 else timerCancelledEffects,
      scheduledOnceCalls' = scheduledOnceCalls,
      overridingCount' = overridingCount,
      deliveredCount' = deliveredCount,
      effects' = if (wasActive) effects.append(if (key == "k1") "TimerCancelled:k1" else "TimerCancelled:k2") else effects,
      lastKey' = key,
      lastMode' = 0,
    }
  }

  // `TimerScheduler.cancelAll()`: cancels every active timer in deterministic order.
  action cancelAllTimers: bool = all {
    phase == 1,
    effects.length() + activeCount <= MaxEffects,
    val addK1 = if (k1Mode != 0) effects.append("TimerCancelled:k1") else effects
    val addBoth = if (k2Mode != 0) addK1.append("TimerCancelled:k2") else addK1
    all {
      phase' = phase,
      k1Live' = false,
      k2Live' = false,
      k1Mode' = 0,
      k2Mode' = 0,
      activeCount' = 0,
      timerScheduledCalls' = timerScheduledCalls,
      timerCancelledEffects' = timerCancelledEffects + activeCount,
      scheduledOnceCalls' = scheduledOnceCalls,
      overridingCount' = overridingCount,
      deliveredCount' = deliveredCount,
      effects' = addBoth,
      lastKey' = "",
      lastMode' = 0,
    }
  }

  // `ActorContext.scheduleOnce(delay, target, msg)` emits `Effect.Scheduled`.
  action scheduleOnce: bool = all {
    phase == 1,
    effects.length() < MaxEffects,
    phase' = phase,
    k1Live' = k1Live,
    k2Live' = k2Live,
    k1Mode' = k1Mode,
    k2Mode' = k2Mode,
    activeCount' = activeCount,
    timerScheduledCalls' = timerScheduledCalls,
    timerCancelledEffects' = timerCancelledEffects,
    scheduledOnceCalls' = scheduledOnceCalls + 1,
    overridingCount' = overridingCount,
    deliveredCount' = deliveredCount,
    effects' = effects.append("Scheduled"),
    lastKey' = "",
    lastMode' = 0,
  }

  // The test kit takes the started actor over: what the start recorded and
  // the timers it started stay as they are.
  action takeOver: bool = all {
    phase == 0,
    phase' = 1,
    k1Live' = k1Live,
    k2Live' = k2Live,
    k1Mode' = k1Mode,
    k2Mode' = k2Mode,
    activeCount' = activeCount,
    timerScheduledCalls' = timerScheduledCalls,
    timerCancelledEffects' = timerCancelledEffects,
    scheduledOnceCalls' = scheduledOnceCalls,
    overridingCount' = overridingCount,
    deliveredCount' = deliveredCount,
    effects' = effects,
    lastKey' = "",
    lastMode' = 0,
  }

  action step = any {
    takeOver,
    nondet key = Keys.oneOf()
    nondet mode = Modes.oneOf()
    startTimer(key, mode),
    nondet key = Keys.oneOf()
    sendTimer(key),
    nondet key = Keys.oneOf()
    cancelTimer(key),
    cancelAllTimers,
    scheduleOnce,
  }

  // Invariants (no Set.size() so Apalache verification stays fast).
  val activeCountMatchesKeys: bool =
    activeCount == isActiveInt(k1Mode) + isActiveInt(k2Mode)

  val modesInRange: bool =
    k1Mode >= 0 and k1Mode <= 3 and k2Mode >= 0 and k2Mode <= 3

  val overridingBounded: bool =
    overridingCount >= 0 and overridingCount <= timerScheduledCalls

  val effectsCountMatchesOperations: bool =
    effects.length() == timerScheduledCalls + timerCancelledEffects + scheduledOnceCalls

  // The table the test kit reads holds the timers started and not ended,
  // also the ones the behavior started before the test kit took it over.
  val activeTableKeepsLiveTimers: bool =
    ((k1Mode != 0) == k1Live) and ((k2Mode != 0) == k2Live)

  val phaseInRange: bool = phase == 0 or phase == 1

  val invariant: bool = all {
    phaseInRange,
    activeTableKeepsLiveTimers,
    activeCountMatchesKeys,
    modesInRange,
    overridingBounded,
    effectsCountMatchesOperations,
  }

  // Deterministic runs for MBT replay and negative-control mutation tests.
  run singleTimerDeactivatesOnSendTest =
    init
      .then(takeOver)
      .then(startTimer("k1", 1))
      .then(sendTimer("k1"))
      .then(sendTimer("k1"))

  run periodicTimerStaysActiveAndOverridesTest =
    init
      .then(takeOver)
      .then(startTimer("k1", 2))
      .then(sendTimer("k1"))
      .then(startTimer("k1", 3))
      .then(cancelTimer("k1"))

  run cancelInactiveIsNoopTest =
    init
      .then(takeOver)
      .then(cancelTimer("k1"))
      .then(startTimer("k1", 1))
      .then(cancelTimer("k1"))
      .then(cancelTimer("k1"))

  run cancelAllAndScheduleOnceTest =
    init
      .then(takeOver)
      .then(startTimer("k1", 2))
      .then(scheduleOnce)
      .then(cancelAllTimers)

  // #1989: the behavior starts a timer while it starts, the test kit takes it
  // over, and the scheduler taken at the start keeps recording into the test
  // kit and sees the timer it started.
  run timersCarryOverTheTakeOverTest =
    init
      .then(startTimer("k1", 2))
      .then(takeOver)
      .then(startTimer("k2", 1))
      .then(startTimer("k1", 3))
      .then(cancelTimer("k1"))
}
