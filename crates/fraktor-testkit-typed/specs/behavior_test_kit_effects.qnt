// -*- mode: Bluespec; -*-
// spec-kind: interface
//
// The effects a behavior records under the behavior test kit (#1301,
// crates/fraktor-testkit-typed/src/behavior_test_kit/), written from the
// Pekko v2.0.0 sources alone:
//
// - `EffectfulActorContext.scala:103-160` records one effect per call:
//   `Spawned`, `SpawnedAnonymous`, `Stopped(child.path.name)`, `Watched`,
//   `Unwatched`, `ReceiveTimeoutSet`, `ReceiveTimeoutCancelled` and
//   `Scheduled`.
// - `EffectfulActorContext.scala:163-209` keeps the active timers.
//   `startTimer` records `TimerScheduled` whose `overriding` flag says the
//   key was already active, and makes the key active. `cancel` records
//   `TimerCancelled` only for an active key and makes it inactive;
//   `cancelAll` cancels every active key.
//
// Each action is one message the behavior under test handles; the state is
// what the test kit recorded for it: how many effects, and the kind, name
// (child name or timer key) and overriding flag of the last one.
//
// Rust hazards:
// - Callback re-entrancy: none; the stubbed context records synchronously
//   inside the behavior's handler and the test drains after it returns.
// - In-flight work: none; nothing is delivered by a scheduler here.
// - Unrun Drop: none; the stubbed children hold no system.
module behavior_test_kit_effects {
  pure val MaxOps = 8
  pure val Names = Set("a", "b")
  pure val Keys = Set("k1", "k2")

  var children: Set[str]
  var timers: Set[str]
  var emitted: int
  var lastKind: str
  var lastName: str
  var overriding: bool
  var ops: int

  action record(kind: str, name: str, isOverriding: bool, nextChildren: Set[str], nextTimers: Set[str]): bool = all {
    ops < MaxOps,
    children' = nextChildren,
    timers' = nextTimers,
    emitted' = 1,
    lastKind' = kind,
    lastName' = name,
    overriding' = isOverriding,
    ops' = ops + 1,
  }

  action init = all {
    children' = Set(),
    timers' = Set(),
    emitted' = 0,
    lastKind' = "none",
    lastName' = "",
    overriding' = false,
    ops' = 0,
  }

  action spawn(name: str): bool = all {
    not(children.contains(name)),
    record("Spawned", name, false, children.union(Set(name)), timers),
  }

  action spawnAnonymous = record("SpawnedAnonymous", "", false, children, timers)

  action stop(name: str): bool = all {
    children.contains(name),
    record("Stopped", name, false, children.exclude(Set(name)), timers),
  }

  action watch(name: str): bool = all {
    children.contains(name),
    record("Watched", name, false, children, timers),
  }

  action unwatch(name: str): bool = all {
    children.contains(name),
    record("Unwatched", name, false, children, timers),
  }

  action setReceiveTimeout = record("ReceiveTimeoutSet", "", false, children, timers)

  action cancelReceiveTimeout = record("ReceiveTimeoutCancelled", "", false, children, timers)

  action scheduleOnce = record("Scheduled", "", false, children, timers)

  action startTimer(key: str): bool =
    record("TimerScheduled", key, timers.contains(key), children, timers.union(Set(key)))

  // Cancelling an inactive key records nothing.
  action cancelTimer(key: str): bool = all {
    ops < MaxOps,
    children' = children,
    timers' = timers.exclude(Set(key)),
    emitted' = if (timers.contains(key)) 1 else 0,
    lastKind' = if (timers.contains(key)) "TimerCancelled" else "none",
    lastName' = if (timers.contains(key)) key else "",
    overriding' = false,
    ops' = ops + 1,
  }

  // Every active key is cancelled; with one key the name is that key.
  action cancelAllTimers = all {
    ops < MaxOps,
    children' = children,
    timers' = Set(),
    emitted' = timers.size(),
    lastKind' = if (timers.size() > 0) "TimerCancelled" else "none",
    lastName' = if (timers.size() == 1) timers.fold("", (_acc, key) => key) else "",
    overriding' = false,
    ops' = ops + 1,
  }

  action step = any {
    nondet name = Names.oneOf()
    any { spawn(name), stop(name), watch(name), unwatch(name) },
    nondet key = Keys.oneOf()
    any { startTimer(key), cancelTimer(key) },
    spawnAnonymous,
    setReceiveTimeout,
    cancelReceiveTimeout,
    scheduleOnce,
    cancelAllTimers,
  }

  // At most one effect per call, except cancelAll, one per active key.
  val emittedBounded = emitted <= Keys.size()
  // A recorded TimerScheduled overrides only an already active key, so only
  // a TimerScheduled carries the flag.
  val overridingOnlyOnRestart = overriding implies lastKind == "TimerScheduled"
  // Nothing recorded leaves no kind or name behind.
  val silentStepHasNoKind = emitted == 0 implies (lastKind == "none" and lastName == "")

  val invariant = emittedBounded and overridingOnlyOnRestart and silentStepHasNoKind

  // EffectfulActorContext spawn, watch, unwatch and stop, then an anonymous
  // spawn (BehaviorTestKitSpec "spawn", "watch", "stop").
  run childEffectsTest =
    init
      .then(spawn("a"))
      .then(watch("a"))
      .then(unwatch("a"))
      .then(stop("a"))
      .then(spawnAnonymous)
      .expect(children == Set() and lastKind == "SpawnedAnonymous" and invariant)

  // setReceiveTimeout, cancelReceiveTimeout and scheduleOnce.
  run receiveTimeoutAndScheduleTest =
    init
      .then(setReceiveTimeout)
      .then(cancelReceiveTimeout)
      .then(scheduleOnce)
      .expect(lastKind == "Scheduled" and emitted == 1 and invariant)

  // A restarted timer overrides; cancelling it twice records once.
  run timerRestartAndCancelTest =
    init
      .then(startTimer("k1"))
      .then(startTimer("k1"))
      .then(cancelTimer("k1"))
      .then(cancelTimer("k1"))
      .expect(timers == Set() and emitted == 0 and lastKind == "none" and invariant)

  // cancelAll records one TimerCancelled per active key.
  run cancelAllTimersTest =
    init
      .then(startTimer("k1"))
      .then(startTimer("k2"))
      .then(cancelAllTimers)
      .then(startTimer("k1"))
      .then(cancelAllTimers)
      .expect(timers == Set() and emitted == 1 and lastName == "k1" and invariant)
}
