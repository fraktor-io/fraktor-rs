// -*- mode: Bluespec; -*-
// spec-kind: interface
//
// How `ActorSystem::close` ends a typed system whose actors run on another
// dispatcher, on a host that can block the caller (#583). Written from the
// Pekko v2.0.0 sources alone:
//
// - `ActorSystem.scala:150-168` (typed `close`) and `ActorSystem.scala`
//   (classic `close`): `terminate()` and then a wait of at most
//   `pekko.coordinated-shutdown.close-actor-system-timeout` for
//   `whenTerminated`; when the limit passes first, `close` throws
//   `TimeoutException`.
// - `ActorSystem.scala` (`terminate`): every actor below the user guardian
//   is stopped before the system guardian runs the termination hooks, and
//   `whenTerminated` completes only once every hook has answered.
//
// The guardian spawns each child on a pinned dispatcher, so the children
// run on threads of their own, and counts the children whose `PostStop` has
// run. `holdHook` registers a termination hook that never answers, and
// `blockChildStop` keeps one child in `PostStop` past the limit (an
// in-flight stop), so the end cannot complete in time and `close` must time
// out with an error at its limit, without waiting for that child.
//
// CAUTION (2026-12-11, #583): every Pekko system has `close`, because a JVM
// thread can always wait. A host whose `ExecutionHost::new_wait_signal` gives no
// signal, and a system driven by hand, cannot block the caller and have no
// `close`. There the caller calls `terminate` and drives the system until
// `when_terminated` completes. This model is of a host that can wait. Recorded in
// docs/pekko-differences/583-typed-close-no-blocking.yaml.
module typed_actor_system_close {
  pure val MaxChildren = 2

  // "running", "terminating" (a hook still has to answer) or "terminated".
  var phase: str
  // Children spawned, and children whose `PostStop` has run.
  var spawned: int
  var stopped: int
  // Whether a termination hook that never answers is registered.
  var hookHeld: bool
  // Whether one child stays in `PostStop` past the limit.
  var childBlocked: bool
  // Ghost: whether the last `close` returned only after its limit.
  var overLimit: bool
  // What the last `close` returned: "none", "ok" or "timedOut".
  var closeResult: str
  var whenTerminated: bool

  action init = all {
    phase' = "running",
    spawned' = 0,
    stopped' = 0,
    hookHeld' = false,
    childBlocked' = false,
    overLimit' = false,
    closeResult' = "none",
    whenTerminated' = false,
  }

  action spawnChild = all {
    phase == "running",
    spawned < MaxChildren,
    spawned' = spawned + 1,
    stopped' = stopped,
    phase' = phase,
    hookHeld' = hookHeld,
    childBlocked' = childBlocked,
    overLimit' = overLimit,
    closeResult' = closeResult,
    whenTerminated' = whenTerminated,
  }

  action holdHook = all {
    phase == "running",
    not(hookHeld),
    hookHeld' = true,
    spawned' = spawned,
    stopped' = stopped,
    phase' = phase,
    childBlocked' = childBlocked,
    overLimit' = overLimit,
    closeResult' = closeResult,
    whenTerminated' = whenTerminated,
  }

  action blockChildStop = all {
    phase == "running",
    spawned > 0,
    not(childBlocked),
    childBlocked' = true,
    spawned' = spawned,
    stopped' = stopped,
    phase' = phase,
    hookHeld' = hookHeld,
    overLimit' = overLimit,
    closeResult' = closeResult,
    whenTerminated' = whenTerminated,
  }

  // `close` stops every child that can stop; it returns `Ok` once the end is
  // complete, or an error at its limit while the held hook or the blocked
  // child keeps the end open.
  action close = all {
    val open = hookHeld or childBlocked
    all {
      spawned' = spawned,
      stopped' = spawned - (if (childBlocked) 1 else 0),
      hookHeld' = hookHeld,
      childBlocked' = childBlocked,
      overLimit' = false,
      phase' = if (open) "terminating" else "terminated",
      closeResult' = if (open) "timedOut" else "ok",
      whenTerminated' = not(open),
    },
  }

  action step = any { spawnChild, holdHook, blockChildStop, close }

  // --- Invariants ---

  // `close` answers `Ok` only once the system has terminated and no child is
  // still stopping, and answers an error while the end is still open.
  val closeAwaitsTermination: bool = and {
    closeResult != "ok" or (whenTerminated and phase == "terminated" and stopped == spawned),
    closeResult != "timedOut" or not(whenTerminated),
  }

  // `close` returns by its limit, also while a child is still in `PostStop`.
  val closeKeepsItsLimit: bool = not(overLimit)

  val invariant: bool = closeAwaitsTermination and closeKeepsItsLimit

  // --- Positive runs (replayed 1:1 in Rust MBT) ---

  run closeWithoutChildrenTest =
    init.then(close)

  run closeStopsPinnedChildrenTest =
    init
      .then(spawnChild)
      .then(spawnChild)
      .then(close)

  run closeTwiceTest =
    init
      .then(spawnChild)
      .then(close)
      .then(close)

  run closeTimesOutTest =
    init
      .then(spawnChild)
      .then(holdHook)
      .then(close)

  run closeTimesOutWhileAChildStopsTest =
    init
      .then(spawnChild)
      .then(spawnChild)
      .then(blockChildStop)
      .then(close)

  // --- Negative-control mutants ---

  // `close` starts the end and drains the default dispatcher once, then
  // returns `Ok` while children on the pinned dispatcher are still stopping.
  action bugCloseSingleDrain = all {
    phase == "running",
    spawned > 0,
    not(hookHeld),
    not(childBlocked),
    phase' = "running",
    spawned' = spawned,
    stopped' = stopped,
    hookHeld' = hookHeld,
    childBlocked' = childBlocked,
    overLimit' = overLimit,
    closeResult' = "ok",
    whenTerminated' = false,
  }

  action bugCloseSingleDrainStep = any { step, bugCloseSingleDrain }

  run bugCloseSingleDrainTest =
    init
      .then(spawnChild)
      .then(bugCloseSingleDrain)

  // `close` returns `Ok` when its limit passes with the end still open.
  action bugTimeoutWithoutError = all {
    phase == "running",
    hookHeld,
    not(childBlocked),
    spawned' = spawned,
    stopped' = spawned,
    hookHeld' = hookHeld,
    childBlocked' = childBlocked,
    overLimit' = overLimit,
    phase' = "terminating",
    closeResult' = "ok",
    whenTerminated' = false,
  }

  action bugTimeoutWithoutErrorStep = any { step, bugTimeoutWithoutError }

  run bugTimeoutWithoutErrorTest =
    init
      .then(spawnChild)
      .then(holdHook)
      .then(bugTimeoutWithoutError)

  // `close` first drains the end without a deadline, so it waits for the
  // child in `PostStop` and returns `Ok` only after its limit.
  action bugCloseIgnoresLimit = all {
    phase == "running",
    childBlocked,
    not(hookHeld),
    spawned' = spawned,
    stopped' = spawned,
    hookHeld' = hookHeld,
    childBlocked' = childBlocked,
    overLimit' = true,
    phase' = "terminated",
    closeResult' = "ok",
    whenTerminated' = true,
  }

  action bugCloseIgnoresLimitStep = any { step, bugCloseIgnoresLimit }

  run bugCloseIgnoresLimitTest =
    init
      .then(spawnChild)
      .then(blockChildStop)
      .then(bugCloseIgnoresLimit)
}
