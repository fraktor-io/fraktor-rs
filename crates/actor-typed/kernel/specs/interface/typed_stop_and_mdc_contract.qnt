// -*- mode: Bluespec; -*-
// spec-kind: interface
//
// How a typed actor runs its stop callback, takes a PoisonPill and scopes
// its logging MDC (#425). Written from the Pekko v2.0.0 sources alone:
//
// - `Behavior.scala:309-311` (`interpret`): a stopped behavior that
//   interprets `PostStop` runs its stop callback.
// - `ActorAdapter.scala:117-118` (`aroundReceive`): a `Signal` is handled as
//   a signal before any protocol message, so a `PoisonPill` reaches
//   `PoisonPillInterceptor.aroundSignal` whatever the protocol type is.
// - `ActorAdapter.scala:165-182` (`next`) and `345-365`
//   (`ComposedStoppingBehavior`): a behavior that returns `stopped(cb)` is
//   sent `PostStop`, and `cb` runs only after that `PostStop` returned.
// - `ActorAdapter.scala:303-339` (`preStart`, `postStop`): an initially
//   stopped actor is stopped and its behavior is sent `PostStop` once.
// - `WithMdcBehaviorInterceptor.scala:51-105`: `aroundStart` removes nested
//   MDC interceptors so the outermost wins, and every `around*` clears the
//   MDC in a `finally`.
//
// Each actor is one of the kinds below, picked at spawn:
// - `pillTyped`, `pillAny`, `pillSelf`: a `PoisonPillInterceptor` over a
//   receive whose protocol is `String`, `Box<dyn Any + Send>` or
//   `PoisonPill`; `tellPoisonPill` sends it a `PoisonPill`.
// - `stopOk`, `stopErr`: a receive that answers `stopped(cb)`; its `PostStop`
//   handler returns normally or with an error.
// - `initiallyStopped`: `stopped(cb)` as the initial behavior.
// - `kitStopped`: `stopped(cb)` in a `BehaviorTestKit` (phase `kit`, which
//   holds a stopped behavior from the start), sent `PostStop`.
// - `mdc`: an interceptor that logs after delegating, around a restarting
//   supervisor, around an outer `with_mdc` (scope `outer`, key `outer`,
//   per-message `msg`), around an inner `with_mdc` (scope `inner`, key
//   `inner`), around a setup that logs at start and returns a receive that
//   logs (`tellLog`) or panics (`tellBoom`). At start both MDCs are set, and
//   `setMdcValues` adds keys (`MDC.put`), so the start log carries both keys
//   with the inner `scope`; after start only the outer one is left.
//
// The ghosts are what the replay reads: the counters the callbacks and
// signal handlers bump, the scope the handler's log carries, and whether the
// log after delegation and the supervisor's failure log carry `msg`.
module typed_stop_and_mdc {
  type Actor = {
    kind: str,
    phase: str,
    postStops: int,
    callbackRuns: int,
    pillSent: bool,
    startMdc: str,
    handledMdc: str,
    outsideMdc: str,
    failureMdc: str,
  }

  var actor: Actor

  pure val Unspawned: Actor = {
    kind: "none",
    phase: "unspawned",
    postStops: 0,
    callbackRuns: 0,
    pillSent: false,
    startMdc: "none",
    handledMdc: "none",
    outsideMdc: "none",
    failureMdc: "none",
  }

  pure val Pills = Set("pillTyped", "pillAny", "pillSelf")
  pure val Kinds = Set("pillTyped", "pillAny", "pillSelf", "stopOk", "stopErr", "initiallyStopped", "kitStopped", "mdc")
  pure val CallbackKinds = Set("stopOk", "initiallyStopped", "kitStopped")

  action init = actor' = Unspawned

  // An initially stopped actor is stopped at once and runs its callback.
  action spawn(kind: str): bool = all {
    actor.phase == "unspawned",
    actor' =
      if (kind == "initiallyStopped") { ...Unspawned, kind: kind, phase: "stopped", callbackRuns: 1 }
      else if (kind == "kitStopped") { ...Unspawned, kind: kind, phase: "kit" }
      else if (kind == "mdc") { ...Unspawned, kind: kind, phase: "running", startMdc: "innerWithOuter" }
      else { ...Unspawned, kind: kind, phase: "running" },
  }

  action tellPoisonPill = all {
    actor.phase == "running",
    Pills.contains(actor.kind),
    actor' = { ...actor, phase: "stopped", pillSent: true },
  }

  // The previous behavior gets `PostStop`; the callback runs only when that
  // `PostStop` returned normally.
  action tellStop = all {
    actor.phase == "running",
    Set("stopOk", "stopErr").contains(actor.kind),
    actor' = {
      ...actor,
      phase: "stopped",
      postStops: actor.postStops + 1,
      callbackRuns: actor.callbackRuns + (if (actor.kind == "stopOk") 1 else 0),
    },
  }

  action signalPostStop = all {
    actor.phase == "kit",
    actor.kind == "kitStopped",
    actor' = { ...actor, phase: "stopped", callbackRuns: actor.callbackRuns + 1 },
  }

  action tellLog = all {
    actor.phase == "running",
    actor.kind == "mdc",
    actor' = { ...actor, handledMdc: "outer", outsideMdc: "none" },
  }

  // The handler panics; the supervisor logs the failure and restarts.
  action tellBoom = all {
    actor.phase == "running",
    actor.kind == "mdc",
    actor' = { ...actor, outsideMdc: "none", failureMdc: "none" },
  }

  action step = any {
    nondet kind = Kinds.oneOf()
    spawn(kind),
    tellPoisonPill,
    tellStop,
    signalPostStop,
    tellLog,
    tellBoom,
  }

  // --- Invariants ---

  val poisonPillIsSignal: bool = not(actor.pillSent) or actor.phase == "stopped"

  val callbackOnlyAfterSuccessfulPostStop: bool = actor.kind != "stopErr" or actor.callbackRuns == 0

  val callbackAtMostOnce: bool = actor.callbackRuns <= 1

  val stoppedRunsCallback: bool =
    not(CallbackKinds.contains(actor.kind) and actor.phase == "stopped") or actor.callbackRuns == 1

  val mdcClearedAfterHandling: bool = actor.outsideMdc == "none"

  val failureLogHasNoMessageMdc: bool = actor.failureMdc == "none"

  val outerMdcWins: bool = actor.handledMdc != "inner"

  // A nested `with_mdc` adds its keys to the outer ones; the same key takes
  // the inner value.
  val nestedMdcKeepsOuterKeys: bool = actor.startMdc != "innerOnly"

  val invariant: bool =
    poisonPillIsSignal and
    callbackOnlyAfterSuccessfulPostStop and
    callbackAtMostOnce and
    stoppedRunsCallback and
    mdcClearedAfterHandling and
    failureLogHasNoMessageMdc and
    outerMdcWins and
    nestedMdcKeepsOuterKeys

  // --- Positive runs (replayed 1:1 in Rust MBT) ---

  run poisonPillTypedTest = init.then(spawn("pillTyped")).then(tellPoisonPill)

  run poisonPillAnyTest = init.then(spawn("pillAny")).then(tellPoisonPill)

  run poisonPillSelfTest = init.then(spawn("pillSelf")).then(tellPoisonPill)

  run stopCallbackTest = init.then(spawn("stopOk")).then(tellStop)

  run stopCallbackAfterFailedPostStopTest = init.then(spawn("stopErr")).then(tellStop)

  run initiallyStoppedTest = init.then(spawn("initiallyStopped"))

  run kitPostStopTest = init.then(spawn("kitStopped")).then(signalPostStop)

  run mdcTest = init.then(spawn("mdc")).then(tellLog).then(tellBoom).then(tellLog)

  // --- Negative-control mutants, one per invariant ---

  // A `PoisonPill` in a `Box<dyn Any + Send>` protocol is handled as a
  // message, and the actor keeps running.
  action bugPoisonPillAsMessage = all {
    actor.phase == "running",
    actor.kind == "pillAny",
    actor' = { ...actor, pillSent: true },
  }

  action bugPoisonPillAsMessageStep = any { step, bugPoisonPillAsMessage }

  run bugPoisonPillAsMessageTest = init.then(spawn("pillAny")).then(bugPoisonPillAsMessage)

  // The callback runs although the previous behavior failed `PostStop`.
  action bugCallbackAfterFailedPostStop = all {
    actor.phase == "running",
    actor.kind == "stopErr",
    actor' = { ...actor, phase: "stopped", postStops: actor.postStops + 1, callbackRuns: actor.callbackRuns + 1 },
  }

  action bugCallbackAfterFailedPostStopStep = any { step, bugCallbackAfterFailedPostStop }

  run bugCallbackAfterFailedPostStopTest = init.then(spawn("stopErr")).then(bugCallbackAfterFailedPostStop)

  // An initially stopped actor runs the callback both when `PostStop` is
  // interpreted and from the adapter.
  action bugCallbackTwice = all {
    actor.phase == "unspawned",
    actor' = { ...Unspawned, kind: "initiallyStopped", phase: "stopped", callbackRuns: 2 },
  }

  action bugCallbackTwiceStep = any { step, bugCallbackTwice }

  run bugCallbackTwiceTest = init.then(bugCallbackTwice)

  // Interpreting `PostStop` on a stopped behavior ignores its callback.
  action bugStoppedIgnoresPostStop = all {
    actor.phase == "kit",
    actor.kind == "kitStopped",
    actor' = { ...actor, phase: "stopped" },
  }

  action bugStoppedIgnoresPostStopStep = any { step, bugStoppedIgnoresPostStop }

  run bugStoppedIgnoresPostStopTest = init.then(spawn("kitStopped")).then(bugStoppedIgnoresPostStop)

  // The MDC is not cleared when the handler returns normally, so the log
  // after delegation carries `msg`.
  action bugMdcNotClearedOnReturn = all {
    actor.phase == "running",
    actor.kind == "mdc",
    actor' = { ...actor, handledMdc: "outer", outsideMdc: "msg" },
  }

  action bugMdcNotClearedOnReturnStep = any { step, bugMdcNotClearedOnReturn }

  run bugMdcNotClearedOnReturnTest = init.then(spawn("mdc")).then(bugMdcNotClearedOnReturn)

  // The MDC is cleared only when the handler returns, so a panic leaves it
  // set for the supervisor's failure log (and for the log after delegation).
  action bugFailureLogKeepsMessageMdc = all {
    actor.phase == "running",
    actor.kind == "mdc",
    actor' = { ...actor, outsideMdc: "msg", failureMdc: "msg" },
  }

  action bugFailureLogKeepsMessageMdcStep = any { step, bugFailureLogKeepsMessageMdc }

  run bugFailureLogKeepsMessageMdcTest = init.then(spawn("mdc")).then(bugFailureLogKeepsMessageMdc)

  // The generic interceptor deduplication keeps the inner `with_mdc`.
  action bugInnerMdcWins = all {
    actor.phase == "running",
    actor.kind == "mdc",
    actor' = { ...actor, handledMdc: "inner", outsideMdc: "none" },
  }

  action bugInnerMdcWinsStep = any { step, bugInnerMdcWins }

  run bugInnerMdcWinsTest = init.then(spawn("mdc")).then(bugInnerMdcWins)

  // Setting an MDC replaces the map, so the inner start log loses the outer keys.
  action bugMdcReplacesOuterKeys = all {
    actor.phase == "unspawned",
    actor' = { ...Unspawned, kind: "mdc", phase: "running", startMdc: "innerOnly" },
  }

  action bugMdcReplacesOuterKeysStep = any { step, bugMdcReplacesOuterKeys }

  run bugMdcReplacesOuterKeysTest = init.then(bugMdcReplacesOuterKeys)
}
