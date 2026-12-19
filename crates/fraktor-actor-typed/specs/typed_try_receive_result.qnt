// spec-kind: interface
// Clean-room model of Typed `Behavior` Result<Behavior<T>, ActorError>
// interpretation and `ActorAdapter` lifecycle transitions (#2195).
//
// Verifies three invariants:
//   1. `deferredErrStopsBeforeRunning`: a `try_setup` / `try_with_stash` /
//      `try_with_timers` / `around_start` `Err(ActorError)` never transitions
//      the actor to `Running`.
//   2. `receiveErrPropagatesThroughInterceptors`: an `Err(ActorError)` from
//      `try_receive*` propagates through enclosing `BehaviorInterceptor`s to
//      Classic supervision (`propagatedErr == true`).
//   3. `signalErrStillTransitionsToStopped`: even when `PreRestart` or
//      `PostStop` returns `Err(ActorError)`, `ActorAdapter::behavior` still
//      transitions to `Stopped`.
module typed_try_receive_result {
  var phase: str
  var intercepted: bool
  var startFailed: bool
  var receiveFailed: bool
  var signalErr: bool
  var propagatedErr: bool

  action init = all {
    phase' = "Deferred",
    intercepted' = true,
    startFailed' = false,
    receiveFailed' = false,
    signalErr' = false,
    propagatedErr' = false,
  }

  action startOk = all {
    phase == "Deferred",
    phase' = "Running",
    intercepted' = intercepted,
    startFailed' = false,
    receiveFailed' = receiveFailed,
    signalErr' = signalErr,
    propagatedErr' = propagatedErr,
  }

  action startErr = all {
    phase == "Deferred",
    phase' = "Stopped",
    intercepted' = intercepted,
    startFailed' = true,
    receiveFailed' = receiveFailed,
    signalErr' = signalErr,
    propagatedErr' = true,
  }

  action receiveOk = all {
    phase == "Running",
    not(receiveFailed),
    phase' = "Running",
    intercepted' = intercepted,
    startFailed' = startFailed,
    receiveFailed' = false,
    signalErr' = signalErr,
    propagatedErr' = propagatedErr,
  }

  action receiveErr = all {
    phase == "Running",
    not(receiveFailed),
    val propagated = true
    all {
      phase' = "Running",
      intercepted' = intercepted,
      startFailed' = startFailed,
      receiveFailed' = true,
      signalErr' = signalErr,
      propagatedErr' = propagated,
    },
  }

  action postStopOk = all {
    phase == "Running",
    phase' = "Stopped",
    intercepted' = intercepted,
    startFailed' = startFailed,
    receiveFailed' = receiveFailed,
    signalErr' = signalErr,
    propagatedErr' = propagatedErr,
  }

  action postStopErr = all {
    phase == "Running",
    val nextPhase = "Stopped"
    all {
      phase' = nextPhase,
      intercepted' = intercepted,
      startFailed' = startFailed,
      receiveFailed' = receiveFailed,
      signalErr' = true,
      propagatedErr' = true,
    },
  }

  action preRestartErr = all {
    phase == "Running",
    receiveFailed,
    val nextPhaseRestart = "Stopped"
    all {
      phase' = nextPhaseRestart,
      intercepted' = intercepted,
      startFailed' = startFailed,
      receiveFailed' = receiveFailed,
      signalErr' = true,
      propagatedErr' = true,
    },
  }

  action step = any {
    startOk,
    startErr,
    receiveOk,
    receiveErr,
    postStopOk,
    postStopErr,
    preRestartErr,
  }

  val deferredErrStopsBeforeRunning = not(startFailed) or (phase == "Stopped" and propagatedErr)
  val receiveErrPropagatesThroughInterceptors = not(receiveFailed) or propagatedErr
  val signalErrStillTransitionsToStopped = not(signalErr) or phase == "Stopped"
  val invariant =
    deferredErrStopsBeforeRunning
      and receiveErrPropagatesThroughInterceptors
      and signalErrStillTransitionsToStopped

  run deferredErrTest =
    init
      .then(startErr)
      .expect(phase == "Stopped" and startFailed and propagatedErr and invariant)

  run receiveErrThenPostStopOkTest =
    init
      .then(startOk)
      .then(receiveOk)
      .then(receiveErr)
      .then(postStopOk)
      .expect(phase == "Stopped" and receiveFailed and propagatedErr and not(signalErr) and invariant)

  run receiveErrThenPostStopErrTest =
    init
      .then(startOk)
      .then(receiveErr)
      .then(postStopErr)
      .expect(phase == "Stopped" and receiveFailed and signalErr and propagatedErr and invariant)

  run receiveErrThenPreRestartErrTest =
    init
      .then(startOk)
      .then(receiveErr)
      .then(preRestartErr)
      .expect(phase == "Stopped" and receiveFailed and signalErr and propagatedErr and invariant)
}
