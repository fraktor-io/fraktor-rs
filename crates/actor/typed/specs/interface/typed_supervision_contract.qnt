// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
//
// Clean-room Quint specification of Apache Pekko v2.0.0 Typed Supervision
// (`Behaviors.supervise` / `Supervision.scala` / `SupervisorStrategy.scala` /
// `ActorAdapter.scala`, #2196 / #2191 PR 4).
//
// Models `Resume`, `Stop`, `Restart`, and `Backoff` across both `std`
// (`catcherEnabled = true`) and `no_std` (`catcherEnabled = false`,
// `via = "ActorError"`). The first start failure of `Restart` propagates once
// `restartCount + 1 >= maxRestarts` (`handleExceptionOnStart`,
// `Supervision.scala:306`). A start failure inside a synchronous chain of
// restarts propagates once `restartCount >= maxRestarts` (`handleException`,
// `Supervision.scala:339`); the chain keeps its window open, where Pekko
// resets an expired one and only a fatal `StackOverflowError` ends the chain.

module typed_supervision {
  pure val MaxRestarts: int = 2
  pure val MaxChildren: int = 2
  pure val StashCap: int = 2

  var strategy: str          // "Resume" | "Stop" | "Restart" | "Backoff"
  var targetErr: str         // "ErrA" | "ErrB" | "Any"
  var maxRestarts: int       // -1 = unlimited, 0..MaxRestarts
  var stopChildren: bool
  var catcherEnabled: bool   // true = std, false = no_std

  var phase: str             // "Starting" | "Running" | "WaitingRestart" | "Stopped" | "Failed"
  var restartCount: int
  var windowActive: bool
  var activeChildren: int
  var waitingChildren: int
  var gotScheduledRestart: bool
  var stashLen: int
  var droppedCount: int
  var droppedWithInput: int // Dropped events that carry the discarded input and `Stash is full in [RestartSupervisor]`
  var timersActive: bool
  var preRestartCount: int
  var escalated: bool
  var childFailedSent: bool
  var parentErrorLogged: bool
  var errorLogCount: int
  var lastErrType: str       // "" | "ErrA" | "ErrB"
  var lastVia: str           // "" | "ActorError" | "Panic"
  var unownedSignalsDelivered: int // supervisor timer signals no supervisor owned, delivered to the behavior as signals
  var unownedSignalsReceived: int // supervisor timer signals no supervisor owned, received by the supervisor while the behavior runs
  var deferredSignalsStashed: int // non-waiting-child signals (e.g. PostStop, PreRestart) stashed during restartingInProgress
  var deferredSignalsDelivered: int // deferred signals unstashed and delivered to the restarted behavior
  var unexpectedOwnRestartFailed: bool // own ScheduledRestart arrived with no restart in progress and failed with IllegalStateException
  var lastInputBypassed: bool // the failed message was of another type than the supervisor's, delivered past `around_receive`
  var lastAction: str

  pure def matchesTarget(target: str, err: str): bool =
    target == "Any" or target == err

  pure def canCatch(via: str, catcher: bool): bool =
    via == "ActorError" or catcher

  pure def parentLogsTypedFailed: bool = false

  // `AbstractSupervisor.dropped` publishes `Dropped(input, "Stash is full in
  // [RestartSupervisor]", self)` for each input a full restart stash discards.
  pure def droppedCarriesInput: bool = true

  // `InterceptorImpl.receive` hands a message the supervisor's
  // `interceptMessageClass` (`Any`) covers to `aroundReceive`, so a supervisor
  // handles the failures of messages of every type.
  pure def bypassedMessagesSupervised: bool = true

  // A supervisor passes on a `ScheduledRestart` or `ResetRestartCount` it does
  // not own (`Supervision.scala:240-253`), so one that a replaced supervisor
  // scheduled reaches the behavior as a signal.
  pure def unownedSignalsReachBehavior: bool = true

  // The first start failure counts itself toward the limit
  // (`(restartCount + 1) >= maxRestarts`, `Supervision.scala:306`).
  pure def startLimitCountsThisFailure: bool = true

  // A start failure inside a synchronous chain of unlimited `Restart` restarts
  // propagates, as on the first start (`Supervision.scala:305-306`).
  pure def unlimitedChainPropagates: bool = true

  // When a restarted `setup` fails while unstashing into a retained behavior
  // (`StashBufferImpl` / `UnstashException`), `RestartSupervisor` delivers
  // `PreRestart` to that retained behavior via `FailureMatcher::run_intercepted`
  // (`Supervision.scala:322,348-351`, `restart_supervisor.rs:522-532`).
  pure def setupUnstashSignalsPreRestart: bool = true

  // While `restartingInProgress` is active, non-waiting-child signals
  // (including `PostStop` and `PreRestart`) are stashed rather than forwarded
  // immediately to the target behavior (`Supervision.scala:256-274`).
  pure def deferredSignalsStashedDuringRestart: bool = true

  // Receiving own `ScheduledRestart` when no restart is in progress fails with
  // `IllegalStateException` (`Supervision.scala:236-237`).
  pure def unexpectedOwnRestartFails: bool = true

  action initWith(strat: str, target: str, maxR: int, stopCh: bool, catcher: bool): bool = all {
    strategy' = strat,
    targetErr' = target,
    maxRestarts' = maxR,
    stopChildren' = stopCh,
    catcherEnabled' = catcher,
    phase' = "Starting",
    restartCount' = 0,
    windowActive' = false,
    activeChildren' = 0,
    waitingChildren' = 0,
    gotScheduledRestart' = false,
    stashLen' = 0,
    droppedCount' = 0,
    droppedWithInput' = 0,
    timersActive' = false,
    preRestartCount' = 0,
    escalated' = false,
    childFailedSent' = false,
    parentErrorLogged' = false,
    errorLogCount' = 0,
    lastErrType' = "",
    lastVia' = "",
    lastInputBypassed' = false,
    unownedSignalsDelivered' = 0,
    unownedSignalsReceived' = 0,
    deferredSignalsStashed' = 0,
    deferredSignalsDelivered' = 0,
    unexpectedOwnRestartFailed' = false,
    lastAction' = "init",
  }

  action init: bool = {
    nondet strat = oneOf(Set("Resume", "Stop", "Restart", "Backoff"))
    nondet target = oneOf(Set("ErrA", "ErrB", "Any"))
    nondet maxR = oneOf(Set(-1, 0, 1, MaxRestarts))
    nondet stopCh = oneOf(Set(true, false))
    nondet catcher = oneOf(Set(true, false))
    initWith(strat, target, maxR, stopCh, catcher)
  }

  action startOk: bool = all {
    phase == "Starting",
    phase' = "Running",
    lastAction' = "startOk",
    strategy' = strategy,
    targetErr' = targetErr,
    maxRestarts' = maxRestarts,
    stopChildren' = stopChildren,
    catcherEnabled' = catcherEnabled,
    restartCount' = restartCount,
    windowActive' = windowActive,
    activeChildren' = activeChildren,
    waitingChildren' = waitingChildren,
    gotScheduledRestart' = gotScheduledRestart,
    stashLen' = stashLen,
    droppedCount' = droppedCount,
    droppedWithInput' = droppedWithInput,
    timersActive' = timersActive,
    preRestartCount' = preRestartCount,
    escalated' = escalated,
    childFailedSent' = childFailedSent,
    parentErrorLogged' = parentErrorLogged,
    errorLogCount' = errorLogCount,
    lastErrType' = lastErrType,
    lastVia' = lastVia,
    lastInputBypassed' = lastInputBypassed,
    unownedSignalsDelivered' = unownedSignalsDelivered,
    unownedSignalsReceived' = unownedSignalsReceived,
    deferredSignalsStashed' = deferredSignalsStashed,
    deferredSignalsDelivered' = deferredSignalsDelivered,
    unexpectedOwnRestartFailed' = unexpectedOwnRestartFailed,
  }

  action spawnChild: bool = all {
    phase == "Running",
    activeChildren < MaxChildren,
    activeChildren' = activeChildren + 1,
    lastAction' = "spawnChild",
    strategy' = strategy,
    targetErr' = targetErr,
    maxRestarts' = maxRestarts,
    stopChildren' = stopChildren,
    catcherEnabled' = catcherEnabled,
    phase' = phase,
    restartCount' = restartCount,
    windowActive' = windowActive,
    waitingChildren' = waitingChildren,
    gotScheduledRestart' = gotScheduledRestart,
    stashLen' = stashLen,
    droppedCount' = droppedCount,
    droppedWithInput' = droppedWithInput,
    timersActive' = timersActive,
    preRestartCount' = preRestartCount,
    escalated' = escalated,
    childFailedSent' = childFailedSent,
    parentErrorLogged' = parentErrorLogged,
    errorLogCount' = errorLogCount,
    lastErrType' = lastErrType,
    lastVia' = lastVia,
    lastInputBypassed' = lastInputBypassed,
    unownedSignalsDelivered' = unownedSignalsDelivered,
    unownedSignalsReceived' = unownedSignalsReceived,
    deferredSignalsStashed' = deferredSignalsStashed,
    deferredSignalsDelivered' = deferredSignalsDelivered,
    unexpectedOwnRestartFailed' = unexpectedOwnRestartFailed,
  }

  action armTimer: bool = all {
    phase == "Running",
    not(timersActive),
    timersActive' = true,
    lastAction' = "armTimer",
    strategy' = strategy,
    targetErr' = targetErr,
    maxRestarts' = maxRestarts,
    stopChildren' = stopChildren,
    catcherEnabled' = catcherEnabled,
    phase' = phase,
    restartCount' = restartCount,
    windowActive' = windowActive,
    activeChildren' = activeChildren,
    waitingChildren' = waitingChildren,
    gotScheduledRestart' = gotScheduledRestart,
    stashLen' = stashLen,
    droppedCount' = droppedCount,
    droppedWithInput' = droppedWithInput,
    preRestartCount' = preRestartCount,
    escalated' = escalated,
    childFailedSent' = childFailedSent,
    parentErrorLogged' = parentErrorLogged,
    errorLogCount' = errorLogCount,
    lastErrType' = lastErrType,
    lastVia' = lastVia,
    lastInputBypassed' = lastInputBypassed,
    unownedSignalsDelivered' = unownedSignalsDelivered,
    unownedSignalsReceived' = unownedSignalsReceived,
    deferredSignalsStashed' = deferredSignalsStashed,
    deferredSignalsDelivered' = deferredSignalsDelivered,
    unexpectedOwnRestartFailed' = unexpectedOwnRestartFailed,
  }

  action expireWindow: bool = all {
    phase == "Running",
    strategy == "Restart",
    windowActive,
    windowActive' = false,
    lastAction' = "expireWindow",
    strategy' = strategy,
    targetErr' = targetErr,
    maxRestarts' = maxRestarts,
    stopChildren' = stopChildren,
    catcherEnabled' = catcherEnabled,
    phase' = phase,
    restartCount' = restartCount,
    activeChildren' = activeChildren,
    waitingChildren' = waitingChildren,
    gotScheduledRestart' = gotScheduledRestart,
    stashLen' = stashLen,
    droppedCount' = droppedCount,
    droppedWithInput' = droppedWithInput,
    timersActive' = timersActive,
    preRestartCount' = preRestartCount,
    escalated' = escalated,
    childFailedSent' = childFailedSent,
    parentErrorLogged' = parentErrorLogged,
    errorLogCount' = errorLogCount,
    lastErrType' = lastErrType,
    lastVia' = lastVia,
    lastInputBypassed' = lastInputBypassed,
    unownedSignalsDelivered' = unownedSignalsDelivered,
    unownedSignalsReceived' = unownedSignalsReceived,
    deferredSignalsStashed' = deferredSignalsStashed,
    deferredSignalsDelivered' = deferredSignalsDelivered,
    unexpectedOwnRestartFailed' = unexpectedOwnRestartFailed,
  }

  action resetBackoffCount: bool = all {
    phase == "Running",
    strategy == "Backoff",
    restartCount > 0,
    restartCount' = 0,
    lastAction' = "resetBackoffCount",
    strategy' = strategy,
    targetErr' = targetErr,
    maxRestarts' = maxRestarts,
    stopChildren' = stopChildren,
    catcherEnabled' = catcherEnabled,
    phase' = phase,
    windowActive' = windowActive,
    activeChildren' = activeChildren,
    waitingChildren' = waitingChildren,
    gotScheduledRestart' = gotScheduledRestart,
    stashLen' = stashLen,
    droppedCount' = droppedCount,
    droppedWithInput' = droppedWithInput,
    timersActive' = timersActive,
    preRestartCount' = preRestartCount,
    escalated' = escalated,
    childFailedSent' = childFailedSent,
    parentErrorLogged' = parentErrorLogged,
    errorLogCount' = errorLogCount,
    lastErrType' = lastErrType,
    lastVia' = lastVia,
    lastInputBypassed' = lastInputBypassed,
    unownedSignalsDelivered' = unownedSignalsDelivered,
    unownedSignalsReceived' = unownedSignalsReceived,
    deferredSignalsStashed' = deferredSignalsStashed,
    deferredSignalsDelivered' = deferredSignalsDelivered,
    unexpectedOwnRestartFailed' = unexpectedOwnRestartFailed,
  }

  action failOnStart(err: str, via: str): bool = {
    val caught = canCatch(via, catcherEnabled)
    val matched = caught and matchesTarget(targetErr, err)
    val unlimitedRestartLoop = strategy == "Restart" and maxRestarts == -1
    val firstStart = restartCount == 0
    val restartLimitReached =
      strategy == "Restart" and maxRestarts >= 0 and
        (if (firstStart and startLimitCountsThisFailure) restartCount + 1 >= maxRestarts else restartCount >= maxRestarts)
    // `handleExceptionOnStart` prepares a backoff restart on every start
    // failure; the limit is decided when a scheduled restart fails.
    val backoffLimitReached = false
    val shouldPropagate = not(matched) or unlimitedRestartLoop or restartLimitReached
    all {
      phase == "Starting",
      caught,
      lastErrType' = err,
      lastVia' = via,
      lastInputBypassed' = false,
      unownedSignalsDelivered' = unownedSignalsDelivered,
      unownedSignalsReceived' = unownedSignalsReceived,
      deferredSignalsStashed' = deferredSignalsStashed,
      deferredSignalsDelivered' = deferredSignalsDelivered,
      unexpectedOwnRestartFailed' = unexpectedOwnRestartFailed,
      timersActive' = false,
      if (shouldPropagate) all {
        phase' = "Stopped",
        escalated' = true,
        childFailedSent' = true,
        parentErrorLogged' = true,
        errorLogCount' = errorLogCount + 1,
        restartCount' = restartCount,
        windowActive' = windowActive,
        activeChildren' = activeChildren,
        waitingChildren' = waitingChildren,
        gotScheduledRestart' = gotScheduledRestart,
        stashLen' = stashLen,
        droppedCount' = droppedCount,
        droppedWithInput' = droppedWithInput,
        preRestartCount' = preRestartCount,
        lastAction' = "startFailedPropagate",
      } else if (strategy == "Stop" or backoffLimitReached) all {
        // `ActorAdapter.preStart` only stops the actor when it has started as
        // failed (`ActorAdapter.scala:303-311`), so the parent gets `Terminated`
        // (`child_end_signal.qnt`).
        phase' = "Failed",
        escalated' = false,
        childFailedSent' = false,
        parentErrorLogged' = false,
        errorLogCount' = errorLogCount + 1,
        restartCount' = restartCount,
        windowActive' = windowActive,
        activeChildren' = activeChildren,
        waitingChildren' = waitingChildren,
        gotScheduledRestart' = gotScheduledRestart,
        stashLen' = stashLen,
        droppedCount' = droppedCount,
        droppedWithInput' = droppedWithInput,
        preRestartCount' = preRestartCount,
        lastAction' = "startFailedStop",
      } else if (strategy == "Resume") all {
        phase' = "Stopped",
        escalated' = true,
        childFailedSent' = true,
        parentErrorLogged' = true,
        errorLogCount' = errorLogCount + 2,
        restartCount' = restartCount,
        windowActive' = windowActive,
        activeChildren' = activeChildren,
        waitingChildren' = waitingChildren,
        gotScheduledRestart' = gotScheduledRestart,
        stashLen' = stashLen,
        droppedCount' = droppedCount,
        droppedWithInput' = droppedWithInput,
        preRestartCount' = preRestartCount,
        lastAction' = "startFailedResumeInvalid",
      } else {
        val nextCount = restartCount + 1
        val nextWindow = if (strategy == "Restart") true else windowActive
        val toStop = if (stopChildren) activeChildren else 0
        val immediate = strategy == "Restart" and toStop == 0
        all {
          phase' = if (immediate) "Starting" else "WaitingRestart",
          escalated' = false,
          childFailedSent' = false,
          parentErrorLogged' = false,
          errorLogCount' = errorLogCount + 1,
          restartCount' = nextCount,
          windowActive' = nextWindow,
          activeChildren' = activeChildren - toStop,
          waitingChildren' = toStop,
          gotScheduledRestart' = (strategy == "Restart"),
          stashLen' = stashLen,
          droppedCount' = droppedCount,
          droppedWithInput' = droppedWithInput,
          preRestartCount' = preRestartCount,
          lastAction' = "startFailedPrepareRestart",
        }
      },
      strategy' = strategy,
      targetErr' = targetErr,
      maxRestarts' = maxRestarts,
      stopChildren' = stopChildren,
      catcherEnabled' = catcherEnabled,
    }
  }

  // A failure while handling a message. `bypassed` marks a message whose type
  // is not the supervisor's own (`unsafeUpcast`): Pekko's supervisor is a
  // `BehaviorInterceptor[Any, T]` and handles its failures the same way.
  action failOnInput(err: str, via: str, bypassed: bool): bool = {
    val caught = canCatch(via, catcherEnabled)
    val matched = caught and matchesTarget(targetErr, err) and (not(bypassed) or bypassedMessagesSupervised)
    val hasWindow = if (strategy == "Backoff") true else windowActive
    val limitReached =
      (maxRestarts == 0) or (maxRestarts > 0 and hasWindow and (restartCount >= maxRestarts))
    all {
      phase == "Running",
      caught,
      lastErrType' = err,
      lastVia' = via,
      lastInputBypassed' = bypassed,
      unownedSignalsDelivered' = unownedSignalsDelivered,
      unownedSignalsReceived' = unownedSignalsReceived,
      deferredSignalsStashed' = deferredSignalsStashed,
      deferredSignalsDelivered' = deferredSignalsDelivered,
      unexpectedOwnRestartFailed' = unexpectedOwnRestartFailed,
      if (not(matched)) all {
        phase' = "Stopped",
        escalated' = true,
        childFailedSent' = true,
        parentErrorLogged' = true,
        errorLogCount' = errorLogCount + 1,
        timersActive' = false,
        restartCount' = restartCount,
        windowActive' = windowActive,
        activeChildren' = activeChildren,
        waitingChildren' = waitingChildren,
        gotScheduledRestart' = gotScheduledRestart,
        stashLen' = stashLen,
        droppedCount' = droppedCount,
        droppedWithInput' = droppedWithInput,
        preRestartCount' = preRestartCount,
        lastAction' = "failMismatchEscalate",
      } else if (strategy == "Resume") all {
        phase' = "Running",
        escalated' = false,
        childFailedSent' = false,
        parentErrorLogged' = false,
        errorLogCount' = errorLogCount + 1,
        timersActive' = timersActive,
        restartCount' = restartCount,
        windowActive' = windowActive,
        activeChildren' = activeChildren,
        waitingChildren' = waitingChildren,
        gotScheduledRestart' = gotScheduledRestart,
        stashLen' = stashLen,
        droppedCount' = droppedCount,
        droppedWithInput' = droppedWithInput,
        preRestartCount' = preRestartCount,
        lastAction' = "failResume",
      } else if (strategy == "Stop") all {
        phase' = "Failed",
        escalated' = false,
        childFailedSent' = true,
        parentErrorLogged' = parentLogsTypedFailed,
        errorLogCount' = errorLogCount + (if (parentLogsTypedFailed) 2 else 1),
        timersActive' = false,
        restartCount' = restartCount,
        windowActive' = windowActive,
        activeChildren' = activeChildren,
        waitingChildren' = waitingChildren,
        gotScheduledRestart' = gotScheduledRestart,
        stashLen' = stashLen,
        droppedCount' = droppedCount,
        droppedWithInput' = droppedWithInput,
        preRestartCount' = preRestartCount,
        lastAction' = "failStop",
      } else if (limitReached and strategy == "Restart") all {
        phase' = "Stopped",
        escalated' = true,
        childFailedSent' = true,
        parentErrorLogged' = true,
        errorLogCount' = errorLogCount + 1,
        timersActive' = false,
        restartCount' = restartCount,
        windowActive' = windowActive,
        activeChildren' = activeChildren,
        waitingChildren' = waitingChildren,
        gotScheduledRestart' = gotScheduledRestart,
        stashLen' = stashLen,
        droppedCount' = droppedCount,
        droppedWithInput' = droppedWithInput,
        preRestartCount' = preRestartCount,
        lastAction' = "failRestartLimitEscalate",
      } else if (limitReached and strategy == "Backoff") all {
        phase' = "Failed",
        escalated' = false,
        childFailedSent' = true,
        parentErrorLogged' = parentLogsTypedFailed,
        errorLogCount' = errorLogCount + (if (parentLogsTypedFailed) 2 else 1),
        timersActive' = false,
        restartCount' = restartCount,
        windowActive' = windowActive,
        activeChildren' = activeChildren,
        waitingChildren' = waitingChildren,
        gotScheduledRestart' = gotScheduledRestart,
        stashLen' = stashLen,
        droppedCount' = droppedCount,
        droppedWithInput' = droppedWithInput,
        preRestartCount' = preRestartCount,
        lastAction' = "failBackoffLimitFailed",
      } else {
        val nextCount = if (strategy == "Backoff" or windowActive) restartCount + 1 else 1
        val nextWindow = if (strategy == "Restart") true else windowActive
        val toStop = if (stopChildren) activeChildren else 0
        val immediate = strategy == "Restart" and toStop == 0
        all {
          phase' = if (immediate) "Running" else "WaitingRestart",
          escalated' = false,
          childFailedSent' = false,
          parentErrorLogged' = false,
          errorLogCount' = errorLogCount + 1,
          timersActive' = false,
          restartCount' = nextCount,
          windowActive' = nextWindow,
          activeChildren' = activeChildren - toStop,
          waitingChildren' = toStop,
          gotScheduledRestart' = (strategy == "Restart"),
          stashLen' = stashLen,
          droppedCount' = droppedCount,
          droppedWithInput' = droppedWithInput,
          preRestartCount' = preRestartCount + 1,
          lastAction' = if (immediate) "failRestartImmediate" else "failPrepareRestart",
        }
      },
      strategy' = strategy,
      targetErr' = targetErr,
      maxRestarts' = maxRestarts,
      stopChildren' = stopChildren,
      catcherEnabled' = catcherEnabled,
    }
  }

  action failOnMessage(err: str, via: str): bool = failOnInput(err, via, false)

  // A message fails and a plain `Restart` with no child to wait for restarts at
  // once, in the same call, and the setup of that restart fails with
  // `setupErr`, `setupFailures` times in a row (1 or 2) before one succeeds.
  // Each start failure inside this synchronous chain is decided as
  // `handleException` (`Supervision.scala:339,418`) with the window kept open:
  // a failure the supervisor does not handle propagates, unlimited restarts
  // propagate as on the first start (`Supervision.scala:305-306`), and a
  // finite limit propagates once reached. Otherwise the chain restarts again.
  action failOnMessageWithFailingRestart(err: str, via: str, setupErr: str, setupFailures: int): bool = {
    val caught = canCatch(via, catcherEnabled)
    val matched = caught and matchesTarget(targetErr, err)
    val setupMatched = matchesTarget(targetErr, setupErr)
    val limitReached =
      (maxRestarts == 0) or (maxRestarts > 0 and windowActive and (restartCount >= maxRestarts))
    val firstCount = if (windowActive) restartCount + 1 else 1
    def stopsAt(count: int): bool =
      not(setupMatched) or (maxRestarts == -1 and unlimitedChainPropagates) or (maxRestarts >= 0 and count >= maxRestarts)
    val stopsFirst = stopsAt(firstCount)
    val stopsSecond = not(stopsFirst) and setupFailures == 2 and stopsAt(firstCount + 1)
    val stops = stopsFirst or stopsSecond
    // Restarts the supervisor logged after a failed setup it handled.
    val retried = if (stopsFirst) 0 else if (stopsSecond) 1 else setupFailures
    all {
      phase == "Running",
      strategy == "Restart",
      matched,
      not(limitReached),
      not(stopChildren) or activeChildren == 0,
      setupFailures == 1 or setupFailures == 2,
      lastErrType' = setupErr,
      lastVia' = "ActorError",
      lastInputBypassed' = false,
      unownedSignalsDelivered' = unownedSignalsDelivered,
      unownedSignalsReceived' = unownedSignalsReceived,
      deferredSignalsStashed' = deferredSignalsStashed,
      deferredSignalsDelivered' = deferredSignalsDelivered,
      unexpectedOwnRestartFailed' = unexpectedOwnRestartFailed,
      timersActive' = false,
      windowActive' = true,
      activeChildren' = activeChildren,
      waitingChildren' = 0,
      gotScheduledRestart' = true,
      stashLen' = 0,
      droppedCount' = droppedCount,
      droppedWithInput' = droppedWithInput,
      preRestartCount' = preRestartCount + 1,
      errorLogCount' = errorLogCount + 1 + retried + (if (stops) 1 else 0),
      restartCount' = firstCount + retried,
      if (stops) all {
        phase' = "Stopped",
        escalated' = true,
        childFailedSent' = true,
        parentErrorLogged' = true,
        lastAction' = "failRestartSetupEscalate",
      } else all {
        phase' = "Running",
        escalated' = false,
        childFailedSent' = false,
        parentErrorLogged' = false,
        lastAction' = "failRestartSetupRetried",
      },
      strategy' = strategy,
      targetErr' = targetErr,
      maxRestarts' = maxRestarts,
      stopChildren' = stopChildren,
      catcherEnabled' = catcherEnabled,
    }
  }


  action failOnBypassedMessage(err: str, via: str): bool = failOnInput(err, via, true)

  action receiveWhileRestarting: bool = all {
    phase == "WaitingRestart",
    if (stashLen < StashCap) all {
      stashLen' = stashLen + 1,
      droppedCount' = droppedCount,
      droppedWithInput' = droppedWithInput,
      lastAction' = "stashMessage",
    } else all {
      stashLen' = stashLen,
      droppedCount' = droppedCount + 1,
      droppedWithInput' = if (droppedCarriesInput) droppedWithInput + 1 else droppedWithInput,
      lastAction' = "dropOverflowMessage",
    },
    strategy' = strategy,
    targetErr' = targetErr,
    maxRestarts' = maxRestarts,
    stopChildren' = stopChildren,
    catcherEnabled' = catcherEnabled,
    phase' = phase,
    restartCount' = restartCount,
    windowActive' = windowActive,
    activeChildren' = activeChildren,
    waitingChildren' = waitingChildren,
    gotScheduledRestart' = gotScheduledRestart,
    timersActive' = timersActive,
    preRestartCount' = preRestartCount,
    escalated' = escalated,
    childFailedSent' = childFailedSent,
    parentErrorLogged' = parentErrorLogged,
    errorLogCount' = errorLogCount,
    lastErrType' = lastErrType,
    lastVia' = lastVia,
    lastInputBypassed' = lastInputBypassed,
    unownedSignalsDelivered' = unownedSignalsDelivered,
    unownedSignalsReceived' = unownedSignalsReceived,
    deferredSignalsStashed' = deferredSignalsStashed,
    deferredSignalsDelivered' = deferredSignalsDelivered,
    unexpectedOwnRestartFailed' = unexpectedOwnRestartFailed,
  }

  // While `restartingInProgress` is active, any signal other than `Terminated`
  // of a waiting child (including `PostStop` and `PreRestart`) is stashed or
  // dropped on overflow (`Supervision.scala:256-274`).
  action receiveDeferredSignalWhileRestarting: bool = all {
    phase == "WaitingRestart",
    if (deferredSignalsStashedDuringRestart) {
      if (stashLen < StashCap) all {
        stashLen' = stashLen + 1,
        deferredSignalsStashed' = deferredSignalsStashed + 1,
        deferredSignalsDelivered' = deferredSignalsDelivered,
        droppedCount' = droppedCount,
        droppedWithInput' = droppedWithInput,
        lastAction' = "stashDeferredSignal",
      } else all {
        stashLen' = stashLen,
        deferredSignalsStashed' = deferredSignalsStashed,
        deferredSignalsDelivered' = deferredSignalsDelivered,
        droppedCount' = droppedCount + 1,
        droppedWithInput' = if (droppedCarriesInput) droppedWithInput + 1 else droppedWithInput,
        lastAction' = "dropOverflowDeferredSignal",
      }
    } else all {
      stashLen' = stashLen,
      deferredSignalsStashed' = deferredSignalsStashed,
      deferredSignalsDelivered' = deferredSignalsDelivered + 1,
      droppedCount' = droppedCount,
      droppedWithInput' = droppedWithInput,
      lastAction' = "deferredSignalForwardedEarly",
    },
    strategy' = strategy,
    targetErr' = targetErr,
    maxRestarts' = maxRestarts,
    stopChildren' = stopChildren,
    catcherEnabled' = catcherEnabled,
    phase' = phase,
    restartCount' = restartCount,
    windowActive' = windowActive,
    activeChildren' = activeChildren,
    waitingChildren' = waitingChildren,
    gotScheduledRestart' = gotScheduledRestart,
    timersActive' = timersActive,
    preRestartCount' = preRestartCount,
    escalated' = escalated,
    childFailedSent' = childFailedSent,
    parentErrorLogged' = parentErrorLogged,
    errorLogCount' = errorLogCount,
    lastErrType' = lastErrType,
    lastVia' = lastVia,
    lastInputBypassed' = lastInputBypassed,
    unownedSignalsDelivered' = unownedSignalsDelivered,
    unownedSignalsReceived' = unownedSignalsReceived,
    unexpectedOwnRestartFailed' = unexpectedOwnRestartFailed,
  }

  action childTerminated: bool = all {
    phase == "WaitingRestart",
    waitingChildren > 0,
    val rem = waitingChildren - 1
    val ready = rem == 0 and gotScheduledRestart
    all {
      waitingChildren' = rem,
      phase' = if (ready) "Running" else "WaitingRestart",
      stashLen' = if (ready) 0 else stashLen,
      deferredSignalsStashed' = if (ready) 0 else deferredSignalsStashed,
      deferredSignalsDelivered' =
        if (ready) deferredSignalsDelivered + deferredSignalsStashed else deferredSignalsDelivered,
      timersActive' = false,
      lastAction' = if (ready) "childTerminatedRestartComplete" else "childTerminated",
    },
    strategy' = strategy,
    targetErr' = targetErr,
    maxRestarts' = maxRestarts,
    stopChildren' = stopChildren,
    catcherEnabled' = catcherEnabled,
    restartCount' = restartCount,
    windowActive' = windowActive,
    activeChildren' = activeChildren,
    gotScheduledRestart' = gotScheduledRestart,
    droppedCount' = droppedCount,
    droppedWithInput' = droppedWithInput,
    preRestartCount' = preRestartCount,
    escalated' = escalated,
    childFailedSent' = childFailedSent,
    parentErrorLogged' = parentErrorLogged,
    errorLogCount' = errorLogCount,
    lastErrType' = lastErrType,
    lastVia' = lastVia,
    lastInputBypassed' = lastInputBypassed,
    unownedSignalsDelivered' = unownedSignalsDelivered,
    unownedSignalsReceived' = unownedSignalsReceived,
    unexpectedOwnRestartFailed' = unexpectedOwnRestartFailed,
  }

  action scheduledRestartFired: bool = all {
    phase == "WaitingRestart",
    strategy == "Backoff",
    not(gotScheduledRestart),
    val ready = waitingChildren == 0
    all {
      gotScheduledRestart' = true,
      phase' = if (ready) "Running" else "WaitingRestart",
      stashLen' = if (ready) 0 else stashLen,
      deferredSignalsStashed' = if (ready) 0 else deferredSignalsStashed,
      deferredSignalsDelivered' =
        if (ready) deferredSignalsDelivered + deferredSignalsStashed else deferredSignalsDelivered,
      timersActive' = false,
      lastAction' = if (ready) "scheduledRestartComplete" else "scheduledRestartWaitingChildren",
    },
    strategy' = strategy,
    targetErr' = targetErr,
    maxRestarts' = maxRestarts,
    stopChildren' = stopChildren,
    catcherEnabled' = catcherEnabled,
    restartCount' = restartCount,
    windowActive' = windowActive,
    activeChildren' = activeChildren,
    waitingChildren' = waitingChildren,
    droppedCount' = droppedCount,
    droppedWithInput' = droppedWithInput,
    preRestartCount' = preRestartCount,
    escalated' = escalated,
    childFailedSent' = childFailedSent,
    parentErrorLogged' = parentErrorLogged,
    errorLogCount' = errorLogCount,
    lastErrType' = lastErrType,
    lastVia' = lastVia,
    lastInputBypassed' = lastInputBypassed,
    unownedSignalsDelivered' = unownedSignalsDelivered,
    unownedSignalsReceived' = unownedSignalsReceived,
    unexpectedOwnRestartFailed' = unexpectedOwnRestartFailed,
  }

  // Own `ScheduledRestart` arrives when no restart is in progress
  // (`Supervision.scala:236-237`): fails with `IllegalStateException`.
  action unexpectedOwnScheduledRestart: bool = all {
    phase == "Running",
    strategy == "Backoff",
    gotScheduledRestart,
    if (unexpectedOwnRestartFails) all {
      phase' = "Stopped",
      escalated' = true,
      childFailedSent' = true,
      parentErrorLogged' = true,
      errorLogCount' = errorLogCount + 1,
      timersActive' = false,
      unexpectedOwnRestartFailed' = true,
      lastAction' = "unexpectedOwnScheduledRestartFailed",
    } else all {
      phase' = phase,
      escalated' = escalated,
      childFailedSent' = childFailedSent,
      parentErrorLogged' = parentErrorLogged,
      errorLogCount' = errorLogCount,
      timersActive' = timersActive,
      unexpectedOwnRestartFailed' = false,
      lastAction' = "unexpectedOwnScheduledRestartIgnored",
    },
    strategy' = strategy,
    targetErr' = targetErr,
    maxRestarts' = maxRestarts,
    stopChildren' = stopChildren,
    catcherEnabled' = catcherEnabled,
    restartCount' = restartCount,
    windowActive' = windowActive,
    activeChildren' = activeChildren,
    waitingChildren' = waitingChildren,
    gotScheduledRestart' = gotScheduledRestart,
    stashLen' = stashLen,
    droppedCount' = droppedCount,
    droppedWithInput' = droppedWithInput,
    preRestartCount' = preRestartCount,
    lastErrType' = lastErrType,
    lastVia' = lastVia,
    lastInputBypassed' = lastInputBypassed,
    unownedSignalsDelivered' = unownedSignalsDelivered,
    unownedSignalsReceived' = unownedSignalsReceived,
    deferredSignalsStashed' = deferredSignalsStashed,
    deferredSignalsDelivered' = deferredSignalsDelivered,
  }

  // The setup of a backoff restart fails. The restart starts the behavior
  // again on whichever comes last of its timer and the termination of its last
  // child (`Supervision.scala:226-235,260-263`), so the failure follows either.
  action restartSetupFailed(err: str, via: str, onLastChild: bool): bool = {
    val caught = canCatch(via, catcherEnabled)
    val matched = caught and matchesTarget(targetErr, err)
    val limitReached = maxRestarts >= 0 and restartCount >= maxRestarts
    all {
      phase == "WaitingRestart",
      strategy == "Backoff",
      if (onLastChild) gotScheduledRestart and waitingChildren == 1
      else not(gotScheduledRestart) and waitingChildren == 0,
      caught,
      lastErrType' = err,
      lastVia' = via,
      lastInputBypassed' = false,
      unownedSignalsDelivered' = unownedSignalsDelivered,
      unownedSignalsReceived' = unownedSignalsReceived,
      deferredSignalsDelivered' = deferredSignalsDelivered,
      unexpectedOwnRestartFailed' = unexpectedOwnRestartFailed,
      timersActive' = false,
      if (not(matched)) all {
        phase' = "Stopped",
        escalated' = true,
        childFailedSent' = true,
        parentErrorLogged' = true,
        errorLogCount' = errorLogCount + 1,
        restartCount' = restartCount,
        gotScheduledRestart' = true,
        stashLen' = 0,
        deferredSignalsStashed' = 0,
        lastAction' = "scheduledRestartSetupMismatch",
      } else if (limitReached) all {
        phase' = "Failed",
        escalated' = false,
        childFailedSent' = true,
        parentErrorLogged' = parentLogsTypedFailed,
        errorLogCount' = errorLogCount + (if (parentLogsTypedFailed) 2 else 1),
        restartCount' = restartCount,
        gotScheduledRestart' = true,
        stashLen' = 0,
        deferredSignalsStashed' = 0,
        lastAction' = "scheduledRestartSetupLimitFailed",
      } else all {
        phase' = "WaitingRestart",
        escalated' = false,
        childFailedSent' = false,
        parentErrorLogged' = false,
        errorLogCount' = errorLogCount + 1,
        restartCount' = restartCount + 1,
        gotScheduledRestart' = false,
        stashLen' = stashLen,
        deferredSignalsStashed' = deferredSignalsStashed,
        lastAction' = "scheduledRestartSetupRetry",
      },
      strategy' = strategy,
      targetErr' = targetErr,
      maxRestarts' = maxRestarts,
      stopChildren' = stopChildren,
      catcherEnabled' = catcherEnabled,
      windowActive' = windowActive,
      activeChildren' = activeChildren,
      waitingChildren' = 0,
      droppedCount' = droppedCount,
      droppedWithInput' = droppedWithInput,
      preRestartCount' = preRestartCount,
    }
  }

  // The timer of a backoff restart fires with no child to wait for, and the
  // setup fails.
  action scheduledRestartSetupFailed(err: str, via: str): bool = restartSetupFailed(err, via, false)

  // The last child stops after the timer of a backoff restart has fired, and
  // the setup fails.
  action lastChildStoppedSetupFailed(err: str, via: str): bool = restartSetupFailed(err, via, true)

  // A backoff restart's `setup` fails while unstashing into a retained
  // behavior (`StashBuffer::unstash_all` -> `keep_behavior_on_failure`).
  // When retrying, `handle_restart_start_failure` takes the retained behavior
  // and delivers `PreRestart` through `FailureMatcher::run_intercepted`
  // (`Supervision.scala:322,348-351`). If `PreRestart` itself fails
  // (`preRestartFails`), the failure is caught and logged as an extra error.
  action scheduledRestartSetupUnstashFailed(err: str, via: str, preRestartFails: bool): bool = {
    val caught = canCatch(via, catcherEnabled)
    val matched = caught and matchesTarget(targetErr, err)
    val limitReached = maxRestarts >= 0 and restartCount >= maxRestarts
    all {
      phase == "WaitingRestart",
      strategy == "Backoff",
      not(gotScheduledRestart),
      waitingChildren == 0,
      caught,
      lastErrType' = err,
      lastVia' = via,
      lastInputBypassed' = false,
      unownedSignalsDelivered' = unownedSignalsDelivered,
      unownedSignalsReceived' = unownedSignalsReceived,
      deferredSignalsDelivered' = deferredSignalsDelivered,
      unexpectedOwnRestartFailed' = unexpectedOwnRestartFailed,
      timersActive' = false,
      if (not(matched)) all {
        phase' = "Stopped",
        escalated' = true,
        childFailedSent' = true,
        parentErrorLogged' = true,
        errorLogCount' = errorLogCount + 1,
        restartCount' = restartCount,
        gotScheduledRestart' = true,
        stashLen' = 0,
        deferredSignalsStashed' = 0,
        preRestartCount' = preRestartCount,
        lastAction' = "scheduledRestartSetupMismatch",
      } else if (limitReached) all {
        phase' = "Failed",
        escalated' = false,
        childFailedSent' = true,
        parentErrorLogged' = parentLogsTypedFailed,
        errorLogCount' = errorLogCount + (if (parentLogsTypedFailed) 2 else 1),
        restartCount' = restartCount,
        gotScheduledRestart' = true,
        stashLen' = 0,
        deferredSignalsStashed' = 0,
        preRestartCount' = preRestartCount,
        lastAction' = "scheduledRestartSetupLimitFailed",
      } else all {
        phase' = "WaitingRestart",
        escalated' = false,
        childFailedSent' = false,
        parentErrorLogged' = false,
        errorLogCount' = errorLogCount + 1 + (if (setupUnstashSignalsPreRestart and preRestartFails) 1 else 0),
        restartCount' = restartCount + 1,
        gotScheduledRestart' = false,
        stashLen' = stashLen,
        deferredSignalsStashed' = deferredSignalsStashed,
        preRestartCount' = preRestartCount + (if (setupUnstashSignalsPreRestart) 1 else 0),
        lastAction' = "scheduledRestartSetupUnstashRetry",
      },
      strategy' = strategy,
      targetErr' = targetErr,
      maxRestarts' = maxRestarts,
      stopChildren' = stopChildren,
      catcherEnabled' = catcherEnabled,
      windowActive' = windowActive,
      activeChildren' = activeChildren,
      waitingChildren' = 0,
      droppedCount' = droppedCount,
      droppedWithInput' = droppedWithInput,
    }
  }

  action failOnMessageErrA: bool = failOnMessage("ErrA", "ActorError")

  action scheduledRestartSetupUnstashFailedOk: bool =
    scheduledRestartSetupUnstashFailed("ErrA", "ActorError", false)

  action scheduledRestartSetupUnstashFailedPreRestartFails: bool =
    scheduledRestartSetupUnstashFailed("ErrA", "ActorError", true)

  action idleAfterTerminal: bool = all {
    phase == "Failed" or phase == "Stopped",
    strategy' = strategy,
    targetErr' = targetErr,
    maxRestarts' = maxRestarts,
    stopChildren' = stopChildren,
    catcherEnabled' = catcherEnabled,
    phase' = phase,
    restartCount' = restartCount,
    windowActive' = windowActive,
    activeChildren' = activeChildren,
    waitingChildren' = waitingChildren,
    gotScheduledRestart' = gotScheduledRestart,
    stashLen' = stashLen,
    droppedCount' = droppedCount,
    droppedWithInput' = droppedWithInput,
    timersActive' = timersActive,
    preRestartCount' = preRestartCount,
    escalated' = escalated,
    childFailedSent' = childFailedSent,
    parentErrorLogged' = parentErrorLogged,
    errorLogCount' = errorLogCount,
    lastErrType' = lastErrType,
    lastVia' = lastVia,
    lastInputBypassed' = lastInputBypassed,
    unownedSignalsDelivered' = unownedSignalsDelivered,
    unownedSignalsReceived' = unownedSignalsReceived,
    deferredSignalsStashed' = deferredSignalsStashed,
    deferredSignalsDelivered' = deferredSignalsDelivered,
    unexpectedOwnRestartFailed' = unexpectedOwnRestartFailed,
    lastAction' = lastAction,
  }

  action initSetupUnstash: bool = initWith("Backoff", "ErrA", 2, false, true)

  action stepSetupUnstash: bool = any {
    startOk,
    failOnMessageErrA,
    scheduledRestartSetupUnstashFailedOk,
    scheduledRestartSetupUnstashFailedPreRestartFails,
    scheduledRestartFired,
    idleAfterTerminal,
  }

  action initRestartSignals: bool = initWith("Backoff", "ErrA", 2, false, true)

  action stepRestartSignals: bool = any {
    startOk,
    failOnMessageErrA,
    receiveDeferredSignalWhileRestarting,
    scheduledRestartFired,
    unexpectedOwnScheduledRestart,
    idleAfterTerminal,
  }

  // The timer of a supervisor that a restart replaced fires: no supervisor
  // owns its signal any longer. While the behavior runs, the supervisor passes
  // the signal on to it (`Supervision.scala:240-243,251-253`). While it waits
  // to restart, the supervisor's nested behavior is the empty placeholder
  // `prepareRestart` returned (`Supervision.scala:387,392`), so the signal
  // neither reaches the behavior nor completes or resets the restart.
  action unownedSupervisorSignal: bool = all {
    phase == "Running" or phase == "WaitingRestart",
    unownedSignalsDelivered' =
      if (phase == "Running" and unownedSignalsReachBehavior) unownedSignalsDelivered + 1 else unownedSignalsDelivered,
    unownedSignalsReceived' = if (phase == "Running") unownedSignalsReceived + 1 else unownedSignalsReceived,
    strategy' = strategy,
    targetErr' = targetErr,
    maxRestarts' = maxRestarts,
    stopChildren' = stopChildren,
    catcherEnabled' = catcherEnabled,
    phase' = phase,
    restartCount' = restartCount,
    windowActive' = windowActive,
    activeChildren' = activeChildren,
    waitingChildren' = waitingChildren,
    gotScheduledRestart' = gotScheduledRestart,
    stashLen' = stashLen,
    droppedCount' = droppedCount,
    droppedWithInput' = droppedWithInput,
    timersActive' = timersActive,
    preRestartCount' = preRestartCount,
    escalated' = escalated,
    childFailedSent' = childFailedSent,
    parentErrorLogged' = parentErrorLogged,
    errorLogCount' = errorLogCount,
    lastErrType' = lastErrType,
    lastVia' = lastVia,
    lastInputBypassed' = lastInputBypassed,
    deferredSignalsStashed' = deferredSignalsStashed,
    deferredSignalsDelivered' = deferredSignalsDelivered,
    unexpectedOwnRestartFailed' = unexpectedOwnRestartFailed,
    lastAction' = if (phase == "Running") "unownedSignalDelivered" else "unownedSignalWhileRestarting",
  }

  action step: bool = any {
    startOk,
    spawnChild,
    armTimer,
    expireWindow,
    resetBackoffCount,
    nondet err = oneOf(Set("ErrA", "ErrB"))
    nondet via = oneOf(Set("ActorError", "Panic"))
    failOnStart(err, via),
    nondet err = oneOf(Set("ErrA", "ErrB"))
    nondet via = oneOf(Set("ActorError", "Panic"))
    failOnMessage(err, via),
    nondet err = oneOf(Set("ErrA", "ErrB"))
    nondet via = oneOf(Set("ActorError", "Panic"))
    failOnBypassedMessage(err, via),
    nondet chainErr = oneOf(Set("ErrA", "ErrB"))
    nondet chainVia = oneOf(Set("ActorError", "Panic"))
    nondet chainSetupErr = oneOf(Set("ErrA", "ErrB"))
    nondet chainSetupFailures = oneOf(Set(1, 2))
    failOnMessageWithFailingRestart(chainErr, chainVia, chainSetupErr, chainSetupFailures),
    unownedSupervisorSignal,
    receiveWhileRestarting,
    receiveDeferredSignalWhileRestarting,
    childTerminated,
    scheduledRestartFired,
    unexpectedOwnScheduledRestart,
    nondet err = oneOf(Set("ErrA", "ErrB"))
    nondet via = oneOf(Set("ActorError", "Panic"))
    scheduledRestartSetupFailed(err, via),
    nondet lastChildErr = oneOf(Set("ErrA", "ErrB"))
    nondet lastChildVia = oneOf(Set("ActorError", "Panic"))
    lastChildStoppedSetupFailed(lastChildErr, lastChildVia),
    scheduledRestartSetupUnstashFailedOk,
    scheduledRestartSetupUnstashFailedPreRestartFails,
  }

  // Invariants (blueprint §3.1)
  val typeMismatchAlwaysEscalates: bool =
    (lastErrType != "" and not(matchesTarget(targetErr, lastErrType))) implies escalated

  val actorErrorWorksWithoutCatcher: bool =
    (lastVia == "ActorError" and not(catcherEnabled)) implies
      (lastAction != "init")

  // `Backoff` prepares a restart on every first start failure and decides the
  // limit when a scheduled restart fails (`Supervision.scala:312-313,339`), so
  // with `maxRestarts == 0` the count reaches 1 before the limit stops it.
  val restartLimitEnforced: bool =
    (maxRestarts >= 0) implies
      (restartCount <= maxRestarts or (strategy == "Backoff" and restartCount <= 1))

  val childrenStoppedBeforeRestart: bool =
    (phase == "Running") implies (waitingChildren == 0)

  val stashBoundedAndPreservedOnUnstashFailure: bool =
    stashLen >= 0 and stashLen <= StashCap and droppedCount >= 0

  val timersCancelledOnFailureAndRestart: bool =
    (phase == "WaitingRestart" or phase == "Failed" or phase == "Stopped") implies not(timersActive)

  val droppedOverflowPublishesInput: bool =
    droppedWithInput == droppedCount

  // The supervisor's strategy decides a matching failure of a bypassed
  // message, as it does any other; only a failure it does not match escalates
  // past it.
  val bypassedFailuresSupervised: bool =
    (lastInputBypassed and matchesTarget(targetErr, lastErrType) and canCatch(lastVia, catcherEnabled)) implies
      lastAction != "failMismatchEscalate"

  // Every unowned supervisor signal the supervisor receives reaches the
  // behavior, one delivery for each.
  val unownedSupervisorSignalsReachBehavior: bool =
    unownedSignalsDelivered == unownedSignalsReceived

  // The first start failure counts itself toward the limit
  // (`Supervision.scala:306`), so a first start that fails prepares a restart
  // of `Restart` only when one more restart stays within the limit.
  val firstStartFailureCountsItself: bool =
    (lastAction == "startFailedPrepareRestart" and strategy == "Restart" and maxRestarts >= 0 and restartCount == 1)
      implies maxRestarts > 1

  // An unlimited `Restart` does not restart again when a restarted setup
  // fails in the synchronous chain: the failure propagates
  // (`Supervision.scala:305-306`).
  val unlimitedChainSetupFailurePropagates: bool =
    (lastAction == "failRestartSetupRetried" and strategy == "Restart") implies maxRestarts >= 0

  val typedFailedSuppressesParentErrorLog: bool =
    (phase == "Failed") implies not(parentErrorLogged)

  // The parent gets `ChildFailed` for every actor that failed, except one that
  // its supervisor stopped because it failed to start.
  val childFailedSentUnlessStartStopped: bool =
    childFailedSent == ((phase == "Failed" or phase == "Stopped") and lastAction != "startFailedStop")

  val setupUnstashDeliversPreRestart: bool =
    (lastAction == "scheduledRestartSetupUnstashRetry" and setupUnstashSignalsPreRestart) implies
      (preRestartCount >= 1)

  val deferredSignalsWaitForRestart: bool =
    (phase == "WaitingRestart") implies (lastAction != "deferredSignalForwardedEarly")

  val deferredSignalsBoundedByStash: bool =
    deferredSignalsStashed >= 0 and deferredSignalsStashed <= stashLen

  val unexpectedOwnRestartAlwaysFails: bool =
    lastAction != "unexpectedOwnScheduledRestartIgnored" and
      ((lastAction == "unexpectedOwnScheduledRestartFailed") implies
        (phase == "Stopped" and unexpectedOwnRestartFailed and escalated))

  val invariant: bool = all {
    childFailedSentUnlessStartStopped,
    typeMismatchAlwaysEscalates,
    actorErrorWorksWithoutCatcher,
    restartLimitEnforced,
    childrenStoppedBeforeRestart,
    stashBoundedAndPreservedOnUnstashFailure,
    timersCancelledOnFailureAndRestart,
    typedFailedSuppressesParentErrorLog,
    droppedOverflowPublishesInput,
    bypassedFailuresSupervised,
    unownedSupervisorSignalsReachBehavior,
    firstStartFailureCountsItself,
    unlimitedChainSetupFailurePropagates,
    setupUnstashDeliversPreRestart,
    deferredSignalsWaitForRestart,
    deferredSignalsBoundedByStash,
    unexpectedOwnRestartAlwaysFails,
  }

  // Deterministic MBT fixture runs
  run noStdActorErrorRestartAndLimitTest =
    initWith("Restart", "ErrA", 1, true, false)
      .then(startOk)
      .then(spawnChild)
      .then(armTimer)
      .then(failOnMessage("ErrA", "ActorError"))
      .then(receiveWhileRestarting)
      .then(receiveWhileRestarting)
      .then(receiveWhileRestarting)
      .then(childTerminated)
      .then(failOnMessage("ErrA", "ActorError"))
      .expect(phase == "Stopped" and escalated and droppedCount == 1 and droppedWithInput == 1 and preRestartCount == 1 and invariant)

  run typeMismatchEscalatesTest =
    initWith("Resume", "ErrA", -1, true, false)
      .then(startOk)
      .then(failOnMessage("ErrA", "ActorError"))
      .then(failOnMessage("ErrB", "ActorError"))
      .expect(phase == "Stopped" and escalated and childFailedSent and invariant)

  run backoffRestartAndResetTest =
    initWith("Backoff", "Any", 1, false, false)
      .then(startOk)
      .then(failOnMessage("ErrA", "ActorError"))
      .then(receiveWhileRestarting)
      .then(scheduledRestartFired)
      .then(resetBackoffCount)
      .then(failOnMessage("ErrB", "ActorError"))
      .then(scheduledRestartFired)
      .then(failOnMessage("ErrA", "ActorError"))
      .expect(phase == "Failed" and childFailedSent and not(escalated) and invariant)

  run unlimitedStartFailureStopsTest =
    initWith("Restart", "ErrA", -1, true, false)
      .then(failOnStart("ErrA", "ActorError"))
      .expect(phase == "Stopped" and escalated and restartCount == 0 and invariant)

  run startFailureUnderStopTerminatesTest =
    initWith("Stop", "ErrA", -1, true, true)
      .then(failOnStart("ErrA", "ActorError"))
      .expect(phase == "Failed" and not(childFailedSent) and not(parentErrorLogged) and errorLogCount == 1 and invariant)

  run restartWaitsForChildTest =
    initWith("Restart", "ErrA", 1, true, false)
      .then(startOk)
      .then(spawnChild)
      .then(failOnMessage("ErrA", "ActorError"))
      .expect(phase == "WaitingRestart" and waitingChildren == 1 and invariant)

  run backoffStartRetryHitsMaxRestartsTest =
    initWith("Backoff", "ErrA", 1, false, false)
      .then(failOnStart("ErrA", "ActorError"))
      .then(receiveWhileRestarting)
      .then(scheduledRestartSetupFailed("ErrA", "ActorError"))
      .expect(phase == "Failed" and childFailedSent and restartCount == 1 and stashLen == 0 and not(parentErrorLogged) and errorLogCount == 2 and invariant)

  run stopSupervisionSuppressesParentErrorLogTest =
    initWith("Stop", "ErrA", -1, true, true)
      .then(startOk)
      .then(failOnMessage("ErrA", "Panic"))
      .expect(phase == "Failed" and childFailedSent and not(escalated) and not(parentErrorLogged) and errorLogCount == 1 and invariant)

  run backoffStashOverflowPublishesInputTest =
    initWith("Backoff", "ErrA", -1, false, false)
      .then(startOk)
      .then(failOnMessage("ErrA", "ActorError"))
      .then(receiveWhileRestarting)
      .then(receiveWhileRestarting)
      .then(receiveWhileRestarting)
      .then(receiveWhileRestarting)
      .then(scheduledRestartFired)
      .expect(phase == "Running" and stashLen == 0 and droppedCount == 2 and droppedWithInput == 2 and invariant)

  run bypassedMessageFailureRestartsTest =
    initWith("Restart", "ErrA", -1, false, false)
      .then(startOk)
      .then(failOnBypassedMessage("ErrA", "ActorError"))
      .expect(phase == "Running" and not(escalated) and preRestartCount == 1 and restartCount == 1 and invariant)

  run unownedSupervisorSignalReachesBehaviorTest =
    initWith("Backoff", "ErrA", -1, false, false)
      .then(startOk)
      .then(unownedSupervisorSignal)
      .then(unownedSupervisorSignal)
      .expect(phase == "Running" and unownedSignalsDelivered == 2 and restartCount == 0 and invariant)

  run restartLimitOneStopsAtFirstStartFailureTest =
    initWith("Restart", "ErrA", 1, true, false)
      .then(failOnStart("ErrA", "ActorError"))
      .expect(phase == "Stopped" and escalated and restartCount == 0 and invariant)

  run lastChildStoppedSetupFailureRetriesTest =
    initWith("Backoff", "ErrA", 2, true, false)
      .then(startOk)
      .then(spawnChild)
      .then(failOnMessage("ErrA", "ActorError"))
      .then(receiveWhileRestarting)
      .then(scheduledRestartFired)
      .then(lastChildStoppedSetupFailed("ErrA", "ActorError"))
      .then(scheduledRestartFired)
      .expect(phase == "Running" and waitingChildren == 0 and restartCount == 2 and stashLen == 0 and invariant)

  run unownedSignalWhileRestartingTest =
    initWith("Backoff", "ErrA", -1, false, false)
      .then(startOk)
      .then(failOnMessage("ErrA", "ActorError"))
      .then(unownedSupervisorSignal)
      .then(scheduledRestartFired)
      .expect(phase == "Running" and unownedSignalsDelivered == 0 and restartCount == 1 and invariant)

  run restartSetupFailureThenRecoveryTest =
    initWith("Restart", "ErrA", 2, false, false)
      .then(startOk)
      .then(failOnMessageWithFailingRestart("ErrA", "ActorError", "ErrA", 1))
      .expect(phase == "Running" and restartCount == 2 and preRestartCount == 1 and not(escalated) and invariant)

  run restartSetupFailuresReachTheLimitTest =
    initWith("Restart", "ErrA", 2, false, false)
      .then(startOk)
      .then(failOnMessageWithFailingRestart("ErrA", "ActorError", "ErrA", 2))
      .expect(phase == "Stopped" and escalated and restartCount == 2 and invariant)

  run restartSetupMismatchPropagatesTest =
    initWith("Restart", "ErrA", 2, false, false)
      .then(startOk)
      .then(failOnMessageWithFailingRestart("ErrA", "ActorError", "ErrB", 1))
      .expect(phase == "Stopped" and escalated and restartCount == 1 and invariant)

  run unlimitedRestartSetupFailurePropagatesTest =
    initWith("Restart", "ErrA", -1, false, false)
      .then(startOk)
      .then(failOnMessageWithFailingRestart("ErrA", "ActorError", "ErrA", 1))
      .expect(phase == "Stopped" and escalated and restartCount == 1 and invariant)

  run setupUnstashFailureDeliversPreRestartTest =
    initSetupUnstash
      .then(startOk)
      .then(failOnMessageErrA)
      .then(scheduledRestartSetupUnstashFailedPreRestartFails)
      .then(scheduledRestartFired)
      .expect(phase == "Running" and restartCount == 2 and preRestartCount == 2 and errorLogCount == 3 and invariant)

  run deferredSignalsStashedAndDeliveredAfterRestartTest =
    initRestartSignals
      .then(startOk)
      .then(failOnMessageErrA)
      .then(receiveDeferredSignalWhileRestarting)
      .then(receiveDeferredSignalWhileRestarting)
      .then(receiveDeferredSignalWhileRestarting)
      .then(scheduledRestartFired)
      .expect(
        phase == "Running" and
        stashLen == 0 and
        deferredSignalsStashed == 0 and
        deferredSignalsDelivered == 2 and
        droppedCount == 1 and
        droppedWithInput == 1 and
        invariant
      )

  run unexpectedOwnScheduledRestartFailsTest =
    initRestartSignals
      .then(startOk)
      .then(failOnMessageErrA)
      .then(scheduledRestartFired)
      .then(unexpectedOwnScheduledRestart)
      .expect(
        phase == "Stopped" and
        unexpectedOwnRestartFailed and
        escalated and
        childFailedSent and
        invariant
      )
}
