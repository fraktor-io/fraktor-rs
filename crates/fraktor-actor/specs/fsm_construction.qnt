// spec-kind: interface
// FSM construction (crates/fraktor-actor-kernel/src/kernel/actor/fsm/construction.rs).
//
// The model of what Pekko v2.0.0's FSM subclass does in its constructor
// that #1209 and #1426 port (FSM.scala 553, 593, 611, 679-680, 690-701,
// 886-888, 933-946). The constructor may start and cancel named timers,
// register the termination handler, start a timer the scheduler rejects,
// and call `initialize()`, in the constructor or in `preStart`.
//
// `initialize()` decides at the call: when the initial state has no state
// function, `terminate` records a failure, ends the timers started so far,
// and calls the handler registered so far; a handler registered later is
// never called, and the recorded reason makes the `postStop` that follows
// do nothing, so the timers started after it stay scheduled. A start the
// scheduler rejects throws at its call: the timers started before it stay
// scheduled, the constructor fails, and nothing after the call happens.
// Timers started in the constructor reach the scheduler whether or not
// `initialize()` is called. `initialize()` in `preStart` runs after the
// constructor's timers reached the scheduler; the port reports it at the
// next message or the stop.
//
// The building phase has no actor. `start` creates it (the constructor
// runs, then `preStart`); `message` sends it an ordinary message; `stop`
// stops it. The compared state is the phase, the handler calls as
// (handler version, reason), and the timers the actor has registered with
// the scheduler.
//
// Reasons: 0 none, 2 Shutdown, 3 Failure.
module fsm_construction {
  // 0 building, 1 running, 2 stopped, 3 failed to start.
  var phase: int
  // The timers the constructor has in its table.
  var table: Set[str]
  // The timers the actor has registered with the scheduler.
  var registered: Set[str]
  // The version of the handler `onTermination` holds now (0: none).
  var handler: int
  // The handler `initialize()` found for a missing state (0: none), and
  // whether its call is still to be made when the actor starts.
  var heardBy: int
  var failedAtInitialize: bool
  var initialized: bool
  var reason: int
  // A rejected start: whether the constructor made one, and the timers it
  // had started before it.
  var hasLong: bool
  var keptAtLong: Set[str]
  // `initialize()` in `preStart` on a missing state, waiting for its report.
  var initInPreStart: bool
  var lateFailurePending: bool
  // Each handler call, as (handler version, reason).
  var calls: List[(int, int)]
  // Transition handlers registered so far (0..MAX_TRANS_HANDLER), whether
  // state 1 has a state timeout registered, and the state last passed to
  // `start_with` (1 or 2).
  var transHandlers: int
  var hasTimeout1: bool
  var currentState: int
  // Snapshot captured at `initPresent`: transition handler count, whether
  // the initial state had a state timeout, and the initial state itself.
  var initTransHandlers: int
  var initTimeoutArmed: bool
  var initState: int
  // Observed initial transition once the actor starts: how many transition
  // handlers heard it, which state it reported, whether the state timer is
  // active, and the running actor's current state (0 when not running in a
  // present state).
  var observedInitHandlers: int
  var observedInitState: int
  var stateTimerActive: bool
  var observedState: int

  pure val BUILDING = 0
  pure val RUNNING = 1
  pure val STOPPED = 2
  pure val FAILED = 3
  pure val NONE = 0
  pure val SHUTDOWN = 2
  pure val FAILURE = 3
  pure val MAX_HANDLER = 2
  pure val MAX_TRANS_HANDLER = 2

  action init = all {
    phase' = BUILDING,
    table' = Set(),
    registered' = Set(),
    handler' = 0,
    heardBy' = 0,
    failedAtInitialize' = false,
    initialized' = false,
    reason' = NONE,
    hasLong' = false,
    keptAtLong' = Set(),
    initInPreStart' = false,
    lateFailurePending' = false,
    calls' = List(),
    transHandlers' = 1,
    hasTimeout1' = false,
    currentState' = 1,
    initTransHandlers' = 0,
    initTimeoutArmed' = false,
    initState' = 0,
    observedInitHandlers' = 0,
    observedInitState' = 0,
    stateTimerActive' = false,
    observedState' = 0,
  }

  action building(t: Set[str], h: int): bool = all {
    phase == BUILDING,
    not(hasLong),
    phase' = phase,
    table' = t,
    registered' = registered,
    handler' = h,
    heardBy' = heardBy,
    failedAtInitialize' = failedAtInitialize,
    initialized' = initialized,
    reason' = reason,
    hasLong' = hasLong,
    keptAtLong' = keptAtLong,
    initInPreStart' = initInPreStart,
    lateFailurePending' = lateFailurePending,
    calls' = calls,
    transHandlers' = transHandlers,
    hasTimeout1' = hasTimeout1,
    currentState' = currentState,
    initTransHandlers' = initTransHandlers,
    initTimeoutArmed' = initTimeoutArmed,
    initState' = initState,
    observedInitHandlers' = observedInitHandlers,
    observedInitState' = observedInitState,
    stateTimerActive' = stateTimerActive,
    observedState' = observedState,
  }

  action startTimer(name: str): bool = building(table.union(Set(name)), handler)
  action startT = startTimer("T")
  action startU = startTimer("U")
  action cancelT = building(table.exclude(Set("T")), handler)
  action register = all { handler < MAX_HANDLER, building(table, handler + 1) }

  action addTransHandler = all {
    phase == BUILDING,
    not(hasLong),
    transHandlers < MAX_TRANS_HANDLER,
    phase' = phase,
    table' = table,
    registered' = registered,
    handler' = handler,
    heardBy' = heardBy,
    failedAtInitialize' = failedAtInitialize,
    initialized' = initialized,
    reason' = reason,
    hasLong' = hasLong,
    keptAtLong' = keptAtLong,
    initInPreStart' = initInPreStart,
    lateFailurePending' = lateFailurePending,
    calls' = calls,
    transHandlers' = transHandlers + 1,
    hasTimeout1' = hasTimeout1,
    currentState' = currentState,
    initTransHandlers' = initTransHandlers,
    initTimeoutArmed' = initTimeoutArmed,
    initState' = initState,
    observedInitHandlers' = observedInitHandlers,
    observedInitState' = observedInitState,
    stateTimerActive' = stateTimerActive,
    observedState' = observedState,
  }

  action setStateTimeout = all {
    phase == BUILDING,
    not(hasLong),
    not(hasTimeout1),
    phase' = phase,
    table' = table,
    registered' = registered,
    handler' = handler,
    heardBy' = heardBy,
    failedAtInitialize' = failedAtInitialize,
    initialized' = initialized,
    reason' = reason,
    hasLong' = hasLong,
    keptAtLong' = keptAtLong,
    initInPreStart' = initInPreStart,
    lateFailurePending' = lateFailurePending,
    calls' = calls,
    transHandlers' = transHandlers,
    hasTimeout1' = true,
    currentState' = currentState,
    initTransHandlers' = initTransHandlers,
    initTimeoutArmed' = initTimeoutArmed,
    initState' = initState,
    observedInitHandlers' = observedInitHandlers,
    observedInitState' = observedInitState,
    stateTimerActive' = stateTimerActive,
    observedState' = observedState,
  }

  action startWith2 = all {
    phase == BUILDING,
    not(hasLong),
    not(failedAtInitialize),
    not(initInPreStart),
    currentState != 2,
    phase' = phase,
    table' = table,
    registered' = registered,
    handler' = handler,
    heardBy' = heardBy,
    failedAtInitialize' = failedAtInitialize,
    initialized' = initialized,
    reason' = reason,
    hasLong' = hasLong,
    keptAtLong' = keptAtLong,
    initInPreStart' = initInPreStart,
    lateFailurePending' = lateFailurePending,
    calls' = calls,
    transHandlers' = transHandlers,
    hasTimeout1' = hasTimeout1,
    currentState' = 2,
    initTransHandlers' = initTransHandlers,
    initTimeoutArmed' = initTimeoutArmed,
    initState' = initState,
    observedInitHandlers' = observedInitHandlers,
    observedInitState' = observedInitState,
    stateTimerActive' = stateTimerActive,
    observedState' = observedState,
  }

  // A start the scheduler rejects: the constructor fails at this call.
  action startLong = all {
    phase == BUILDING,
    not(hasLong),
    phase' = phase,
    table' = table,
    registered' = registered,
    handler' = handler,
    heardBy' = heardBy,
    failedAtInitialize' = failedAtInitialize,
    initialized' = initialized,
    reason' = reason,
    hasLong' = true,
    keptAtLong' = table,
    initInPreStart' = initInPreStart,
    lateFailurePending' = lateFailurePending,
    calls' = calls,
    transHandlers' = transHandlers,
    hasTimeout1' = hasTimeout1,
    currentState' = currentState,
    initTransHandlers' = initTransHandlers,
    initTimeoutArmed' = initTimeoutArmed,
    initState' = initState,
    observedInitHandlers' = observedInitHandlers,
    observedInitState' = observedInitState,
    stateTimerActive' = stateTimerActive,
    observedState' = observedState,
  }

  // `initialize()` in the constructor with the initial state present: the
  // transition runs when the actor starts, using the handlers, state timeout,
  // and initial state captured at this call (`FSM.scala:690-701`).
  action initPresent = all {
    not(initialized),
    not(initInPreStart),
    phase == BUILDING,
    not(hasLong),
    phase' = phase,
    table' = table,
    registered' = registered,
    handler' = handler,
    heardBy' = heardBy,
    failedAtInitialize' = false,
    initialized' = true,
    reason' = reason,
    hasLong' = hasLong,
    keptAtLong' = keptAtLong,
    initInPreStart' = initInPreStart,
    lateFailurePending' = lateFailurePending,
    calls' = calls,
    transHandlers' = transHandlers,
    hasTimeout1' = hasTimeout1,
    currentState' = currentState,
    initTransHandlers' = transHandlers,
    initTimeoutArmed' = (currentState == 1 and hasTimeout1),
    initState' = currentState,
    observedInitHandlers' = observedInitHandlers,
    observedInitState' = observedInitState,
    stateTimerActive' = stateTimerActive,
    observedState' = observedState,
  }

  // `initialize()` in the constructor with the initial state missing:
  // `terminate` at the call.
  action initMissing = all {
    not(initialized),
    not(initInPreStart),
    currentState == 1,
    phase == BUILDING,
    not(hasLong),
    phase' = phase,
    table' = Set(),
    registered' = registered,
    handler' = handler,
    heardBy' = handler,
    failedAtInitialize' = true,
    initialized' = true,
    reason' = FAILURE,
    hasLong' = hasLong,
    keptAtLong' = keptAtLong,
    initInPreStart' = initInPreStart,
    lateFailurePending' = lateFailurePending,
    calls' = calls,
    transHandlers' = transHandlers,
    hasTimeout1' = hasTimeout1,
    currentState' = currentState,
    initTransHandlers' = initTransHandlers,
    initTimeoutArmed' = initTimeoutArmed,
    initState' = initState,
    observedInitHandlers' = observedInitHandlers,
    observedInitState' = observedInitState,
    stateTimerActive' = stateTimerActive,
    observedState' = observedState,
  }

  // The constructor leaves `initialize()` with the state missing to
  // `preStart`.
  action initMissingInPreStart = all {
    not(initialized),
    not(initInPreStart),
    currentState == 1,
    phase == BUILDING,
    not(hasLong),
    phase' = phase,
    table' = table,
    registered' = registered,
    handler' = handler,
    heardBy' = heardBy,
    failedAtInitialize' = failedAtInitialize,
    initialized' = initialized,
    reason' = reason,
    hasLong' = hasLong,
    keptAtLong' = keptAtLong,
    initInPreStart' = true,
    lateFailurePending' = lateFailurePending,
    calls' = calls,
    transHandlers' = transHandlers,
    hasTimeout1' = hasTimeout1,
    currentState' = currentState,
    initTransHandlers' = initTransHandlers,
    initTimeoutArmed' = initTimeoutArmed,
    initState' = initState,
    observedInitHandlers' = observedInitHandlers,
    observedInitState' = observedInitState,
    stateTimerActive' = stateTimerActive,
    observedState' = observedState,
  }

  // The actor starts: the timers of the table reach the scheduler, and the
  // handler `initialize()` found is called for a missing state. A rejected
  // start fails it with the timers started before that call registered,
  // after the handler of an `initialize()` that came before it. For a
  // present initial state, the initial transition uses what `initialize()`
  // captured at its call.
  action start = all {
    phase == BUILDING,
    phase' = if (hasLong) FAILED else RUNNING,
    table' = table,
    registered' = if (hasLong) keptAtLong else table,
    handler' = handler,
    heardBy' = heardBy,
    failedAtInitialize' = failedAtInitialize,
    initialized' = (initialized or initInPreStart),
    reason' = if (initInPreStart and not(hasLong)) FAILURE else reason,
    hasLong' = hasLong,
    keptAtLong' = keptAtLong,
    initInPreStart' = initInPreStart,
    lateFailurePending' = (initInPreStart and not(hasLong)),
    calls' = if (failedAtInitialize and heardBy > 0) calls.append((heardBy, FAILURE)) else calls,
    transHandlers' = transHandlers,
    hasTimeout1' = hasTimeout1,
    currentState' = currentState,
    initTransHandlers' = initTransHandlers,
    initTimeoutArmed' = initTimeoutArmed,
    initState' = initState,
    observedInitHandlers' = if (not(hasLong) and initialized and not(failedAtInitialize)) initTransHandlers else 0,
    observedInitState' = if (not(hasLong) and initialized and not(failedAtInitialize) and initTransHandlers > 0) initState else 0,
    stateTimerActive' = if (not(hasLong) and initialized and not(failedAtInitialize)) initTimeoutArmed else false,
    observedState' = if (not(hasLong) and not(failedAtInitialize) and not(initInPreStart)) currentState else 0,
  }

  // The report of `initialize()` in `preStart`: the timers it ended leave
  // the scheduler and the handler hears the failure.
  def lateReport(cs: List[(int, int)]): List[(int, int)] =
    if (lateFailurePending and handler > 0) cs.append((handler, FAILURE)) else cs

  // A subscription reaches the running actor (an ordinary message in a
  // missing state would fail it, as Pekko's `processEvent` does).
  action message = all {
    phase == RUNNING,
    phase' = phase,
    table' = table,
    registered' = if (lateFailurePending) Set() else registered,
    handler' = handler,
    heardBy' = heardBy,
    failedAtInitialize' = failedAtInitialize,
    initialized' = initialized,
    reason' = reason,
    hasLong' = hasLong,
    keptAtLong' = keptAtLong,
    initInPreStart' = initInPreStart,
    lateFailurePending' = false,
    calls' = lateReport(calls),
    transHandlers' = transHandlers,
    hasTimeout1' = hasTimeout1,
    currentState' = currentState,
    initTransHandlers' = initTransHandlers,
    initTimeoutArmed' = initTimeoutArmed,
    initState' = initState,
    observedInitHandlers' = observedInitHandlers,
    observedInitState' = observedInitState,
    stateTimerActive' = if (lateFailurePending) false else stateTimerActive,
    observedState' = observedState,
  }

  // A stop from outside: `postStop` runs `terminate` with `Shutdown`, which
  // ends the timers and calls the handler, and does nothing when a reason is
  // recorded, so the timers started after a failed `initialize()` stay.
  action stop = all {
    phase == RUNNING,
    phase' = STOPPED,
    table' = Set(),
    registered' = if (lateFailurePending or reason == NONE) Set() else registered,
    handler' = handler,
    heardBy' = heardBy,
    failedAtInitialize' = failedAtInitialize,
    initialized' = initialized,
    reason' = if (reason == NONE) SHUTDOWN else reason,
    hasLong' = hasLong,
    keptAtLong' = keptAtLong,
    initInPreStart' = initInPreStart,
    lateFailurePending' = false,
    calls' = if (lateFailurePending) lateReport(calls)
      else if (reason == NONE and handler > 0) calls.append((handler, SHUTDOWN))
      else calls,
    transHandlers' = transHandlers,
    hasTimeout1' = hasTimeout1,
    currentState' = currentState,
    initTransHandlers' = initTransHandlers,
    initTimeoutArmed' = initTimeoutArmed,
    initState' = initState,
    observedInitHandlers' = observedInitHandlers,
    observedInitState' = observedInitState,
    stateTimerActive' = if (lateFailurePending) false else stateTimerActive,
    observedState' = 0,
  }

  // Defects the replay must reject (the behaviour before #1209, #1426, and
  // the review of #1914).

  // The handler that hears a missing initial state is the one held when the
  // actor starts, not the one held at `initialize()`.
  action startBugLateHandler = all {
    phase == BUILDING,
    phase' = if (hasLong) FAILED else RUNNING,
    table' = table,
    registered' = if (hasLong) keptAtLong else table,
    handler' = handler,
    heardBy' = heardBy,
    failedAtInitialize' = failedAtInitialize,
    initialized' = (initialized or initInPreStart),
    reason' = if (initInPreStart and not(hasLong)) FAILURE else reason,
    hasLong' = hasLong,
    keptAtLong' = keptAtLong,
    initInPreStart' = initInPreStart,
    lateFailurePending' = (initInPreStart and not(hasLong)),
    calls' = if (failedAtInitialize and handler > 0) calls.append((handler, FAILURE)) else calls,
    transHandlers' = transHandlers,
    hasTimeout1' = hasTimeout1,
    currentState' = currentState,
    initTransHandlers' = initTransHandlers,
    initTimeoutArmed' = initTimeoutArmed,
    initState' = initState,
    observedInitHandlers' = if (not(hasLong) and initialized and not(failedAtInitialize)) initTransHandlers else 0,
    observedInitState' = if (not(hasLong) and initialized and not(failedAtInitialize) and initTransHandlers > 0) initState else 0,
    stateTimerActive' = if (not(hasLong) and initialized and not(failedAtInitialize)) initTimeoutArmed else false,
    observedState' = if (not(hasLong) and not(failedAtInitialize) and not(initInPreStart)) currentState else 0,
  }

  // A machine whose constructor did not call `initialize()` never reflects
  // its timers into the scheduler.
  action startBugNeedsInitialize = all {
    phase == BUILDING,
    phase' = if (hasLong) FAILED else RUNNING,
    table' = table,
    registered' = if (hasLong) keptAtLong else if (initialized) table else Set(),
    handler' = handler,
    heardBy' = heardBy,
    failedAtInitialize' = failedAtInitialize,
    initialized' = (initialized or initInPreStart),
    reason' = if (initInPreStart and not(hasLong)) FAILURE else reason,
    hasLong' = hasLong,
    keptAtLong' = keptAtLong,
    initInPreStart' = initInPreStart,
    lateFailurePending' = (initInPreStart and not(hasLong)),
    calls' = if (failedAtInitialize and heardBy > 0) calls.append((heardBy, FAILURE)) else calls,
    transHandlers' = transHandlers,
    hasTimeout1' = hasTimeout1,
    currentState' = currentState,
    initTransHandlers' = initTransHandlers,
    initTimeoutArmed' = initTimeoutArmed,
    initState' = initState,
    observedInitHandlers' = if (not(hasLong) and initialized and not(failedAtInitialize)) initTransHandlers else 0,
    observedInitState' = if (not(hasLong) and initialized and not(failedAtInitialize) and initTransHandlers > 0) initState else 0,
    stateTimerActive' = if (not(hasLong) and initialized and not(failedAtInitialize)) initTimeoutArmed else false,
    observedState' = if (not(hasLong) and not(failedAtInitialize) and not(initInPreStart)) currentState else 0,
  }

  // A missing initial state leaves the timers started before `initialize()`.
  action initMissingBugKeepsTimers = all {
    not(initialized),
    not(initInPreStart),
    currentState == 1,
    phase == BUILDING,
    not(hasLong),
    phase' = phase,
    table' = table,
    registered' = registered,
    handler' = handler,
    heardBy' = handler,
    failedAtInitialize' = true,
    initialized' = true,
    reason' = FAILURE,
    hasLong' = hasLong,
    keptAtLong' = keptAtLong,
    initInPreStart' = initInPreStart,
    lateFailurePending' = lateFailurePending,
    calls' = calls,
    transHandlers' = transHandlers,
    hasTimeout1' = hasTimeout1,
    currentState' = currentState,
    initTransHandlers' = initTransHandlers,
    initTimeoutArmed' = initTimeoutArmed,
    initState' = initState,
    observedInitHandlers' = observedInitHandlers,
    observedInitState' = observedInitState,
    stateTimerActive' = stateTimerActive,
    observedState' = observedState,
  }

  // A rejected start drops the timers started before it.
  action startBugLongDropsEarlier = all {
    phase == BUILDING,
    phase' = if (hasLong) FAILED else RUNNING,
    table' = table,
    registered' = if (hasLong) Set() else table,
    handler' = handler,
    heardBy' = heardBy,
    failedAtInitialize' = failedAtInitialize,
    initialized' = (initialized or initInPreStart),
    reason' = if (initInPreStart and not(hasLong)) FAILURE else reason,
    hasLong' = hasLong,
    keptAtLong' = keptAtLong,
    initInPreStart' = initInPreStart,
    lateFailurePending' = (initInPreStart and not(hasLong)),
    calls' = if (failedAtInitialize and heardBy > 0) calls.append((heardBy, FAILURE)) else calls,
    transHandlers' = transHandlers,
    hasTimeout1' = hasTimeout1,
    currentState' = currentState,
    initTransHandlers' = initTransHandlers,
    initTimeoutArmed' = initTimeoutArmed,
    initState' = initState,
    observedInitHandlers' = if (not(hasLong) and initialized and not(failedAtInitialize)) initTransHandlers else 0,
    observedInitState' = if (not(hasLong) and initialized and not(failedAtInitialize) and initTransHandlers > 0) initState else 0,
    stateTimerActive' = if (not(hasLong) and initialized and not(failedAtInitialize)) initTimeoutArmed else false,
    observedState' = if (not(hasLong) and not(failedAtInitialize) and not(initInPreStart)) currentState else 0,
  }

  // The stop after a failed `initialize()` ends the timers started after it.
  action stopBugEndsLaterTimers = all {
    phase == RUNNING,
    phase' = STOPPED,
    table' = Set(),
    registered' = Set(),
    handler' = handler,
    heardBy' = heardBy,
    failedAtInitialize' = failedAtInitialize,
    initialized' = initialized,
    reason' = if (reason == NONE) SHUTDOWN else reason,
    hasLong' = hasLong,
    keptAtLong' = keptAtLong,
    initInPreStart' = initInPreStart,
    lateFailurePending' = false,
    calls' = if (lateFailurePending) lateReport(calls)
      else if (reason == NONE and handler > 0) calls.append((handler, SHUTDOWN))
      else calls,
    transHandlers' = transHandlers,
    hasTimeout1' = hasTimeout1,
    currentState' = currentState,
    initTransHandlers' = initTransHandlers,
    initTimeoutArmed' = initTimeoutArmed,
    initState' = initState,
    observedInitHandlers' = observedInitHandlers,
    observedInitState' = observedInitState,
    stateTimerActive' = if (lateFailurePending) false else stateTimerActive,
    observedState' = 0,
  }

  // `initialize()` in `preStart` ends the timers but never calls the handler.
  action messageBugLateInitializeUnreported = all {
    phase == RUNNING,
    phase' = phase,
    table' = table,
    registered' = if (lateFailurePending) Set() else registered,
    handler' = handler,
    heardBy' = heardBy,
    failedAtInitialize' = failedAtInitialize,
    initialized' = initialized,
    reason' = reason,
    hasLong' = hasLong,
    keptAtLong' = keptAtLong,
    initInPreStart' = initInPreStart,
    lateFailurePending' = false,
    calls' = calls,
    transHandlers' = transHandlers,
    hasTimeout1' = hasTimeout1,
    currentState' = currentState,
    initTransHandlers' = initTransHandlers,
    initTimeoutArmed' = initTimeoutArmed,
    initState' = initState,
    observedInitHandlers' = observedInitHandlers,
    observedInitState' = observedInitState,
    stateTimerActive' = if (lateFailurePending) false else stateTimerActive,
    observedState' = observedState,
  }

  // Defects before #1688: transition handlers, state timeout, or `start_with`
  // registered after `initialize()` take effect on the initial transition.
  action startBugLateTransHandler = all {
    phase == BUILDING,
    phase' = if (hasLong) FAILED else RUNNING,
    table' = table,
    registered' = if (hasLong) keptAtLong else table,
    handler' = handler,
    heardBy' = heardBy,
    failedAtInitialize' = failedAtInitialize,
    initialized' = (initialized or initInPreStart),
    reason' = if (initInPreStart and not(hasLong)) FAILURE else reason,
    hasLong' = hasLong,
    keptAtLong' = keptAtLong,
    initInPreStart' = initInPreStart,
    lateFailurePending' = (initInPreStart and not(hasLong)),
    calls' = if (failedAtInitialize and heardBy > 0) calls.append((heardBy, FAILURE)) else calls,
    transHandlers' = transHandlers,
    hasTimeout1' = hasTimeout1,
    currentState' = currentState,
    initTransHandlers' = initTransHandlers,
    initTimeoutArmed' = initTimeoutArmed,
    initState' = initState,
    observedInitHandlers' = if (not(hasLong) and initialized and not(failedAtInitialize)) transHandlers else 0,
    observedInitState' = if (not(hasLong) and initialized and not(failedAtInitialize) and transHandlers > 0) initState else 0,
    stateTimerActive' = if (not(hasLong) and initialized and not(failedAtInitialize)) initTimeoutArmed else false,
    observedState' = if (not(hasLong) and not(failedAtInitialize) and not(initInPreStart)) currentState else 0,
  }

  action startBugLateStateTimeout = all {
    phase == BUILDING,
    phase' = if (hasLong) FAILED else RUNNING,
    table' = table,
    registered' = if (hasLong) keptAtLong else table,
    handler' = handler,
    heardBy' = heardBy,
    failedAtInitialize' = failedAtInitialize,
    initialized' = (initialized or initInPreStart),
    reason' = if (initInPreStart and not(hasLong)) FAILURE else reason,
    hasLong' = hasLong,
    keptAtLong' = keptAtLong,
    initInPreStart' = initInPreStart,
    lateFailurePending' = (initInPreStart and not(hasLong)),
    calls' = if (failedAtInitialize and heardBy > 0) calls.append((heardBy, FAILURE)) else calls,
    transHandlers' = transHandlers,
    hasTimeout1' = hasTimeout1,
    currentState' = currentState,
    initTransHandlers' = initTransHandlers,
    initTimeoutArmed' = initTimeoutArmed,
    initState' = initState,
    observedInitHandlers' = if (not(hasLong) and initialized and not(failedAtInitialize)) initTransHandlers else 0,
    observedInitState' = if (not(hasLong) and initialized and not(failedAtInitialize) and initTransHandlers > 0) initState else 0,
    stateTimerActive' = if (not(hasLong) and initialized and not(failedAtInitialize) and initState == 1) hasTimeout1 else false,
    observedState' = if (not(hasLong) and not(failedAtInitialize) and not(initInPreStart)) currentState else 0,
  }

  action startBugLateStartWith = all {
    phase == BUILDING,
    phase' = if (hasLong) FAILED else RUNNING,
    table' = table,
    registered' = if (hasLong) keptAtLong else table,
    handler' = handler,
    heardBy' = heardBy,
    failedAtInitialize' = failedAtInitialize,
    initialized' = (initialized or initInPreStart),
    reason' = if (initInPreStart and not(hasLong)) FAILURE else reason,
    hasLong' = hasLong,
    keptAtLong' = keptAtLong,
    initInPreStart' = initInPreStart,
    lateFailurePending' = (initInPreStart and not(hasLong)),
    calls' = if (failedAtInitialize and heardBy > 0) calls.append((heardBy, FAILURE)) else calls,
    transHandlers' = transHandlers,
    hasTimeout1' = hasTimeout1,
    currentState' = currentState,
    initTransHandlers' = initTransHandlers,
    initTimeoutArmed' = initTimeoutArmed,
    initState' = initState,
    observedInitHandlers' = if (not(hasLong) and initialized and not(failedAtInitialize)) initTransHandlers else 0,
    observedInitState' = if (not(hasLong) and initialized and not(failedAtInitialize) and initTransHandlers > 0) currentState else 0,
    stateTimerActive' = if (not(hasLong) and initialized and not(failedAtInitialize)) initTimeoutArmed else false,
    observedState' = if (not(hasLong) and not(failedAtInitialize) and not(initInPreStart)) currentState else 0,
  }

  action step = any {
    init,
    startT,
    startU,
    cancelT,
    register,
    addTransHandler,
    setStateTimeout,
    startWith2,
    startLong,
    initPresent,
    initMissing,
    initMissingInPreStart,
    start,
    message,
    stop,
  }

  // The handler is called at most once per actor.
  val atMostOneCall = calls.length() <= 1
  // A failure recorded at `initialize()` in the constructor is heard only by
  // the handler held then.
  val failureHeardByEarlyHandler = calls.indices().forall(i =>
    (calls[i]._2 == FAILURE and failedAtInitialize) implies (calls[i]._1 == heardBy and heardBy > 0))
  val preStartFailureReported =
    (initInPreStart and ((phase == RUNNING and not(lateFailurePending)) or phase == STOPPED))
      implies calls == (if (handler > 0) List((handler, FAILURE)) else List())
  // Nothing reaches the scheduler while the actor is built.
  val buildingRegistersNothing = phase == BUILDING implies registered == Set()
  val runningRegistersConstructorTimers =
    phase == RUNNING implies
      registered == (if (initInPreStart and not(lateFailurePending)) Set() else table)
  // A stop with no recorded reason ends every timer.
  val stopWithoutFailureEndsTimers = (phase == STOPPED and not(failedAtInitialize)) implies registered == Set()
  // A failed start registered only timers the constructor started before
  // the rejected start.
  val failedStartKeepsEarlierTimers = phase == FAILED implies registered == keptAtLong
  // Initial transition uses only the transition handlers, state timeout, and
  // initial state captured at `initialize()`, ignoring later registrations.
  val initialTransitionUsesSnapshot =
    (phase != BUILDING and initialized and not(failedAtInitialize) and not(initInPreStart) and not(hasLong))
      implies (observedInitHandlers == initTransHandlers
        and (initTransHandlers > 0 implies observedInitState == initState)
        and stateTimerActive == initTimeoutArmed)

  val invariant = atMostOneCall
    and failureHeardByEarlyHandler
    and preStartFailureReported
    and buildingRegistersNothing
    and runningRegistersConstructorTimers
    and stopWithoutFailureEndsTimers
    and failedStartKeepsEarlierTimers
    and initialTransitionUsesSnapshot

  run lateHandlerIsNotCalledTest =
    init.then(initMissing).then(register).then(start).then(stop)
      .expect(calls == List())

  run earlyHandlerHearsTheFailureTest =
    init.then(register).then(initMissing).then(register).then(start).then(stop)
      .expect(calls == List((1, FAILURE)))

  run timersWithoutInitializeTest =
    init.then(startT).then(start)
      .expect(registered == Set("T"))

  run timersAfterAFailedInitializeStandTest =
    init.then(startT).then(initMissing).then(startU).then(start)
      .expect(registered == Set("U"))

  run stopAfterAFailedInitializeKeepsLaterTimersTest =
    init.then(initMissing).then(startU).then(start).then(stop)
      .expect(phase == STOPPED and registered == Set("U"))

  run longStartKeepsEarlierTimersTest =
    init.then(startT).then(startLong).then(start)
      .expect(phase == FAILED and registered == Set("T") and calls == List())

  run failedInitializeBeforeLongStartIsHeardTest =
    init.then(register).then(initMissing).then(startU).then(startLong).then(start)
      .expect(phase == FAILED and registered == Set("U") and calls == List((1, FAILURE)))

  run initializeInPreStartIsReportedTest =
    init.then(register).then(startT).then(initMissingInPreStart).then(start)
      .expect(registered == Set("T") and calls == List())
      .then(message)
      .expect(registered == Set() and calls == List((1, FAILURE)))

  run lateTransHandlerIsNotCalledTest =
    init.then(initPresent).then(addTransHandler).then(start)
      .expect(observedInitHandlers == 1 and observedInitState == 1)

  run lateStateTimeoutIsNotArmedTest =
    init.then(initPresent).then(setStateTimeout).then(start)
      .expect(not(stateTimerActive) and observedInitState == 1)

  run lateStartWithKeepsInitialStateTest =
    init.then(initPresent).then(startWith2).then(start)
      .expect(observedInitState == 1 and observedState == 2 and observedInitHandlers == 1)

  run bugLateHandlerTest =
    init.then(initMissing).then(register).then(startBugLateHandler)
      .expect(calls == List((1, FAILURE)) and not(failureHeardByEarlyHandler))

  run bugNeedsInitializeTest =
    init.then(startT).then(startBugNeedsInitialize)
      .expect(registered == Set() and not(runningRegistersConstructorTimers))

  run bugKeepsTimersTest =
    init.then(startT).then(initMissingBugKeepsTimers).then(start)
      .expect(registered == Set("T"))

  run bugLongDropsEarlierTest =
    init.then(startT).then(startLong).then(startBugLongDropsEarlier)
      .expect(registered == Set() and not(failedStartKeepsEarlierTimers))

  run bugStopEndsLaterTimersTest =
    init.then(initMissing).then(startU).then(start).then(stopBugEndsLaterTimers)
      .expect(registered == Set())

  run bugLateInitializeUnreportedTest =
    init.then(register).then(initMissingInPreStart).then(start).then(messageBugLateInitializeUnreported)
      .expect(calls == List() and not(preStartFailureReported))

  run bugLateTransHandlerTest =
    init.then(initPresent).then(addTransHandler).then(startBugLateTransHandler)
      .expect(observedInitHandlers == 2 and not(initialTransitionUsesSnapshot))

  run bugLateStateTimeoutTest =
    init.then(initPresent).then(setStateTimeout).then(startBugLateStateTimeout)
      .expect(stateTimerActive and not(initialTransitionUsesSnapshot))

  run bugLateStartWithTest =
    init.then(initPresent).then(startWith2).then(startBugLateStartWith)
      .expect(observedInitState == 2 and not(initialTransitionUsesSnapshot))
}
