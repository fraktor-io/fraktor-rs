// spec-kind: interface
// FSM termination handler (crates/fraktor-actor-kernel/src/kernel/actor/fsm/fsm_value.rs,
// make_transition.rs `terminate`).
//
// The model of Pekko v2.0.0's `FSM.onTermination` contract that #302 ports
// (FSM.scala 679-680, 874-899, 924-946). `terminate` works only while no stop
// reason is recorded: it records the reason, puts the stopping state and data
// in place, and hands them to the handler. A transition that takes place, a
// `stay` included, clears the reason, so the next stop calls the handler
// again. A `goto` into a state with no state function records a failure and
// keeps the actor running; every other stop ends the actor, and `postStop`
// runs `terminate` with `Shutdown`, which does nothing when a reason is
// already recorded.
//
// Reasons: 0 none, 1 Normal, 2 Shutdown, 3 Failure. The machine has the
// states 1 and 2 and a counter as its data. A stopped actor shows the state
// and data -1, as a replay cannot ask it for them.
module fsm_termination {
  var state: int
  var data: int
  var reason: int
  var alive: bool
  // Each handler call, as (reason, state, data).
  var calls: List[(int, int, int)]
  // The requested stopping (reason, state, data) for the active recorded reason.
  var lastStopArg: (int, int, int)
  // Handler calls since the reason was last cleared.
  var sinceClear: int

  pure val NONE = 0
  pure val NORMAL = 1
  pure val SHUTDOWN = 2
  pure val FAILURE = 3
  // The data `stopWithData` names.
  pure val STOP_DATA = 7

  action init = all {
    state' = 1,
    data' = 0,
    reason' = NONE,
    alive' = true,
    calls' = List(),
    lastStopArg' = (NONE, -1, -1),
    sinceClear' = 0,
  }

  // Pekko's `terminate(nextState)` with the stopping state `(s, d)`.
  action terminate(r: int, s: int, d: int, keepsRunning: bool): bool = all {
    if (reason == NONE) all {
      reason' = r,
      calls' = calls.append((r, s, d)),
      lastStopArg' = (r, s, d),
      sinceClear' = sinceClear + 1,
      state' = if (keepsRunning) s else -1,
      data' = if (keepsRunning) d else -1,
    } else all {
      reason' = reason,
      calls' = calls,
      lastStopArg' = lastStopArg,
      sinceClear' = sinceClear,
      state' = if (keepsRunning) state else -1,
      data' = if (keepsRunning) data else -1,
    },
    alive' = keepsRunning,
  }

  // A state function's `stop()`, then `context.stop` and a `postStop` that
  // finds the reason recorded.
  action stopFromState = all { alive, terminate(NORMAL, state, data, false) }

  // `stop(Failure(cause), STOP_DATA)`: the handler sees the new data.
  action stopWithData = all { alive, terminate(FAILURE, state, STOP_DATA, false) }

  // `stop(Shutdown)`: the handler hears the reason the state function names.
  action stopWithReason = all { alive, terminate(SHUTDOWN, state, data, false) }
  // A stop from outside reaches `postStop` with `Shutdown`.
  action stopExternally = all { alive, terminate(SHUTDOWN, state, data, false) }

  // `goto` into a state with no state function: `makeTransition` records the
  // failure through `terminate` and the actor keeps its state and data.
  action gotoMissing = all { alive, terminate(FAILURE, state, data, true) }

  // A transition that takes place clears the reason.
  action tick = all {
    alive,
    state' = 3 - state,
    data' = data,
    reason' = NONE,
    alive' = true,
    calls' = calls,
    lastStopArg' = (NONE, -1, -1),
    sinceClear' = 0,
  }

  // `stay().using(data + 1)` is a transition too.
  action bump = all {
    alive,
    state' = state,
    data' = (data + 1) % 3,
    reason' = NONE,
    alive' = true,
    calls' = calls,
    lastStopArg' = (NONE, -1, -1),
    sinceClear' = 0,
  }

  // Defects the replay must reject.

  // `terminate` calls the handler while a reason is recorded.
  action stopExternallyBugIgnoresGuard = all {
    alive,
    reason' = if (reason == NONE) SHUTDOWN else reason,
    calls' = calls.append((SHUTDOWN, state, data)),
    lastStopArg' = if (reason == NONE) (SHUTDOWN, state, data) else lastStopArg,
    sinceClear' = sinceClear + 1,
    state' = -1,
    data' = -1,
    alive' = false,
  }

  // The handler runs before the stopping data is put in place.
  action stopWithDataBugOldData = all {
    alive,
    if (reason == NONE) all {
      reason' = FAILURE,
      calls' = calls.append((FAILURE, state, data)),
      lastStopArg' = (FAILURE, state, STOP_DATA),
      sinceClear' = sinceClear + 1,
    } else all {
      reason' = reason,
      calls' = calls,
      lastStopArg' = lastStopArg,
      sinceClear' = sinceClear,
    },
    state' = -1,
    data' = -1,
    alive' = false,
  }

  // The handler hears `Normal` in place of the reason `stop(reason)` names.
  action stopWithReasonBugHandsNormal = all {
    alive,
    if (reason == NONE) all {
      reason' = SHUTDOWN,
      calls' = calls.append((NORMAL, state, data)),
      lastStopArg' = (SHUTDOWN, state, data),
      sinceClear' = sinceClear + 1,
    } else all {
      reason' = reason,
      calls' = calls,
      lastStopArg' = lastStopArg,
      sinceClear' = sinceClear,
    },
    state' = -1,
    data' = -1,
    alive' = false,
  }

  // A `stay` leaves the reason recorded.
  action bumpBugKeepsReason = all {
    alive,
    state' = state,
    data' = (data + 1) % 3,
    reason' = reason,
    alive' = true,
    calls' = calls,
    lastStopArg' = lastStopArg,
    sinceClear' = sinceClear,
  }

  action step = any {
    init,
    stopFromState,
    stopWithData,
    stopWithReason,
    stopExternally,
    gotoMissing,
    tick,
    bump,
  }

  // The handler runs at most once per recorded reason.
  val oncePerReason = sinceClear <= 1
  // A recorded reason was handed to the handler with the state and data the
  // running machine keeps.
  val handlerSawKeptState = (alive and reason != NONE) implies
    (calls.length() > 0 and calls[calls.length() - 1] == (reason, state, data))
  // Every recorded stop reason was handed to the handler with its stopping
  // `(reason, state, data)` (including `stop(Failure(cause), newData)`).
  val handlerSawStoppingArgs = (reason != NONE) implies
    (calls.length() > 0 and calls[calls.length() - 1] == lastStopArg)
  // Every stopped machine called its handler.
  val stoppedCalledHandler = not(alive) implies calls.length() > 0
  // A stopped machine shows no state.
  val stoppedShowsNothing = not(alive) implies (state == -1 and data == -1)

  val invariant = oncePerReason
    and handlerSawKeptState
    and handlerSawStoppingArgs
    and stoppedCalledHandler
    and stoppedShowsNothing

  run stopFromStateTest =
    init
      .then(bump)
      .then(stopFromState)
      .expect(calls == List((NORMAL, 1, 1)) and not(alive))

  run stopWithDataTest =
    init
      .then(stopWithData)
      .expect(calls == List((FAILURE, 1, STOP_DATA)))

  run stopWithReasonTest =
    init
      .then(tick)
      .then(stopWithReason)
      .expect(calls == List((SHUTDOWN, 2, 0)) and not(alive))

  run missingStateKeepsReasonTest =
    init
      .then(gotoMissing)
      .expect(alive and calls == List((FAILURE, 1, 0)))
      .then(stopExternally)
      .expect(not(alive) and calls == List((FAILURE, 1, 0)))

  run stayRearmsTest =
    init
      .then(gotoMissing)
      .then(bump)
      .then(stopExternally)
      .expect(calls == List((FAILURE, 1, 0), (SHUTDOWN, 1, 1)))

  run bugIgnoresGuardTest =
    init
      .then(gotoMissing)
      .then(stopExternallyBugIgnoresGuard)
      .expect(not(oncePerReason) and not(invariant))

  run bugOldDataTest =
    init
      .then(stopWithDataBugOldData)
      .expect(calls == List((FAILURE, 1, 0)) and not(handlerSawStoppingArgs) and not(invariant))

  run bugHandsNormalTest =
    init
      .then(stopWithReasonBugHandsNormal)
      .expect(calls == List((NORMAL, 1, 0)) and not(handlerSawStoppingArgs) and not(invariant))

  run bugKeepsReasonTest =
    init
      .then(gotoMissing)
      .then(bumpBugKeepsReason)
      .expect(not(handlerSawKeptState) and not(invariant))
      .then(stopExternally)
      .expect(calls == List((FAILURE, 1, 0)))
}
