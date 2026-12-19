// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// #737. The boundary doubles as an exit probe and returns to the driver.
// For the waiting-hook case, the hook's completion is queued behind the
// failing delivery, so a drive that resumes shutdown can complete it.
module fatal_delivery_contexts {
  type Context = ReusedPermit | OtherSystem | DuringTerminate | Reserved | WaitingForHook | NoStd
  type Observed = {
    panicReturned: bool,
    exits: int,
    callbacks: int,
    completed: bool,
    nestedExits: int,
    nestedCompleted: bool,
  }

  var context: Context
  var exitOn: bool
  var observed: Observed

  action start(where: Context, on: bool): bool = all {
    context' = where,
    exitOn' = on,
    observed' = {
      panicReturned: false, exits: 0, callbacks: 0, completed: false, nestedExits: 0, nestedCompleted: false,
    },
  }

  action init = {
    nondet where = Set(ReusedPermit, OtherSystem, DuringTerminate, Reserved, WaitingForHook, NoStd).oneOf()
    nondet on = Set(false, true).oneOf()
    start(where, on)
  }

  action deliver(handled: bool): bool = all {
    not(observed.panicReturned),
    context' = context,
    exitOn' = exitOn,
    observed' = {
      panicReturned: true,
      exits: if (handled and exitOn) 1 else 0,
      callbacks: if (handled) 1 else 0,
      completed: handled,
      nestedExits: if (handled and exitOn and (context == ReusedPermit or context == OtherSystem)) 1 else 0,
      nestedCompleted: handled and context == OtherSystem,
    },
  }

  action step = deliver(context != NoStd)
  action oldStep = deliver(false)

  // Observe the effects before the outer driver returns. The nested caller
  // in the same system still holds its own actor's cell at its catch site.
  val immediate = observed.panicReturned implies all {
    observed.exits == (if (exitOn) 1 else 0),
    observed.completed,
    observed.callbacks == 1,
    observed.nestedExits == (if (exitOn and (context == ReusedPermit or context == OtherSystem)) 1 else 0),
    observed.nestedCompleted iff context == OtherSystem,
  }

  val invariant = if (context == NoStd) not(observed.completed) and observed.exits == 0 else immediate

  run reusedPermitOnTest = start(ReusedPermit, true).then(step).expect(immediate)
  run reusedPermitOffTest = start(ReusedPermit, false).then(step).expect(immediate)
  run otherSystemOnTest = start(OtherSystem, true).then(step).expect(immediate)
  run otherSystemOffTest = start(OtherSystem, false).then(step).expect(immediate)
  run duringTerminateOnTest = start(DuringTerminate, true).then(step).expect(immediate)
  run duringTerminateOffTest = start(DuringTerminate, false).then(step).expect(immediate)
  run reservedOnTest = start(Reserved, true).then(step).expect(immediate)
  run reservedOffTest = start(Reserved, false).then(step).expect(immediate)
  run waitingForHookOnTest = start(WaitingForHook, true).then(step).expect(immediate)
  run waitingForHookOffTest = start(WaitingForHook, false).then(step).expect(immediate)
  run noStdOnTest = start(NoStd, true).then(step).expect(not(immediate) and invariant)
  run noStdOffTest = start(NoStd, false).then(step).expect(not(immediate) and invariant)
}
