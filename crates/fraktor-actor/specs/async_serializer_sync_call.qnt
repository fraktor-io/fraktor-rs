// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// Pekko v2.0.0: serialization/AsyncSerializer.scala:52-70 and
// AsyncSerializeSpec.scala:124-140. A synchronous call of an async serializer
// logs one warning, calls the async operation, and waits for its future with
// Await.result(..., Duration.Inf), so the call ends with the future's value or
// failure. canWait is whether the build can block the caller (the kernel's
// blocking-api feature). Without it the call polls the future once and fails
// with IllegalState while it is pending, dropping the future: a Rust-specific
// path the original lacks (docs/pekko-differences/1759-async-serializer-no-blocking-wait.yaml).
module async_serializer_sync_call {
  type Op = NoOp | ToBinary | FromBinary
  type Fut = NoFuture | Pending | Completed | Failed
  type Outcome = Idle | Waiting | Returned | Raised | NotCompleted
  type State = {
    canWait: bool,
    op: Op,
    future: Fut,
    outcome: Outcome,
    warnings: int,
    calls: int,
    parked: bool,
    dropped: bool
  }

  var state: State

  action initWith(wait: bool): bool = state' = {
    canWait: wait, op: NoOp, future: NoFuture, outcome: Idle,
    warnings: 0, calls: 0, parked: false, dropped: false
  }

  action init = {
    nondet wait = Set(true, false).oneOf()
    initWith(wait)
  }

  // The warning comes first, then the async operation creates the future.
  action callSync(op: Op, initial: Fut): bool = all {
    state.outcome != Waiting,
    state' = { ...state,
      op: op, future: initial, outcome: Waiting,
      warnings: state.warnings + 1, calls: state.calls + 1,
      parked: false, dropped: false
    }
  }

  action pollOnce = all {
    state.outcome == Waiting,
    not(state.parked),
    state' = { ...state,
      outcome:
        if (state.future == Completed) Returned
        else if (state.future == Failed) Raised
        else if (state.canWait) Waiting
        else NotCompleted,
      parked: state.future == Pending and state.canWait,
      dropped: state.future == Pending and not(state.canWait)
    }
  }

  // The future completes while its caller waits between polls.
  action complete(ok: bool): bool = all {
    state.parked,
    state.future == Pending,
    state' = { ...state, future: if (ok) Completed else Failed }
  }

  // The blocked caller wakes and returns what the future completed with.
  action unblock = all {
    state.parked,
    state.future != Pending,
    state' = { ...state,
      parked: false,
      outcome: if (state.future == Completed) Returned else Raised
    }
  }

  action idle = state' = state

  action step = any {
    nondet op = Set(ToBinary, FromBinary).oneOf()
    nondet initial = Set(Pending, Completed, Failed).oneOf()
    callSync(op, initial),
    pollOnce,
    nondet ok = Set(true, false).oneOf()
    complete(ok),
    unblock,
    idle
  }

  val oneWarningPerCall = state.warnings == state.calls
  val noFabricatedValue =
    (state.outcome == Returned implies state.future == Completed) and
    (state.outcome == Raised implies state.future == Failed)
  val waitingBuildNeverGivesUp = state.canWait implies state.outcome != NotCompleted
  val noWaitBuildNeverParks = not(state.canWait) implies not(state.parked)
  val droppedFutureStaysUnfinished =
    state.dropped implies (state.future == Pending and state.outcome == NotCompleted)
  val invariant = all {
    oneWarningPerCall, noFabricatedValue, waitingBuildNeverGivesUp,
    noWaitBuildNeverParks, droppedFutureStaysUnfinished
  }

  run waitReadyTest = initWith(true).then(callSync(ToBinary, Completed)).then(pollOnce)
    .expect(state.outcome == Returned and state.warnings == 1 and invariant)

  run waitPendingTest = initWith(true).then(callSync(ToBinary, Pending)).then(pollOnce)
    .then(complete(true)).then(unblock)
    .expect(state.outcome == Returned and not(state.parked) and invariant)

  run waitFailureTest = initWith(true).then(callSync(FromBinary, Pending)).then(pollOnce)
    .then(complete(false)).then(unblock)
    .expect(state.outcome == Raised and invariant)

  run roundTripTest = initWith(true).then(callSync(ToBinary, Completed)).then(pollOnce)
    .then(callSync(FromBinary, Completed)).then(pollOnce)
    .expect(state.outcome == Returned and state.warnings == 2 and invariant)

  run noWaitReadyTest = initWith(false).then(callSync(ToBinary, Completed)).then(pollOnce)
    .expect(state.outcome == Returned and invariant)

  run noWaitPendingTest = initWith(false).then(callSync(FromBinary, Pending)).then(pollOnce)
    .then(callSync(ToBinary, Failed)).then(pollOnce)
    .expect(state.outcome == Raised and state.warnings == 2 and invariant)
}
