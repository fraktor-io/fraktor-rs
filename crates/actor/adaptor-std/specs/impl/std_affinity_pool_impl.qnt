// SPDX-License-Identifier: Apache-2.0
// spec-kind: impl
// Internal model and `quint-connect` replay driver for `AffinityPoolExecutor`
// (`crates/actor/adaptor-std/src/affinity_pool/affinity_pool_executor.rs`),
// tied to `std_affinity_pool_contract` (#2695).
//
// Uses flat scalar worker fields (`w0`, `w1`) with `QUEUE_CAP = 1` (zero `Map`
// and zero `List` in state) so Apalache verifies `max_steps = 4` quickly while
// covering bounded-queue overflow (reachable in 3 steps), affinity routing,
// graceful shutdown draining, panic replacement in `Running`, and abrupt exit
// during `ShuttingDown` (`AffinityPool.scala:192-197`).
//
// Broken modes (negative controls):
//   AcceptAfterShutdown       : accepts tasks even after `shutdown()`
//   AcceptOverflow            : accepts tasks even when the worker's bounded queue is full
//   BreakAffinity             : routes a key to the opposite worker queue
//   DropOnShutdown            : drops queued tasks on `shutdown()` instead of draining
//   AbandonOnPanic            : does not replace a worker that panics while Running
//   TerminateOnAbruptShutdown : transitions to Terminated on abrupt last-worker exit during ShuttingDown
module std_affinity_pool_impl {
  import std_affinity_pool_rules as contract from "../interface/std_affinity_pool_contract"

  type Mode =
    | Fixed
    | AcceptAfterShutdown
    | AcceptOverflow
    | BreakAffinity
    | DropOnShutdown
    | AbandonOnPanic
    | TerminateOnAbruptShutdown

  type Worker = {
    running: int,     // task id currently held by worker, or 0 if idle
    queuedLen: int,   // number of tasks waiting in this worker's bounded queue
    queuedTask: int,  // head task id waiting in queue, or 0 if empty
    live: bool,       // whether worker thread is alive
    replaced: bool,   // whether a replacement thread has taken over this slot
    renewed: bool,    // observed: true once a task has actually run on the replacement thread
  }

  type State = {
    mode: Mode,
    poolState: contract::PoolState,
    w0: Worker,
    w1: Worker,
    nextTask: int,
    completed: int,
    rejected: int,
  }

  pure def emptyWorker: Worker = {
    running: 0,
    queuedLen: 0,
    queuedTask: 0,
    live: true,
    replaced: false,
    renewed: false,
  }

  pure def initialState(mode: Mode): State = {
    mode: mode,
    poolState: contract::Running,
    w0: emptyWorker,
    w1: emptyWorker,
    nextTask: 1,
    completed: 0,
    rejected: 0,
  }

  pure def targetSlot(mode: Mode, key: int): int =
    if (mode == BreakAffinity) 1 - key
    else key

  pure def getWorker(st: State, slot: int): Worker =
    if (slot == 0) st.w0 else st.w1

  pure def setWorker(st: State, slot: int, w: Worker): State =
    if (slot == 0) { ...st, w0: w } else { ...st, w1: w }

  pure def liveCountOf(w0: Worker, w1: Worker): int =
    (if (w0.live) 1 else 0) + (if (w1.live) 1 else 0)

  pure def popQueue(w: Worker): Worker =
    if (w.queuedLen > 0)
      {
        ...w,
        running: w.queuedTask,
        queuedLen: w.queuedLen - 1,
        queuedTask: 0,
        renewed: w.renewed or w.replaced,
      }
    else
      { ...w, running: 0 }

  pure def settleWorker(st: State, slot: int): State = {
    val w = getWorker(st, slot)
    if (not(w.live))
      st
    else if (w.running == 0 and w.queuedLen > 0)
      setWorker(st, slot, popQueue(w))
    else if (st.poolState == contract::ShuttingDown and w.running == 0 and w.queuedLen == 0)
      val nextSt = setWorker(st, slot, { ...w, live: false })
      val nextPs = contract::nextPoolStateOnExit(st.poolState, liveCountOf(nextSt.w0, nextSt.w1), false)
      { ...nextSt, poolState: nextPs }
    else
      st
  }

  pure def settle(st: State): State =
    settleWorker(settleWorker(st, 0), 1)

  pure def submitKey(st: State, key: int): State = {
    val slot = targetSlot(st.mode, key)
    val w = getWorker(st, slot)
    val ok =
      if (st.mode == Fixed)
        contract::acceptsTask(st.poolState, w.queuedLen, contract::QUEUE_CAP)
      else
        (st.mode == AcceptAfterShutdown or st.poolState == contract::Running)
        and (st.mode == AcceptOverflow or w.queuedLen < contract::QUEUE_CAP)
    if (not(ok))
      { ...st, rejected: st.rejected + 1 }
    else
      val id = st.nextTask
      val updatedW =
        if (w.live and w.running == 0 and w.queuedLen == 0)
          { ...w, running: id, renewed: w.renewed or w.replaced }
        else
          { ...w, queuedLen: w.queuedLen + 1, queuedTask: if (w.queuedLen == 0) id else w.queuedTask }
      setWorker({ ...st, nextTask: id + 1 }, slot, updatedW)
  }

  pure def finishWorker(st: State, slot: int): State = {
    val w = getWorker(st, slot)
    val cleared = { ...w, running: 0 }
    settleWorker(setWorker({ ...st, completed: st.completed + 1 }, slot, cleared), slot)
  }

  pure def panicWorker(st: State, slot: int): State = {
    val w = getWorker(st, slot)
    if (st.poolState != contract::Running or st.mode == AbandonOnPanic)
      val dead = { ...w, running: 0, live: false }
      val nextSt = setWorker(st, slot, dead)
      val remaining = liveCountOf(nextSt.w0, nextSt.w1)
      val nextPs =
        if (st.mode == TerminateOnAbruptShutdown and st.poolState != contract::Running and remaining == 0)
          contract::Terminated
        else
          contract::nextPoolStateOnExit(st.poolState, remaining, true)
      { ...nextSt, poolState: nextPs }
    else
      val replaced = { ...w, running: 0, live: true, replaced: true }
      settleWorker(setWorker(st, slot, replaced), slot)
  }

  pure def shutdownPool(st: State): State = {
    val dropped =
      if (st.mode == DropOnShutdown)
        {
          ...st,
          w0: { ...st.w0, queuedLen: 0, queuedTask: 0 },
          w1: { ...st.w1, queuedLen: 0, queuedTask: 0 },
        }
      else
        st
    val nextPs = if (st.poolState == contract::Running) contract::ShuttingDown else st.poolState
    settle({ ...dropped, poolState: nextPs })
  }

  /// Unmasked contract check over `st` (without `st.mode != Fixed` exemption),
  /// used to prove in `quint test` that mutated models violate the contract.
  pure def rawContractHolds(st: State): bool = {
    val withinCap =
      st.w0.queuedLen <= contract::QUEUE_CAP
      and st.w1.queuedLen <= contract::QUEUE_CAP
    val drained =
      st.poolState == contract::Terminated implies (
        not(st.w0.live)
        and not(st.w1.live)
        and st.w0.running == 0
        and st.w1.running == 0
      )
    contract::contractHolds(contract::observe(contract::fresh, withinCap, drained))
  }

  pure def observeState(c: contract::Contract, st: State): contract::Contract = {
    val withinCap =
      st.mode != Fixed or (
        st.w0.queuedLen <= contract::QUEUE_CAP
        and st.w1.queuedLen <= contract::QUEUE_CAP
      )
    val drained =
      st.mode != Fixed or (
        st.poolState == contract::Terminated implies (
          not(st.w0.live)
          and not(st.w1.live)
          and st.w0.running == 0
          and st.w1.running == 0
        )
      )
    contract::observe(c, withinCap, drained)
  }

  var state: State
  var seen: contract::Contract

  action initWith(mode: Mode): bool = all {
    state' = initialState(mode),
    seen' = contract::fresh,
  }

  action init = initWith(Fixed)
  action startAcceptAfterShutdown = initWith(AcceptAfterShutdown)
  action startAcceptOverflow = initWith(AcceptOverflow)
  action startBreakAffinity = initWith(BreakAffinity)
  action startDropOnShutdown = initWith(DropOnShutdown)
  action startAbandonOnPanic = initWith(AbandonOnPanic)
  action startTerminateOnAbruptShutdown = initWith(TerminateOnAbruptShutdown)

  action transition(nextState: State): bool = all {
    state' = nextState,
    seen' = observeState(seen, nextState),
  }

  action submit0 = all {
    state.nextTask <= 8,
    transition(submitKey(state, 0)),
  }

  action submit1 = all {
    state.nextTask <= 8,
    transition(submitKey(state, 1)),
  }

  action finish0 = all {
    state.w0.running != 0,
    transition(finishWorker(state, 0)),
  }

  action finish1 = all {
    state.w1.running != 0,
    transition(finishWorker(state, 1)),
  }

  action panic0 = all {
    state.w0.running != 0,
    transition(panicWorker(state, 0)),
  }

  action panic1 = all {
    state.w1.running != 0,
    transition(panicWorker(state, 1)),
  }

  action shutdown = all {
    state.poolState == contract::Running,
    transition(shutdownPool(state)),
  }

  action step = any {
    submit0,
    submit1,
    finish0,
    finish1,
    panic0,
    panic1,
    shutdown,
  }

  invariant contractKept = contract::contractHolds(seen)

  val invariant: bool = contractKept

  run contractAcceptsOnlyWhileRunningAndBelowCapTest = all {
    contract::acceptsTask(contract::Running, 0, contract::QUEUE_CAP),
    not(contract::acceptsTask(contract::Running, 1, contract::QUEUE_CAP)),
    not(contract::acceptsTask(contract::ShuttingDown, 0, contract::QUEUE_CAP)),
    not(contract::acceptsTask(contract::ShutDown, 0, contract::QUEUE_CAP)),
    not(contract::acceptsTask(contract::Terminated, 0, contract::QUEUE_CAP)),
  }

  run contractShutdownDrainsThenTerminatesTest = all {
    contract::workerDrains(contract::ShuttingDown, 1),
    not(contract::workerDrains(contract::ShuttingDown, 0)),
    not(contract::workerDrains(contract::ShutDown, 1)),
    contract::nextPoolStateOnExit(contract::ShuttingDown, 1, false) == contract::ShuttingDown,
    contract::nextPoolStateOnExit(contract::ShuttingDown, 0, false) == contract::Terminated,
    contract::nextPoolStateOnExit(contract::Running, 1, true) == contract::Running,
    contract::nextPoolStateOnExit(contract::ShuttingDown, 0, true) == contract::ShuttingDown,
    contract::isShutdownState(contract::ShutDown),
    contract::isShutdownState(contract::Terminated),
    not(contract::isShutdownState(contract::Running)),
    not(contract::isShutdownState(contract::ShuttingDown)),
  }

  run overflowRejectsAndDrainsTest =
    init
      .then(submit0)
      .then(submit0)
      .then(submit0)
      .expect(state.w0.running == 1 and state.w0.queuedLen == 1 and state.rejected == 1 and invariant)
      .then(shutdown)
      .then(submit0)
      .expect(state.rejected == 2 and state.poolState == contract::ShuttingDown and invariant)
      .then(finish0)
      .then(finish0)
      .expect(state.poolState == contract::Terminated and state.completed == 2 and invariant)

  run panicReplacesWorkerAndDrainsTest =
    init
      .then(submit0)
      .then(submit0)
      .then(panic0)
      .expect(state.w0.renewed and state.w0.running == 2 and invariant)
      .then(finish0)
      .then(shutdown)
      .expect(state.poolState == contract::Terminated and state.completed == 1 and invariant)

  run panicDuringShutdownStaysShuttingDownTest =
    init
      .then(submit0)
      .then(shutdown)
      .then(panic0)
      .expect(not(state.w0.live) and not(state.w0.renewed) and state.poolState == contract::ShuttingDown and invariant)

  run overflowMutantViolatesRawContractTest =
    startAcceptOverflow
      .then(submit0)
      .then(submit0)
      .then(submit0)
      .expect(state.w0.queuedLen == 2 and not(rawContractHolds(state)))
}
