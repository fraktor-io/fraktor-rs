// SPDX-License-Identifier: Apache-2.0
// spec-kind: impl
// Internal model (`std_affinity_pool_impl`) and `quint-connect` replay driver
// (`std_affinity_pool_replay`) for `AffinityPoolExecutor`
// (`crates/actor/adaptor-std/src/affinity_pool/affinity_pool_executor.rs`),
// tied to `std_affinity_pool_contract` (#2695).
//
// Broken modes (negative controls in `std_affinity_pool_replay`):
//   AcceptAfterShutdown : accepts tasks even after `shutdown()`
//   AcceptOverflow      : accepts tasks even when the worker's bounded queue is full
//   BreakAffinity       : routes a key to the opposite worker queue
//   DropOnShutdown      : drops queued tasks on `shutdown()` instead of draining
//   AbandonOnPanic      : does not replace a worker that panics while Running
module std_affinity_pool_impl {
  import std_affinity_pool_rules as contract from "../interface/std_affinity_pool_contract"

  type Mode =
    | Fixed
    | AcceptAfterShutdown
    | AcceptOverflow
    | BreakAffinity
    | DropOnShutdown
    | AbandonOnPanic

  type Worker = {
    running: int,      // task id currently held by worker, or 0 if idle
    queue: List[int],  // bounded FIFO queue of waiting task ids
    live: bool,        // whether worker thread is alive
    replaced: bool,    // whether a replacement thread has taken over this slot
    renewed: bool,     // observed: true once a task has actually run on the replacement thread
  }

  type State = {
    mode: Mode,
    poolState: contract::PoolState,
    workers: int -> Worker,
    nextTask: int,
    completed: int,
    rejected: int,
  }

  pure def isRunning(ps: contract::PoolState): bool =
    ps == contract::Running

  pure def emptyWorker: Worker = {
    running: 0,
    queue: [],
    live: true,
    replaced: false,
    renewed: false,
  }

  pure def initialState(mode: Mode): State = {
    mode: mode,
    poolState: contract::Running,
    workers: Map(0 -> emptyWorker, 1 -> emptyWorker),
    nextTask: 1,
    completed: 0,
    rejected: 0,
  }

  pure def targetSlot(mode: Mode, key: int): int =
    if (mode == BreakAffinity) (key + 1) % contract::NUM_WORKERS
    else key % contract::NUM_WORKERS

  pure def popQueue(w: Worker): Worker =
    if (w.queue.length() > 0)
      { ...w, running: w.queue[0], queue: w.queue.tail(), renewed: w.renewed or w.replaced }
    else
      { ...w, running: 0 }

  pure def settleWorker(st: State, slot: int): State = {
    val w = st.workers.get(slot)
    if (not(w.live))
      st
    else if (w.running == 0 and w.queue.length() > 0)
      { ...st, workers: st.workers.set(slot, popQueue(w)) }
    else if (st.poolState == contract::ShuttingDown and w.running == 0 and w.queue.length() == 0)
      val updatedWorkers = st.workers.set(slot, { ...w, live: false })
      val liveCount = (if (updatedWorkers.get(0).live) 1 else 0) + (if (updatedWorkers.get(1).live) 1 else 0)
      val nextPs = contract::nextPoolStateOnExit(st.poolState, liveCount, false)
      { ...st, workers: updatedWorkers, poolState: nextPs }
    else
      st
  }

  pure def settle(st: State): State =
    settleWorker(settleWorker(st, 0), 1)

  pure def submitKey(st: State, key: int): State = {
    val slot = targetSlot(st.mode, key)
    val w = st.workers.get(slot)
    val allowState = st.mode == AcceptAfterShutdown or st.poolState == contract::Running
    val allowCap = st.mode == AcceptOverflow or w.queue.length() < contract::QUEUE_CAP
    val ok =
      if (st.mode == Fixed) contract::acceptsTask(st.poolState, w.queue.length(), contract::QUEUE_CAP)
      else allowState and allowCap
    if (not(ok))
      { ...st, rejected: st.rejected + 1 }
    else
      val id = st.nextTask
      val updatedW =
        if (w.live and w.running == 0 and w.queue.length() == 0)
          { ...w, running: id, renewed: w.renewed or w.replaced }
        else
          { ...w, queue: w.queue.append(id) }
      settleWorker({ ...st, nextTask: id + 1, workers: st.workers.set(slot, updatedW) }, slot)
  }

  pure def finishWorker(st: State, slot: int): State = {
    val w = st.workers.get(slot)
    val cleared = { ...w, running: 0 }
    settleWorker({ ...st, completed: st.completed + 1, workers: st.workers.set(slot, cleared) }, slot)
  }

  pure def panicWorker(st: State, slot: int): State = {
    val w = st.workers.get(slot)
    if (st.poolState != contract::Running or st.mode == AbandonOnPanic)
      val dead = { ...w, running: 0, live: false }
      val updatedWorkers = st.workers.set(slot, dead)
      val liveCount = (if (updatedWorkers.get(0).live) 1 else 0) + (if (updatedWorkers.get(1).live) 1 else 0)
      val nextPs = contract::nextPoolStateOnExit(st.poolState, liveCount, true)
      { ...st, workers: updatedWorkers, poolState: nextPs }
    else
      val replaced = { ...w, running: 0, live: true, replaced: true }
      settleWorker({ ...st, workers: st.workers.set(slot, replaced) }, slot)
  }

  pure def shutdownPool(st: State): State = {
    val droppedWorkers =
      if (st.mode == DropOnShutdown)
        Map(
          0 -> { ...st.workers.get(0), queue: [] },
          1 -> { ...st.workers.get(1), queue: [] }
        )
      else
        st.workers
    val nextPs = if (st.poolState == contract::Running) contract::ShuttingDown else st.poolState
    settle({ ...st, poolState: nextPs, workers: droppedWorkers })
  }

  pure def observeState(c: contract::Contract, st: State): contract::Contract = {
    val withinCap =
      st.mode != Fixed or (
        st.workers.get(0).queue.length() <= contract::QUEUE_CAP
        and st.workers.get(1).queue.length() <= contract::QUEUE_CAP
      )
    val drained =
      st.mode != Fixed or (
        st.poolState == contract::Terminated implies (
          not(st.workers.get(0).live)
          and not(st.workers.get(1).live)
          and st.workers.get(0).running == 0
          and st.workers.get(1).running == 0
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
    state.workers.get(0).running != 0,
    transition(finishWorker(state, 0)),
  }

  action finish1 = all {
    state.workers.get(1).running != 0,
    transition(finishWorker(state, 1)),
  }

  action panic0 = all {
    state.workers.get(0).running != 0,
    transition(panicWorker(state, 0)),
  }

  action panic1 = all {
    state.workers.get(1).running != 0,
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
    contract::acceptsTask(contract::Running, 1, contract::QUEUE_CAP),
    not(contract::acceptsTask(contract::Running, 2, contract::QUEUE_CAP)),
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
    contract::nextPoolStateOnExit(contract::ShuttingDown, 0, true) == contract::Terminated,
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
      .then(submit0)
      .expect(state.workers.get(0).running == 1 and state.workers.get(0).queue.length() == 2 and state.rejected == 1 and invariant)
      .then(shutdown)
      .then(submit0)
      .expect(state.rejected == 2 and state.poolState == contract::ShuttingDown and invariant)
      .then(finish0)
      .then(finish0)
      .then(finish0)
      .expect(state.poolState == contract::Terminated and state.completed == 3 and invariant)

  run panicReplacesWorkerAndDrainsTest =
    init
      .then(submit0)
      .then(submit0)
      .then(panic0)
      .expect(state.workers.get(0).renewed and state.workers.get(0).running == 2 and invariant)
      .then(finish0)
      .then(shutdown)
      .expect(state.poolState == contract::Terminated and state.completed == 1 and invariant)

  run panicDuringShutdownDoesNotReplaceTest =
    init
      .then(submit0)
      .then(shutdown)
      .then(panic0)
      .expect(not(state.workers.get(0).live) and not(state.workers.get(0).renewed) and state.poolState == contract::Terminated and invariant)
}
