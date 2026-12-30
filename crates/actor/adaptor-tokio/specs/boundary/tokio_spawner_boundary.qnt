// SPDX-License-Identifier: Apache-2.0
// spec-kind: boundary
// spec-version: 0.2.0
//
// Boundary contract for `TokioSpawner` (`crates/actor/adaptor-tokio/src/tokio_spawner.rs`):
// `spawn` runs async tasks on Tokio workers (where `caller_may_block` is `Some(false)`),
// `spawn_blocking` runs synchronous closures off the async workers on Tokio's blocking pool
// (where `caller_may_block` is `Some(true)`), and plain threads report `None`.
//
// Pekko: no counterpart.
module tokio_spawner_rules {
  // fraktor-added: what `TokioSpawner::caller_may_block` reports for the calling thread.
  type CallerBlock = Unknown | Disallowed | Allowed

  // fraktor-added: lifecycle of one spawned async task.
  type SpawnTask = NotSpawned | Running | CompletedOk | CompletedPanic | Cancelled

  // fraktor-added: lifecycle of one blocking task.
  type BlockingTask = NotBlocking | BlockingInFlight | BlockingDone

  // fraktor-added: observable contract of `TokioSpawner`.
  type Contract = {
    asyncTask: SpawnTask,
    blockingTask: BlockingTask,
    blockingOnWorker: bool,
    asyncMayBlock: CallerBlock,
    blockingMayBlock: CallerBlock,
  }

  // fraktor-added: blocking tasks never run on an async worker thread.
  pure def blockingLeavesWorkerFree(c: Contract): bool =
    c.blockingTask == BlockingInFlight implies not(c.blockingOnWorker)

  // fraktor-added: async worker tasks are always told they may not block.
  pure def asyncTaskCannotBlock(c: Contract): bool =
    c.asyncTask != NotSpawned implies c.asyncMayBlock == Disallowed

  // fraktor-added: blocking pool tasks controlled by `TokioSpawner` may block.
  pure def blockingTaskMayBlock(c: Contract): bool =
    c.blockingTask != NotBlocking implies c.blockingMayBlock == Allowed

  // fraktor-added: all contract promises combined.
  pure def contractHolds(c: Contract): bool = and {
    blockingLeavesWorkerFree(c),
    asyncTaskCannotBlock(c),
    blockingTaskMayBlock(c),
  }
}

module tokio_spawner_boundary {
  import tokio_spawner_rules.*

  // fraktor-added: one state record for the `TokioSpawner` boundary model.
  type State = {
    asyncTask: SpawnTask,
    blockingTask: BlockingTask,
    blockingOnWorker: bool,
    asyncMayBlock: CallerBlock,
    blockingMayBlock: CallerBlock,
  }

  // fraktor-added: the single state variable.
  var state: State

  // fraktor-added: initial idle state before spawning any task.
  pure val initial: State = {
    asyncTask: NotSpawned,
    blockingTask: NotBlocking,
    blockingOnWorker: false,
    asyncMayBlock: Unknown,
    blockingMayBlock: Unknown,
  }

  // fraktor-added: project the state into the boundary contract.
  pure def view(s: State): Contract = {
    asyncTask: s.asyncTask,
    blockingTask: s.blockingTask,
    blockingOnWorker: s.blockingOnWorker,
    asyncMayBlock: s.asyncMayBlock,
    blockingMayBlock: s.blockingMayBlock,
  }

  // fraktor-added: initialize the spawner state.
  action init: bool = state' = initial

  // fraktor-added: spawn an async task on a Tokio worker (`caller_may_block == Some(false)`).
  action spawnAsync: bool = all {
    state.asyncTask == NotSpawned,
    state' = { ...state, asyncTask: Running, asyncMayBlock: Disallowed },
  }

  // fraktor-added: async task finishes normally.
  action completeAsyncOk: bool = all {
    state.asyncTask == Running,
    state' = { ...state, asyncTask: CompletedOk },
  }

  // fraktor-added: async task panics and yields a panic JoinError.
  action panicAsync: bool = all {
    state.asyncTask == Running,
    state' = { ...state, asyncTask: CompletedPanic },
  }

  // fraktor-added: async task is aborted and yields a cancelled JoinError.
  action cancelAsync: bool = all {
    state.asyncTask == Running,
    state' = { ...state, asyncTask: Cancelled },
  }

  // fraktor-added: spawn synchronous work on Tokio's blocking pool off async workers.
  action spawnBlocking: bool = all {
    state.blockingTask == NotBlocking,
    state' = {
      ...state,
      blockingTask: BlockingInFlight,
      blockingOnWorker: false,
      blockingMayBlock: Allowed,
    },
  }

  // fraktor-added: blocking work completes and joins cleanly.
  action completeBlocking: bool = all {
    state.blockingTask == BlockingInFlight,
    state' = { ...state, blockingTask: BlockingDone, blockingOnWorker: false },
  }

  // fraktor-added: idle stutter once all started tasks have settled.
  action rest: bool = all {
    state.asyncTask != Running,
    state.blockingTask != BlockingInFlight,
    state' = state,
  }

  // fraktor-added: next-state relation of the model.
  action step: bool = any {
    spawnAsync,
    completeAsyncOk,
    panicAsync,
    cancelAsync,
    spawnBlocking,
    completeBlocking,
    rest,
  }

  // fraktor-added: negative control, blocking work runs on an async worker thread.
  action mutantBlockingOnWorker: bool = all {
    state.blockingTask == NotBlocking,
    state' = {
      ...state,
      blockingTask: BlockingInFlight,
      blockingOnWorker: true,
      blockingMayBlock: Allowed,
    },
  }

  // fraktor-added: negative control, blocking pool thread reports Disallowed instead of Allowed.
  action mutantBlockingDisallowed: bool = all {
    state.blockingTask == NotBlocking,
    state' = {
      ...state,
      blockingTask: BlockingInFlight,
      blockingOnWorker: false,
      blockingMayBlock: Disallowed,
    },
  }

  // fraktor-added: negative control, async worker task reports Allowed instead of Disallowed.
  action mutantAsyncMayBlock: bool = all {
    state.asyncTask == NotSpawned,
    state' = { ...state, asyncTask: Running, asyncMayBlock: Allowed },
  }

  // fraktor-added: walks including the blocking-on-worker mutant.
  action mutantStepBlockingOnWorker: bool = any { step, mutantBlockingOnWorker }

  // fraktor-added: walks including the blocking-disallowed mutant.
  action mutantStepBlockingDisallowed: bool = any { step, mutantBlockingDisallowed }

  // fraktor-added: walks including the async-may-block mutant.
  action mutantStepAsyncMayBlock: bool = any { step, mutantAsyncMayBlock }

  // fraktor-added: boundary contract predicate.
  val contractKept: bool = contractHolds(view(state))

  // fraktor-added: overall invariant checked by Quint verify and witness runs.
  val invariant: bool = contractKept

  // fraktor-added: spawn and spawn_blocking both complete cleanly with expected blocking verdicts.
  run spawnAndBlockingOffWorkerTest =
    init
      .then(spawnAsync)
      .then(spawnBlocking)
      .then(completeAsyncOk)
      .then(completeBlocking)
      .expect(invariant and state.asyncTask == CompletedOk and state.blockingTask == BlockingDone)

  // fraktor-added: aborting an async task transitions it to Cancelled.
  run spawnCancelTest =
    init
      .then(spawnAsync)
      .then(cancelAsync)
      .expect(invariant and state.asyncTask == Cancelled)

  // fraktor-added: a panicking async task transitions to CompletedPanic.
  run spawnPanicTest =
    init
      .then(spawnAsync)
      .then(panicAsync)
      .expect(invariant and state.asyncTask == CompletedPanic)

  // fraktor-added: negative control breaks blockingLeavesWorkerFree.
  run mutantBlockingOnWorkerTest =
    init
      .then(mutantBlockingOnWorker)
      .expect(not(blockingLeavesWorkerFree(view(state))) and not(invariant))

  // fraktor-added: negative control breaks blockingTaskMayBlock.
  run mutantBlockingDisallowedTest =
    init
      .then(mutantBlockingDisallowed)
      .expect(not(blockingTaskMayBlock(view(state))) and not(invariant))

  // fraktor-added: negative control breaks asyncTaskCannotBlock.
  run mutantAsyncMayBlockTest =
    init
      .then(mutantAsyncMayBlock)
      .expect(not(asyncTaskCannotBlock(view(state))) and not(invariant))
}
