// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// Clean-room boundary specification for `TokioSpawner`
// (`crates/fraktor-actor-adaptor-tokio/src/task_spawner.rs`).
//
// Responsibility split with `tokio_tick_shutdown.qnt`:
// - `tokio_tick_shutdown.qnt` covers high-level `ActorSystem::drive_async`
//   cancellation and termination callback reply flow.
// - `tokio_spawner.qnt` specifies the `TaskSpawner` port boundary of
//   `TokioSpawner` directly:
//   1. `spawn`: async task lifecycle (`Running -> CompletedOk | CompletedPanic | Cancelled`).
//   2. `spawn_blocking`: synchronous work runs off the async worker threads so
//      workers stay free to make progress.
//   3. `detached_dropper`: transfers destruction to an independent OS thread off
//      the worker, enters the Tokio runtime handle (`handle.enter()`), and returns
//      without waiting so destructors that interact with the runtime never deadlock.
module tokio_spawner {
  type SpawnTaskState = NotSpawned | Running | CompletedOk | CompletedPanic | Cancelled
  type BlockingState = NotBlocking | BlockingInFlight | BlockingDone
  type DropperState = Idle | HandedOff | DropRunning | AwaitingRuntimeReply | DropCompleted
  type FaultMode = Clean | DropInlineOnWorker | DropWithoutHandleEnter | BlockingOnWorker

  type State = {
    mode: FaultMode,
    asyncTask: SpawnTaskState,
    blockingTask: BlockingState,
    blockingOnWorker: bool,
    dropper: DropperState,
    dropperReturned: bool,
    dropOnWorker: bool,
    dropHasRuntimeContext: bool,
    workerTaskReplied: bool,
  }

  var s: State

  action initWith(mode: FaultMode): bool = s' = {
    mode: mode,
    asyncTask: NotSpawned,
    blockingTask: NotBlocking,
    blockingOnWorker: false,
    dropper: Idle,
    dropperReturned: false,
    dropOnWorker: false,
    dropHasRuntimeContext: false,
    workerTaskReplied: false,
  }

  action init = initWith(Clean)
  action initDropInlineOnWorker = initWith(DropInlineOnWorker)
  action initDropWithoutHandleEnter = initWith(DropWithoutHandleEnter)
  action initBlockingOnWorker = initWith(BlockingOnWorker)

  action spawnAsync = all {
    s.asyncTask == NotSpawned,
    s' = { ...s, asyncTask: Running },
  }

  action completeAsyncOk = all {
    s.asyncTask == Running,
    s' = { ...s, asyncTask: CompletedOk },
  }

  action panicAsync = all {
    s.asyncTask == Running,
    s' = { ...s, asyncTask: CompletedPanic },
  }

  action cancelAsync = all {
    s.asyncTask == Running,
    s' = { ...s, asyncTask: Cancelled },
  }

  action spawnBlocking = all {
    s.blockingTask == NotBlocking,
    s' = {
      ...s,
      blockingTask: BlockingInFlight,
      blockingOnWorker: s.mode == BlockingOnWorker,
    },
  }

  action completeBlocking = all {
    s.blockingTask == BlockingInFlight,
    s' = { ...s, blockingTask: BlockingDone, blockingOnWorker: false },
  }

  action invokeDetachedDropper = all {
    s.dropper == Idle,
    s' = {
      ...s,
      dropper: HandedOff,
      dropperReturned: s.mode != DropInlineOnWorker,
      dropOnWorker: s.mode == DropInlineOnWorker,
      dropHasRuntimeContext: s.mode != DropWithoutHandleEnter,
    },
  }

  action enterDropperContext = all {
    s.dropper == HandedOff,
    s' = { ...s, dropper: DropRunning },
  }

  action dropperAwaitsReply = all {
    s.dropper == DropRunning,
    s' = { ...s, dropper: AwaitingRuntimeReply },
  }

  action workerRepliesToDropper = all {
    s.dropper == AwaitingRuntimeReply,
    not(s.dropOnWorker),
    not(s.blockingOnWorker),
    s.dropHasRuntimeContext,
    s' = {
      ...s,
      workerTaskReplied: true,
      dropper: DropCompleted,
      dropperReturned: true,
    },
  }

  action step = any {
    spawnAsync,
    completeAsyncOk,
    panicAsync,
    cancelAsync,
    spawnBlocking,
    completeBlocking,
    invokeDetachedDropper,
    enterDropperContext,
    dropperAwaitsReply,
    workerRepliesToDropper,
    all {
      s.dropper == Idle or s.dropper == DropCompleted,
      s.asyncTask != Running,
      s.blockingTask != BlockingInFlight,
      s' = s,
    },
  }

  val blockingLeavesWorkerFree =
    s.blockingTask == BlockingInFlight implies not(s.blockingOnWorker)
  val detachedDropperLeavesWorkerFree =
    s.dropper != Idle implies not(s.dropOnWorker)
  val detachedDropperReturnsBeforeDropCompletes =
    s.dropper == HandedOff implies s.dropperReturned
  val detachedDropperEntersRuntimeContext =
    (s.dropper == DropRunning or s.dropper == AwaitingRuntimeReply) implies s.dropHasRuntimeContext
  val replyRequiresFreeWorkerAndContext =
    s.workerTaskReplied implies (not(s.dropOnWorker) and s.dropHasRuntimeContext)
  val invariant =
    blockingLeavesWorkerFree
      and detachedDropperLeavesWorkerFree
      and detachedDropperReturnsBeforeDropCompletes
      and detachedDropperEntersRuntimeContext
      and replyRequiresFreeWorkerAndContext

  run spawnAndBlockingOffWorkerTest =
    init
      .then(spawnAsync)
      .then(spawnBlocking)
      .then(completeAsyncOk)
      .then(completeBlocking)
      .expect(invariant and s.asyncTask == CompletedOk and s.blockingTask == BlockingDone)

  run spawnCancelAndPanicTest =
    init
      .then(spawnAsync)
      .then(cancelAsync)
      .expect(invariant and s.asyncTask == Cancelled)

  run spawnPanicTest =
    init
      .then(spawnAsync)
      .then(panicAsync)
      .expect(invariant and s.asyncTask == CompletedPanic)

  run detachedDropperCompletesOffWorkerWithContextTest =
    init
      .then(invokeDetachedDropper)
      .then(enterDropperContext)
      .then(dropperAwaitsReply)
      .then(workerRepliesToDropper)
      .expect(invariant and s.dropper == DropCompleted and s.workerTaskReplied)

  run dropInlineOnWorkerControlTest =
    initDropInlineOnWorker
      .then(invokeDetachedDropper)
      .then(enterDropperContext)
      .then(dropperAwaitsReply)
      .expect(not(detachedDropperLeavesWorkerFree) and not(invariant))

  run dropWithoutHandleEnterControlTest =
    initDropWithoutHandleEnter
      .then(invokeDetachedDropper)
      .then(enterDropperContext)
      .expect(not(detachedDropperEntersRuntimeContext) and not(invariant))

  run blockingOnWorkerControlTest =
    initBlockingOnWorker
      .then(spawnBlocking)
      .expect(not(blockingLeavesWorkerFree) and not(invariant))
}
