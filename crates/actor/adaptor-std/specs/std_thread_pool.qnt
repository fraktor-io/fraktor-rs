// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// Clean-room boundary specification for `ThreadPoolExecutor`
// (`crates/actor/adaptor-std/src/thread_pool/thread_pool_executor.rs`) with one
// thread, and `StdThreadFactory`
// (`crates/actor/adaptor-std/src/std_thread_factory.rs`) (#2176).
//
// Pekko v2.0.0, actor/src/main/scala/org/apache/pekko:
//   - dispatch/AbstractDispatcher.scala:513-549 makes the pool of a dispatcher.
//     The order of the queue, the end of the threads after a shutdown, and the
//     thread that follows one a task's exception ended are left to that pool.
//   - dispatch/Dispatcher.scala:135-139 shuts the pool down, and
//     dispatch/ThreadPoolBuilder.scala:316-321 refuses a task after that.
//   - dispatch/ThreadPoolBuilder.scala:235-253 names the threads, and
//     actor/ActorSystem.scala:926-927 makes the thread factory of a system.
//
// Not yet as in Pekko (#2399, recorded in `docs/pekko-differences/`):
//   - The thread starts with the pool and stays while it is idle. Pekko's pool
//     starts a thread for a task, and ends one that is idle for too long.
//   - Each pool and each thread factory counts its threads from 1. In Pekko the
//     pools and the thread factory of one system share a counter.
//   - The queue has no limit. Pekko limits it with `task-queue-size`, lets the
//     pool grow up to `max-pool-size` when the queue is full, and runs a task that
//     still does not fit on the thread that submits it
//     (dispatch/AbstractDispatcher.scala:567-591 and
//     dispatch/ThreadPoolBuilder.scala:319).
//   - The pool does not tell whether all its threads are busy, as `atFullThrottle`
//     does (dispatch/AbstractDispatcher.scala:534-536).
//
// Pekko has no counterpart for `Drop`, which closes a pool as `shutdown` does.
//
// Contract (from the ports `DispatcherExecutor` and `ThreadFactory`):
//   - `execute` queues a task, first in first out, until the pool shuts down;
//     after that it rejects the task.
//   - `shutdown`, and dropping the pool, refuse new tasks; the thread still
//     runs the tasks already queued and then ends.
//   - A task that panics ends its thread; a new thread, with the next number,
//     takes its place while there is work for it.
//   - A thread factory names its `n`-th thread `<name>-<n>`, counting from 1.
//
// Rust-specific transitions:
//   (1) in-flight / deferred : tasks queued behind a running one, and the
//       queue a panicking thread leaves to its replacement.
//   (2) shutdown / Drop before completion : `shutdown` or `Drop` while tasks
//       are queued.
//   (3) re-entry : a running task calls `execute` on its own pool; a thread
//       of the factory spawns through the same factory.
//
// Broken modes (negative controls):
//   DropQueuedOnShutdown    : (2) shutdown discards the queued tasks
//   AcceptAfterShutdown     : (2) execute after shutdown queues the task
//   NoReplacementAfterPanic : (1) a panicking thread leaves its queue without a thread
//   ReentrantExecuteBlocks  : (3) a task's own `execute` blocks on the pool's lock
//   FactoryCountsFromZero   : the factory names its first thread `<name>-0`
module std_thread_pool {
  type Mode =
    | Fixed
    | DropQueuedOnShutdown
    | AcceptAfterShutdown
    | NoReplacementAfterPanic
    | ReentrantExecuteBlocks
    | FactoryCountsFromZero

  type Kind =
    | Plain
    | Panics
    | Reenters

  type State = {
    mode: Mode,
    shutdown: bool,
    dropped: bool,
    threadAlive: bool,
    threadNo: int,
    running: int,
    queue: List[int],
    next: int,
    kind: int -> Kind,
    ranOn: int -> int,
    accepted: Set[int],
    done: Set[int],
    panicked: Set[int],
    rejected: Set[int],
    lateAccepted: bool,
    blocked: bool,
    factoryNext: int,
    factoryNames: Set[int],
  }

  pure val TASKS = Set(1, 2, 3)

  var s: State

  action initWith(mode: Mode): bool =
    s' = {
      mode: mode,
      shutdown: false,
      dropped: false,
      threadAlive: true,
      threadNo: 1,
      running: 0,
      queue: List(),
      next: 0,
      kind: TASKS.mapBy(_ => Plain),
      ranOn: TASKS.mapBy(_ => 0),
      accepted: Set(),
      done: Set(),
      panicked: Set(),
      rejected: Set(),
      lateAccepted: false,
      blocked: false,
      factoryNext: if (mode == FactoryCountsFromZero) 0 else 1,
      factoryNames: Set(),
    }

  action init = initWith(Fixed)
  action initDropQueuedOnShutdown = initWith(DropQueuedOnShutdown)
  action initAcceptAfterShutdown = initWith(AcceptAfterShutdown)
  action initNoReplacementAfterPanic = initWith(NoReplacementAfterPanic)
  action initReentrantExecuteBlocks = initWith(ReentrantExecuteBlocks)
  action initFactoryCountsFromZero = initWith(FactoryCountsFromZero)

  // The idle thread takes the next queued task, or ends once shut down.
  def takeNext(st: State): State =
    if (not(st.threadAlive))
      { ...st, running: 0 }
    else if (st.queue.length() > 0)
      val t = st.queue[0]
      { ...st, running: t, queue: st.queue.tail(), ranOn: st.ranOn.set(t, st.threadNo) }
    else if (st.shutdown)
      { ...st, running: 0, threadAlive: false }
    else
      { ...st, running: 0 }

  def submit(st: State, t: int): State =
    if (st.shutdown and st.mode != AcceptAfterShutdown)
      { ...st, rejected: st.rejected.union(Set(t)) }
    else
      val queued = { ...st, accepted: st.accepted.union(Set(t)), lateAccepted: st.lateAccepted or st.shutdown }
      if (queued.threadAlive and queued.running == 0)
        takeNext({ ...queued, queue: queued.queue.append(t) })
      else
        { ...queued, queue: queued.queue.append(t) }

  // Only a live handle submits: after `dropPool` no caller holds one.
  action execute(k: Kind): bool = all {
    not(s.dropped),
    s.next < (if (k == Reenters) 2 else 3),
    not(s.blocked),
    val t = s.next + 1
    if (k == Reenters)
      s' = submit({ ...s, next: t + 1, kind: s.kind.set(t, Reenters) }, t)
    else
      s' = submit({ ...s, next: t, kind: s.kind.set(t, k) }, t),
  }

  // The replay lets the running task go on to its end.
  action release = all {
    s.running != 0,
    not(s.blocked),
    val t = s.running
    val k = s.kind.get(t)
    if (k == Panics)
      val gone = { ...s, panicked: s.panicked.union(Set(t)), running: 0 }
      val needed = not(s.shutdown) or s.queue.length() > 0
      if (needed and s.mode != NoReplacementAfterPanic)
        s' = takeNext({ ...gone, threadNo: s.threadNo + 1 })
      else
        s' = { ...gone, threadAlive: false }
    else if (k == Reenters)
      if (s.mode == ReentrantExecuteBlocks)
        s' = { ...s, blocked: true }
      else
        s' = takeNext({ ...submit(s, t + 1), done: s.done.union(Set(t)) })
    else
      s' = takeNext({ ...s, done: s.done.union(Set(t)) }),
  }

  def close(st: State): State =
    val closed = { ...st, shutdown: true }
    val cleared = if (st.mode == DropQueuedOnShutdown) { ...closed, queue: List() } else closed
    if (cleared.running == 0 and cleared.queue.length() == 0)
      { ...cleared, threadAlive: false }
    else
      cleared

  action shutdownPool = all { not(s.shutdown), s' = close(s) }
  action dropPool = all { not(s.shutdown), s' = { ...close(s), dropped: true } }

  action factorySpawn = all {
    s.factoryNext < 4,
    s' = { ...s, factoryNext: s.factoryNext + 1, factoryNames: s.factoryNames.union(Set(s.factoryNext)) },
  }

  // A thread of the factory spawns another thread through the same factory.
  action factorySpawnNested = all {
    s.factoryNext < 3,
    s' = { ...s, factoryNext: s.factoryNext + 2,
           factoryNames: s.factoryNames.union(Set(s.factoryNext, s.factoryNext + 1)) },
  }

  action idle = s' = s

  // `dropPool` closes as `shutdownPool` does and only removes the handle, so
  // its states are among those of `shutdownPool`; the nested spawn takes the
  // transition of two spawns. The search leaves both to the runs.
  action step = any {
    nondet k = oneOf(Set(Plain, Panics, Reenters))
    execute(k),
    release,
    shutdownPool,
    factorySpawn,
    idle,
  }

  // The replay walks through every action. A re-entering task needs a handle, so
  // the last one goes only when no such task is left.
  action dropLastHandle = all {
    TASKS.forall(t => s.kind.get(t) == Reenters implies s.done.contains(t) or s.rejected.contains(t)),
    dropPool,
  }

  action replayStep = any {
    nondet k = oneOf(Set(Plain, Panics, Reenters))
    execute(k),
    release,
    shutdownPool,
    dropLastHandle,
    factorySpawn,
    factorySpawnNested,
  }

  val queuedTasks = s.queue.foldl(Set(), (acc, t) => acc.union(Set(t)))

  // (2) every accepted task runs, waits, or has ended; none is discarded.
  val acceptedIsNeverLost =
    s.accepted == s.done.union(s.panicked).union(queuedTasks).union(if (s.running == 0) Set() else Set(s.running))
  // (2) a task submitted after shutdown is rejected.
  val lateTaskIsRejected =
    not(s.lateAccepted)
  // (1) queued work always has a thread.
  val queueHasThread =
    s.queue.length() > 0 implies s.threadAlive
  // (3) a re-entrant execute does not block the pool.
  val reentryDoesNotBlock =
    not(s.blocked)
  val factoryCountsFromOne =
    s.factoryNames.forall(n => n >= 1)
  // (1) a thread a panic ended is never the one that goes on.
  val panickedThreadIsReplaced =
    s.threadAlive implies s.panicked.forall(p => s.ranOn.get(p) < s.threadNo)

  val invariant =
    acceptedIsNeverLost
      and lateTaskIsRejected
      and queueHasThread
      and reentryDoesNotBlock
      and factoryCountsFromOne
      and panickedThreadIsReplaced

  run tasksRunInOrderOnOneThreadTest =
    initWith(Fixed)
      .then(execute(Plain))
      .then(execute(Plain))
      .then(release)
      .then(release)
      .expect(s.done == Set(1, 2) and s.running == 0 and invariant)

  run panicReplacesThreadTest =
    initWith(Fixed)
      .then(execute(Panics))
      .then(execute(Plain))
      .then(release)
      .then(release)
      .expect(s.ranOn.get(2) == 2 and s.done == Set(2) and invariant)

  run shutdownDrainsQueuedTasksTest =
    initWith(Fixed)
      .then(execute(Plain))
      .then(execute(Plain))
      .then(shutdownPool)
      .then(execute(Plain))
      .then(release)
      .then(release)
      .expect(s.done == Set(1, 2) and s.rejected == Set(3) and invariant)

  run dropDrainsQueuedTasksTest =
    initWith(Fixed)
      .then(execute(Plain))
      .then(execute(Plain))
      .then(dropPool)
      .then(release)
      .then(release)
      .expect(s.done == Set(1, 2) and not(s.threadAlive) and invariant)

  run reentrantExecuteQueuesTaskTest =
    initWith(Fixed)
      .then(execute(Reenters))
      .then(release)
      .then(release)
      .expect(s.done == Set(1, 2) and invariant)

  run factoryNamesThreadsFromOneTest =
    initWith(Fixed)
      .then(factorySpawn)
      .then(factorySpawnNested)
      .expect(s.factoryNames == Set(1, 2, 3) and invariant)

  // Negative controls
  run dropQueuedOnShutdownViolatesInvariantTest =
    initWith(DropQueuedOnShutdown)
      .then(execute(Plain))
      .then(execute(Plain))
      .then(dropPool)
      .then(release)
      .expect(s.done == Set(1) and s.running == 0 and not(acceptedIsNeverLost) and not(invariant))

  run acceptAfterShutdownViolatesInvariantTest =
    initWith(AcceptAfterShutdown)
      .then(execute(Plain))
      .then(shutdownPool)
      .then(execute(Plain))
      .expect(s.rejected == Set() and not(lateTaskIsRejected) and not(invariant))

  run noReplacementAfterPanicViolatesInvariantTest =
    initWith(NoReplacementAfterPanic)
      .then(execute(Panics))
      .then(execute(Plain))
      .then(release)
      .expect(s.running == 0 and not(queueHasThread) and not(invariant))

  run reentrantExecuteBlocksViolatesInvariantTest =
    initWith(ReentrantExecuteBlocks)
      .then(execute(Reenters))
      .then(release)
      .expect(s.blocked and not(reentryDoesNotBlock) and not(invariant))

  run factoryCountsFromZeroViolatesInvariantTest =
    initWith(FactoryCountsFromZero)
      .then(factorySpawn)
      .expect(s.factoryNames == Set(0) and not(factoryCountsFromOne) and not(invariant))
}
