// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// The threads of `ThreadPoolExecutor`
// (`crates/actor/adaptor-std/src/thread_pool/thread_pool_executor.rs`), which
// grow with the tasks and end while they are idle (#2176, #2399).
//
// Pekko v2.0.0, actor/src/main/scala/org/apache/pekko, and
// actor/src/main/resources/reference.conf:
//   - dispatch/AbstractDispatcher.scala:513-549 makes the pool of a dispatcher
//     and starts no thread itself; 534-536 is `atFullThrottle`, and 537 lets the
//     core threads end. 558-594 reads the settings.
//   - dispatch/ThreadPoolBuilder.scala:42-66 has the defaults of a pool, 235-253
//     names its threads, and 316-321 refuses a task after the shutdown.
//   - dispatch/PinnedDispatcher.scala:39-41 makes the pool of one thread.
//   - dispatch/Dispatcher.scala:135-139 shuts a pool down, and 103-118 and
//     146-171 hand a refused task over once more.
//   - reference.conf:535-581 has `keep-alive-time` and `allow-core-timeout`.
//
// Pekko leaves the threads to the `ThreadPoolExecutor` of its platform. The
// public documentation of that class gives the rules here: a pool starts without
// a thread; below the core each task gets a new thread, also beside an idle one;
// then tasks wait in the queue; an idle thread ends after the keep-alive time
// when it is above the core or the core may time out.
//
// That documentation does not say the rest. The pool of the published
// `pekko-actor` 2.0.0 took the walks of `std_thread_pool_replay` with the same
// threads, numbers, and `atFullThrottle` after every step, and it shows:
//   - A core of 0 with a queue without a limit starts one thread.
//   - A thread that an exception ends is replaced at once, also when no task waits.
//   - When the operating system refuses a thread, `execute` fails, also when the pool
//     has other threads. The task does not run. Only a core of 0 keeps it in the
//     queue, where it runs once the next task has brought a thread.
//   - When it refuses the thread after an exception, the pool has one thread less. A
//     task that waits runs on another thread, or once the next task has brought one.
//
// Contract (from the port `DispatcherExecutor`):
//   - A pool starts without a thread. Each task starts one until the core is there;
//     then the tasks wait, first in, first out.
//   - An idle thread ends after the keep-alive time when it is above the core or the
//     core may time out.
//   - `is_at_full_throttle` tells whether every thread runs a task. A pool without a
//     thread says yes.
//   - `shutdown`, and dropping the pool, refuse new tasks. The tasks that the pool
//     took still run, and then its threads end.
//   - A task that panics ends its thread, and a new one takes its place.
//   - When the operating system refuses a thread, `execute` hands the task back.
//     When it refuses the one after a panic, the pool has one thread less.
//   - A pool names its `n`-th thread `<name>-<n>`, counting from 1.
//
// No counterpart in Pekko's sources: the count `vacant`, the notices of the
// condition variable, and `Drop`, which closes a pool as `shutdown` does. A thread
// that has started counts as vacant until it takes its task. The published pool was
// compared only while its threads were at rest, so not in that moment.
//
// Not yet as in Pekko (#2399, recorded in `docs/pekko-differences/`):
//   - A refused thread leaves the system as it is: `execute` hands the task back with
//     the `io::Error`, and the kernel tries once more and then publishes an `Error`
//     (#2647). In Pekko it is an `OutOfMemoryError`, which `Dispatcher` does not catch,
//     and which is fatal on a thread of the system (actor/ActorSystem.scala:875-898).
//   - A core of 0 hands a refused task back too, and does not keep it (#2629).
//   - Each pool counts its threads from 1. In Pekko the pools of a system count
//     with the thread factory of the system
//     (crates/actor/bundle/specs/thread_names.qnt).
//   - A pinned dispatcher keeps its thread whatever its settings say
//     (dispatch/Dispatchers.scala:383-393).
//
// Bounded task queues (`task-queue-size`), growth up to `max-pool-size`, and
// caller-runs overflow (`SaneRejectedExecutionHandler`,
// `dispatch/AbstractDispatcher.scala:567-591`,
// `dispatch/ThreadPoolBuilder.scala:316-321`) are modeled directly in the state
// machine (`queueCap`, `maxPool`, `callerRan`, and `boundedSubmitOutcome`) and
// replayed against the real `ThreadPoolExecutor` in `std_thread_pool_replay`
// (#2399).
//
// A walk of `std_thread_pool_replay` that closes its pool early shows little of the
// idle threads and the panics. So a pool closes after three tasks at the earliest.
// Only the pool with a core of 0 that keeps its threads may also close before its
// first task (`mayClose`); no walk waits any more until a thread factory has named
// its threads, because that is now the contract of
// crates/actor/bundle/specs/thread_names.qnt. This chooses walks for the replay
// and nothing else: in `std_thread_pool`, which the proof is about, each pool may
// close at any time.
//
// One action is one section of the pool's lock, in which a thread may start, or a
// notice, which the pool sends after it has let the lock go. A task is handed to
// the thread that is started for it, so it may pass a task in the queue; that
// happens only after the operating system refused the thread after a panic.
//
// Rust-specific transitions:
//   (1) in-flight / deferred : a thread that is started and has not taken the
//       lock, a notice under way, and the queue a panicked thread leaves.
//   (2) shutdown / Drop before completion : `closePool` while tasks wait.
//   (3) re-entry : a running task calls `execute` on its own pool.
module std_thread_pool {
  // The broken modes are the negative controls. (1) to (3) name the transitions
  // above that they break.
  type Mode =
    | Fixed
    | DropQueuedOnShutdown    // (2) shutdown discards the queued tasks
    | AcceptAfterShutdown     // (2) execute after shutdown takes the task
    | NoReplacementAfterPanic // (1) a panicking thread leaves its queue alone
    | ReentrantExecuteBlocks  // (3) a task's own execute blocks on the lock
    | ExpireWithoutLook       // (1) a thread times out beside a queued task
    | SilentQueue             // a task is queued without a notice
    | CoreExpires             // the core times out although it must not
    | NeverExpires            // an idle thread waits without a time limit
    | CountAfterStart         // (1) a thread counts only once it runs
    | CountAfterSpawn         // (1) a thread counts before the system answers
    | SleepersMissShutdown    // (2) shutdown wakes nobody
    | ReuseIdleBelowCore      // below the core a task waits for an idle thread
    | PanicKeepsBusy          // (1) the seat of a panicked thread stays busy
    | PanicCountsTwice        // (1) the replacement counts as one more thread
    | RefusedSeatCounts       // (1) a refused replacement counts as a thread
    | RefusedThreadGoesOn     // (1) without a replacement the old thread goes on
    | RefusedTaskWaits        // a task whose thread is refused waits for another
    | EmptyIsFree             // a pool without threads is not at full throttle
    | NoGrowthPastCore        // bounded queue full: runs on caller instead of growing to maxPool
    | RejectOnOverflow        // bounded queue and maxPool full: rejects instead of running on caller
    | GrowPastMaxPool         // bounded queue and maxPool full: grows past maxPool instead of running on caller
    | QueuePastCapacity       // ignores bounded queueCap and queues past capacity

  type Phase =
    | Gone
    | Started   // it runs, and has not taken the lock yet
    | Busy
    | Waiting
    | Woken     // on its way from the condition variable back to the lock
    | TimedOut

  type Thread = {
    phase: Phase,
    number: int, // `<n>` in the thread's name
    task: int,   // the task it runs, or the one it was started for, or 0
    timed: bool, // whether it waits with a time limit
  }

  type State = {
    mode: Mode, core: int, maxPool: int, queueCap: int, coreTimeout: bool, closed: bool, dropped: bool,
    poolSize: int, vacant: int, newest: int, threads: int -> Thread,
    queue: List[int], notices: int, next: int, ranOn: int -> int,
    accepted: Set[int], done: Set[int], panicked: Set[int], rejected: Set[int],
    callerRan: Set[int],
    blocked: bool,
    // Ghosts: whether tasks wait since the system refused the thread after a panic,
    // whether a task was taken after the shutdown, whether a timeout ended a
    // thread of the core, whether a task ran on caller before queue+maxPool were
    // full, and whether an open pool rejected a task on bounded overflow.
    leftBehind: bool, lateAccepted: bool, undercut: bool,
    prematureCallerRun: bool, overflowRejected: bool,
  }

  pure val LAST = 7
  pure val TASKS = 1.to(LAST)
  // One more than the largest core, so that a broken pool can exceed it.
  pure val SEATS = Set(1, 2, 3)
  pure val NOBODY: Thread = { phase: Gone, number: 0, task: 0, timed: false }

  // The pure decisions (`thread_pool_decision.rs`).
  pure def startsThread(poolSize: int, core: int): bool = poolSize < core or poolSize == 0
  pure def mayExpire(poolSize: int, core: int, coreTimeout: bool): bool = coreTimeout or poolSize > core
  pure def isFull(vacant: int): bool = vacant == 0
  // The most threads of a pool whose queue takes every task.
  pure def limitOf(core: int): int = if (core == 0) 1 else core
  pure def threadLimit(st: State): int = if (st.queueCap < 0) limitOf(st.core) else st.maxPool

  // Bounded-queue overflow decision (`ThreadPoolState::submit`, #2399):
  // returns "Rejected", "Started", "Queued", or "RunOnCaller".
  // `queueCap < 0` represents an unbounded queue (`task-queue-size = -1`).
  pure def boundedSubmitOutcome(
    closed: bool, poolSize: int, core: int, maxPool: int, queued: int, queueCap: int
  ): str =
    if (closed) "Rejected"
    else if (startsThread(poolSize, core)) "Started"
    else if (queueCap < 0 or queued < queueCap) "Queued"
    else if (poolSize < maxPool) "Started"
    else "RunOnCaller"

  var s: State

  // A pool in which `busy` threads run a task and `idle` ones wait after theirs.
  // The runs pass through such states, up to the numbers of the tasks, so a
  // short check that starts from them meets the timeouts and the panics.
  pure def poolWithBounded(
    mode: Mode, core: int, maxPool: int, queueCap: int, coreTimeout: bool, busy: int, idle: int
  ): State = {
    mode: mode, core: core, maxPool: maxPool, queueCap: queueCap,
    coreTimeout: coreTimeout, closed: false, dropped: false,
    poolSize: busy + idle, vacant: idle, newest: busy + idle,
    threads: SEATS.mapBy(w =>
      if (w <= busy) { phase: Busy, number: w, task: w, timed: false }
      else if (w <= busy + idle)
        { phase: Waiting, number: w, task: 0,
          timed: mode != NeverExpires and (mode == CoreExpires or mayExpire(busy + idle, core, coreTimeout)) }
      else NOBODY),
    queue: List(), notices: 0, next: busy + idle,
    ranOn: TASKS.mapBy(t => if (t <= busy + idle) t else 0), accepted: TASKS.filter(t => t <= busy + idle),
    done: TASKS.filter(t => busy < t and t <= busy + idle), panicked: Set(), rejected: Set(),
    callerRan: Set(), blocked: false,
    leftBehind: false, lateAccepted: false, undercut: false,
    prematureCallerRun: false, overflowRejected: false,
  }

  pure def poolWith(mode: Mode, core: int, coreTimeout: bool, busy: int, idle: int): State =
    poolWithBounded(mode, core, limitOf(core), -1, coreTimeout, busy, idle)

  action initPool(mode: Mode, core: int, coreTimeout: bool): bool = s' = poolWith(mode, core, coreTimeout, 0, 0)

  action initBoundedPool(mode: Mode, core: int, maxPool: int, queueCap: int, coreTimeout: bool): bool =
    s' = poolWithBounded(mode, core, maxPool, queueCap, coreTimeout, 0, 0)

  action init = {
    nondet core = Set(0, 1, 2).oneOf()
    nondet maxPool = Set(1, 2).oneOf()
    nondet queueCap = Set(-1, 1).oneOf()
    nondet coreTimeout = Set(true, false).oneOf()
    nondet busy = Set(0, 1, 2).oneOf()
    nondet idle = Set(0, 1, 2).oneOf()
    all {
      maxPool >= limitOf(core),
      queueCap < 0 implies maxPool == limitOf(core),
      busy + idle <= maxPool,
      s' = poolWithBounded(Fixed, core, maxPool, queueCap, coreTimeout, busy, idle),
    }
  }

  pure def phaseOf(st: State, w: int): Phase = st.threads.get(w).phase
  pure def count(st: State, phase: Phase): int = SEATS.filter(w => phaseOf(st, w) == phase).size()
  pure def alive(st: State): int = SEATS.filter(w => phaseOf(st, w) != Gone).size()
  pure def moved(st: State, w: int, phase: Phase): State =
    { ...st, threads: st.threads.setBy(w, me => { ...me, phase: phase }) }

  pure def atFullThrottle(st: State): bool =
    isFull(st.vacant) and not(st.mode == EmptyIsFree and st.poolSize == 0)

  // ---- Sections of the lock

  pure def submitDecision(st: State): str =
    val base = boundedSubmitOutcome(st.closed, st.poolSize, st.core, st.maxPool, st.queue.length(), st.queueCap)
    if (st.closed and st.mode == AcceptAfterShutdown)
      boundedSubmitOutcome(false, st.poolSize, st.core, st.maxPool, st.queue.length(), st.queueCap)
    else if (base == "Started" and st.mode == ReuseIdleBelowCore and st.vacant > 0 and startsThread(st.poolSize, st.core))
      "Queued"
    else if (st.queueCap > 0 and st.queue.length() >= st.queueCap and not(st.closed) and not(startsThread(st.poolSize, st.core)))
      if (st.mode == QueuePastCapacity) "Queued"
      else if (st.mode == NoGrowthPastCore and base == "Started") "RunOnCaller"
      else if (st.mode == RejectOnOverflow and base == "RunOnCaller") "Rejected"
      else if (st.mode == GrowPastMaxPool and base == "RunOnCaller") "Started"
      else base
    else base

  pure def grows(st: State): bool = submitDecision(st) == "Started"

  // `execute` starts a thread for the task `t`.
  pure def growWith(st: State, t: int): State =
    val seat = if (phaseOf(st, 1) == Gone) 1 else if (phaseOf(st, 2) == Gone) 2 else 3
    val counted = if (st.mode == CountAfterStart) 0 else 1
    { ...st, poolSize: st.poolSize + counted, vacant: st.vacant + counted, newest: st.newest + 1,
      threads: st.threads.set(seat, { phase: Started, number: st.newest + 1, task: t, timed: false }) }

  // `execute` queues the task `t`. The notice follows without the lock.
  pure def queueUp(st: State, t: int): State =
    { ...st, queue: st.queue.append(t), notices: if (st.mode == SilentQueue) st.notices else st.notices + 1 }

  // `execute` runs `t` synchronously on the calling thread (`SaneRejectedExecutionHandler`).
  pure def runOnCaller(st: State, t: int): State =
    val premature = st.queueCap < 0 or st.queue.length() < st.queueCap or st.poolSize < st.maxPool
    { ...st, done: st.done.union(Set(t)), callerRan: st.callerRan.union(Set(t)),
      prematureCallerRun: st.prematureCallerRun or premature }

  // The next task comes to `execute`. `systemStarts` is the answer of the
  // operating system when the pool asks it for a thread. A refused thread uses up
  // its number.
  pure def submitted(st: State, systemStarts: bool): State =
    val t = st.next + 1
    val taken = { ...st, next: t, accepted: st.accepted.union(Set(t)), lateAccepted: st.lateAccepted or st.closed }
    val turnedAway = { ...st, next: t, rejected: st.rejected.union(Set(t)) }
    val decision = submitDecision(st)
    if (decision == "Rejected")
      { ...turnedAway, overflowRejected: st.overflowRejected or not(st.closed) }
    else if (decision == "Queued")
      queueUp(taken, t)
    else if (decision == "RunOnCaller")
      runOnCaller(taken, t)
    else if (systemStarts)
      growWith(taken, t)
    else if (st.mode == RefusedTaskWaits and st.poolSize > 0)
      queueUp({ ...taken, newest: st.newest + 1 }, t)
    else
      { ...turnedAway, newest: st.newest + 1 }

  // `CountAfterSpawn` lets the lock go before the system answers. Here it refuses
  // the thread in seat `w`, and `execute` hands the task back.
  pure def refusedLate(st: State, w: int): State =
    val t = st.threads.get(w).task
    { ...st, poolSize: st.poolSize - 1, vacant: st.vacant - 1, threads: st.threads.set(w, NOBODY),
      accepted: st.accepted.exclude(Set(t)), rejected: st.rejected.union(Set(t)) }

  // The thread in seat `w` looks for a task. A busy one has just ended its own,
  // and counts as vacant from here on unless it finds the next.
  pure def looks(st: State, w: int): State =
    val me = st.threads.get(w)
    val freed = if (me.phase == Busy) 1 else 0
    val late = if (me.phase == Started and me.task != 0 and st.mode == CountAfterStart) 1 else 0
    val now = { ...st, poolSize: st.poolSize + late, vacant: st.vacant + late + freed }
    val allowed = mayExpire(now.poolSize, now.core, now.coreTimeout)
    val limited = (allowed or now.mode == CoreExpires) and now.mode != NeverExpires
    def runsTask(t, rest) = {
      ...now, vacant: now.vacant - 1, queue: rest, ranOn: now.ranOn.set(t, me.number),
      leftBehind: now.leftBehind and rest.length() > 0,
      threads: now.threads.set(w, { ...me, phase: Busy, task: t, timed: false }),
    }
    if (me.phase == Started and me.task != 0) runsTask(me.task, now.queue)
    else if (now.queue.length() > 0 and not(me.phase == TimedOut and now.mode == ExpireWithoutLook))
      runsTask(now.queue[0], now.queue.tail())
    else if (now.closed or (me.phase == TimedOut and limited))
      { ...now, poolSize: now.poolSize - 1, vacant: now.vacant - 1, threads: now.threads.set(w, NOBODY),
        undercut: now.undercut or not(now.closed or allowed) }
    else
      { ...now, threads: now.threads.set(w, { ...me, phase: Waiting, task: 0, timed: limited }) }

  pure def ended(st: State, w: int): State =
    looks({ ...st, done: st.done.union(Set(st.threads.get(w).task)) }, w)

  // The task in seat `w` panics, and its thread ends. While the pool needs a thread
  // there, the system starts the next one, or refuses it.
  pure def panics(st: State, w: int, systemStarts: bool): State =
    val me = st.threads.get(w)
    val left = { ...st, panicked: st.panicked.union(Set(me.task)) }
    if (st.mode == NoReplacementAfterPanic or (st.closed and st.queue.length() == 0))
      { ...left, poolSize: st.poolSize - 1, threads: st.threads.set(w, NOBODY) }
    else if (systemStarts or st.mode == RefusedThreadGoesOn)
      { ...left, newest: st.newest + 1,
        poolSize: if (st.mode == PanicCountsTwice) st.poolSize + 1 else st.poolSize,
        vacant: if (st.mode == PanicKeepsBusy) st.vacant else st.vacant + 1,
        threads: st.threads.set(w, { phase: Started, number: if (systemStarts) st.newest + 1 else me.number,
                                     task: 0, timed: false }) }
    else
      { ...left, newest: st.newest + 1, leftBehind: st.queue.length() > 0, threads: st.threads.set(w, NOBODY),
        poolSize: if (st.mode == RefusedSeatCounts) st.poolSize else st.poolSize - 1,
        vacant: if (st.mode == RefusedSeatCounts) st.vacant + 1 else st.vacant }

  // The shutdown wakes everybody. Its notice follows without the lock, but
  // nobody starts to wait in between.
  pure def close(st: State): State =
    { ...st, closed: true, queue: if (st.mode == DropQueuedOnShutdown) List() else st.queue,
      threads: SEATS.mapBy(w =>
        val me = st.threads.get(w)
        if (me.phase == Waiting and st.mode != SleepersMissShutdown) { ...me, phase: Woken } else me) }

  // ---- Actions

  def runs(w: int): bool = phaseOf(s, w) == Busy
  // Only a live handle submits: after a drop no caller holds one.
  def canSubmit: bool = not(s.dropped) and not(s.blocked) and s.next < LAST and (alive(s) < 3 or not(grows(s)))

  action submit = all { canSubmit, s' = submitted(s, true) }
  action submitRefused = all { canSubmit, not(s.closed), grows(s), s' = submitted(s, false) }
  // A running task submits to its own pool.
  action reenter(w: int): bool = all {
    canSubmit, runs(w),
    s' = if (s.mode == ReentrantExecuteBlocks) { ...s, blocked: true } else submitted(s, true),
  }
  action wake(w: int): bool = all {
    phaseOf(s, w) == Waiting, s.notices > 0, s' = moved({ ...s, notices: s.notices - 1 }, w, Woken),
  }
  action wakeNobody = all { count(s, Waiting) == 0, s.notices > 0, s' = { ...s, notices: s.notices - 1 } }
  action finish(w: int): bool = all { runs(w), not(s.blocked), s' = ended(s, w) }
  action panicIn(w: int): bool = all { runs(w), not(s.blocked), s' = panics(s, w, true) }
  action panicRefused(w: int): bool = all { runs(w), not(s.blocked), s' = panics(s, w, false) }
  action refuseLate(w: int): bool = all {
    s.mode == CountAfterSpawn, phaseOf(s, w) == Started, s' = refusedLate(s, w),
  }
  action timeOut(w: int): bool = all {
    phaseOf(s, w) == Waiting, s.threads.get(w).timed, s' = moved(s, w, TimedOut),
  }
  action look(w: int): bool = all { Set(Started, Woken, TimedOut).contains(phaseOf(s, w)), s' = looks(s, w) }
  action closePool = all { not(s.closed), s' = close(s) }
  action dropPool = all { not(s.dropped), s' = { ...close(s), dropped: true } }

  // `dropPool` closes as `closePool` does and only removes the handle, so its
  // states are among those of `closePool`. The search leaves it to the runs, and
  // `refuseLate` too, which only a broken pool has.
  action step = {
    nondet w = SEATS.oneOf()
    any {
      submit, submitRefused, reenter(w), wake(w), wakeNobody, finish(w), panicIn(w),
      panicRefused(w), timeOut(w), look(w), closePool,
    }
  }

  // ---- Invariants

  pure def setOf(tasks: List[int]): Set[int] = tasks.foldl(Set(), (acc, t) => acc.union(Set(t)))
  val held = SEATS.map(w => s.threads.get(w).task).exclude(Set(0))

  // (2) every accepted task waits, is with a thread, or has ended.
  val acceptedIsNeverLost = s.accepted == s.done.union(s.panicked).union(setOf(s.queue)).union(held)
  // (2) a task submitted after the shutdown is rejected.
  val lateTaskIsRejected = not(s.lateAccepted)
  // (1) queued work has a thread, unless the system refused the one after a panic.
  val queueHasThread = s.queue.length() == 0 or alive(s) > 0 or s.leftBehind
  // While a thread waits, each queued task has a notice or a thread on its way.
  val noMissedWake =
    count(s, Waiting) == 0 or s.queue.length() <= s.notices + count(s, Woken) + count(s, TimedOut)
  val withinLimits = alive(s) <= threadLimit(s)
  // A bounded queue never accepts more queued tasks than its capacity.
  val queueWithinCapacity = s.queueCap < 0 or s.queue.length() <= s.queueCap
  // Caller-runs happens only after bounded queue and maxPool are both full.
  val noPrematureCallerRun = not(s.prematureCallerRun)
  // An open pool handles bounded overflow on caller instead of rejecting.
  val overflowRunsOnCaller = not(s.overflowRejected)
  // A task waits only once the core is there, with the same exception.
  val growsBeforeQueueing = s.queue.length() == 0 or s.poolSize >= s.core or s.leftBehind
  // A timeout never takes a thread of the core that must stay.
  val floorIsKept = not(s.undercut)
  val countsMatch = s.poolSize == alive(s) and s.vacant == alive(s) - count(s, Busy)
  // The answer is `getActiveCount >= getPoolSize`, also without a thread.
  val throttleMatches = atFullThrottle(s) == (count(s, Busy) >= alive(s))
  // In a quiet pool, at most `core` threads (0 when `coreTimeout` is set) wait without a time limit,
  // so workers above the core floor carry a time limit and the pool can shrink back to `core`.
  val quietPoolShrinks =
    (s.queue.length() == 0 and s.notices == 0) implies
      SEATS.filter(w => phaseOf(s, w) == Waiting and not(s.threads.get(w).timed)).size()
        <= (if (s.coreTimeout) 0 else s.core)
  // (2) nobody waits after the shutdown, so every thread ends.
  val closedPoolEnds = not(s.closed) or count(s, Waiting) == 0
  // (3) a re-entrant execute does not block the pool.
  val reentryDoesNotBlock = not(s.blocked)
  // (1) a panicked thread runs no other task.
  val panickedThreadEnds =
    SEATS.forall(w => runs(w) implies s.panicked.forall(p => s.ranOn.get(p) != s.threads.get(w).number))

  val invariant = and {
    acceptedIsNeverLost, lateTaskIsRejected, queueHasThread, noMissedWake, withinLimits,
    queueWithinCapacity, noPrematureCallerRun, overflowRunsOnCaller,
    growsBeforeQueueing, floorIsKept, countsMatch, throttleMatches, quietPoolShrinks,
    closedPoolEnds, reentryDoesNotBlock, panickedThreadEnds,
  }

  // ---- Runs

  def onThread(t: int, number: int): bool =
    s.ranOn.get(t) == number and SEATS.exists(w => runs(w) and s.threads.get(w).task == t)
  // A task comes to a pool that starts a thread for it, in seat `w`.
  action submitTo(w: int): bool = submit.then(look(w))

  run newPoolHasNoThreadTest =
    initPool(Fixed, 2, true).expect(alive(s) == 0 and atFullThrottle(s) and invariant)

  // Below the core a task gets a thread of its own, also beside an idle one.
  run poolGrowsBesideAnIdleThreadTest =
    initPool(Fixed, 2, true).then(submitTo(1)).then(finish(1))
      .expect(count(s, Waiting) == 1 and not(atFullThrottle(s)) and invariant)
      .then(submitTo(2)).expect(onThread(2, 2) and alive(s) == 2 and invariant)

  run tasksWaitOnceTheCoreIsThereTest =
    initPool(Fixed, 1, true).then(submitTo(1)).then(submit).then(submit)
      .expect(alive(s) == 1 and s.queue == List(2, 3) and atFullThrottle(s) and invariant)
      .then(finish(1)).expect(onThread(2, 1) and invariant)
      .then(finish(1)).expect(onThread(3, 1) and invariant)

  run idleThreadsEndAndComeBackTest =
    initPool(Fixed, 1, true).then(submitTo(1)).then(finish(1)).then(timeOut(1)).then(look(1))
      .expect(alive(s) == 0 and atFullThrottle(s) and invariant)
      .then(submitTo(1)).expect(onThread(2, 2) and invariant)

  run coreStaysWithoutItsTimeoutTest =
    initPool(Fixed, 1, false).then(submitTo(1)).then(finish(1))
      .expect(count(s, Waiting) == 1 and not(s.threads.get(1).timed) and invariant)
      .then(submit).then(wake(1)).then(look(1)).expect(onThread(2, 1) and invariant)

  run coreOfZeroStartsOneThreadTest =
    initPool(Fixed, 0, false).then(submitTo(1)).then(submit)
      .expect(alive(s) == 1 and s.queue == List(2) and invariant)
      .then(finish(1)).then(finish(1)).then(timeOut(1)).then(look(1)).expect(alive(s) == 0 and invariant)

  // The time of the only thread is over when a task comes; its notice finds nobody.
  run timeoutMeetsATaskTest =
    initPool(Fixed, 1, true).then(submitTo(1)).then(finish(1)).then(timeOut(1)).then(submit).then(wakeNobody)
      .expect(s.queue == List(2) and invariant)
      .then(look(1)).expect(onThread(2, 1) and invariant)

  // A thread that was woken for a task another one took waits again.
  run wokenForNothingTest =
    initPool(Fixed, 2, true).then(submitTo(1)).then(submitTo(2)).then(finish(1)).then(submit).then(wake(1))
      .then(finish(2)).expect(onThread(3, 2) and invariant)
      .then(look(1)).expect(phaseOf(s, 1) == Waiting and s.vacant == 1 and invariant)

  run panicLeavesItsSeatTest =
    initPool(Fixed, 1, true).then(submitTo(1)).then(submit).then(panicIn(1))
      .expect(alive(s) == 1 and s.vacant == 1 and invariant)
      .then(look(1)).expect(onThread(2, 2) and invariant)

  // The task goes back also beside a thread that waits, and each thread keeps the
  // number that it got before the system answered.
  run refusedThreadHandsTheTaskBackTest =
    initPool(Fixed, 2, true).then(submitRefused)
      .expect(alive(s) == 0 and s.rejected == Set(1) and invariant)
      .then(submitTo(1)).expect(onThread(2, 2) and invariant)
      .then(finish(1)).then(submitRefused)
      .expect(alive(s) == 1 and s.queue == List() and s.rejected == Set(1, 3) and invariant)
      .then(submitTo(2)).expect(onThread(4, 4) and invariant)

  run refusedReplacementLeavesTheOthersTest =
    initPool(Fixed, 2, true).then(submitTo(1)).then(submitTo(2)).then(submit).then(panicRefused(1))
      .expect(alive(s) == 1 and atFullThrottle(s) and invariant)
      .then(finish(2)).expect(onThread(3, 2) and invariant)
      .then(submitTo(1)).expect(onThread(4, 4) and invariant)

  // The task that waits without a thread runs once the next one has brought a thread.
  run refusedReplacementLeavesNobodyTest =
    initPool(Fixed, 1, true).then(submitTo(1)).then(submit).then(panicRefused(1))
      .expect(alive(s) == 0 and s.queue == List(2) and atFullThrottle(s) and invariant)
      .then(submitTo(1)).expect(onThread(3, 3) and s.leftBehind and invariant)
      .then(finish(1)).expect(onThread(2, 3) and not(s.leftBehind) and invariant)

  run shutdownDrainsAndEndsTheThreadsTest =
    initPool(Fixed, 1, true).then(submitTo(1)).then(submit).then(closePool).then(submit).then(dropPool)
      .then(finish(1)).expect(onThread(2, 1) and s.rejected == Set(3) and invariant)
      .then(finish(1)).expect(alive(s) == 0 and invariant)

  run shutdownWakesTheIdleTest =
    initPool(Fixed, 2, false).then(submitTo(1)).then(submitTo(2)).then(finish(1)).then(closePool)
      .then(look(1)).then(finish(2)).expect(alive(s) == 0 and invariant)

  run shutdownMeetsAThreadThatStartsTest =
    initPool(Fixed, 1, true).then(submit).then(dropPool).then(look(1)).expect(onThread(1, 1) and invariant)
      .then(finish(1)).expect(alive(s) == 0 and s.done == Set(1) and invariant)

  run panicDuringDrainTest =
    initPool(Fixed, 1, true).then(submitTo(1)).then(submit).then(closePool).then(panicIn(1))
      .then(look(1)).expect(onThread(2, 2) and invariant)
      .then(panicIn(1)).expect(alive(s) == 0 and s.panicked == Set(1, 2) and invariant)

  run taskSubmitsToItsPoolTest =
    initPool(Fixed, 1, true).then(submitTo(1)).then(reenter(1)).then(finish(1))
      .expect(onThread(2, 1) and invariant)

  // Negative controls

  run dropQueuedOnShutdownViolatesTest =
    initPool(DropQueuedOnShutdown, 1, true).then(submitTo(1)).then(submit).then(dropPool)
      .expect(not(acceptedIsNeverLost) and not(invariant))
  run acceptAfterShutdownViolatesTest =
    initPool(AcceptAfterShutdown, 1, true).then(submitTo(1)).then(closePool).then(submit)
      .expect(s.rejected == Set() and not(lateTaskIsRejected) and not(invariant))
  run noReplacementAfterPanicViolatesTest =
    initPool(NoReplacementAfterPanic, 1, true).then(submitTo(1)).then(submit).then(panicIn(1))
      .expect(not(queueHasThread) and not(invariant))
  run reentrantExecuteBlocksViolatesTest =
    initPool(ReentrantExecuteBlocks, 1, true).then(submitTo(1)).then(reenter(1))
      .expect(not(reentryDoesNotBlock) and not(invariant))
  run expireWithoutLookViolatesTest =
    initPool(ExpireWithoutLook, 1, true).then(submitTo(1)).then(finish(1)).then(timeOut(1)).then(submit)
      .then(look(1)).expect(s.queue == List(2) and not(queueHasThread) and not(invariant))
  run silentQueueViolatesTest =
    initPool(SilentQueue, 1, true).then(submitTo(1)).then(finish(1)).then(submit)
      .expect(not(noMissedWake) and not(invariant))
  run coreExpiresViolatesTest =
    initPool(CoreExpires, 1, false).then(submitTo(1)).then(finish(1)).then(timeOut(1)).then(look(1))
      .expect(alive(s) == 0 and not(floorIsKept) and not(invariant))
  run neverExpiresViolatesTest =
    initPool(NeverExpires, 1, true).then(submitTo(1)).then(finish(1))
      .expect(not(quietPoolShrinks) and not(invariant))
  run countAfterStartViolatesTest =
    initPool(CountAfterStart, 1, true).then(submit).then(submit)
      .expect(alive(s) == 2 and not(withinLimits) and not(invariant))
  // Two tasks come before the system answers the first caller.
  run countAfterSpawnViolatesTest =
    initPool(CountAfterSpawn, 1, true).then(submit).then(submit).then(refuseLate(1))
      .expect(s.rejected == Set(1) and s.queue == List(2) and not(queueHasThread) and not(invariant))
  run sleepersMissShutdownViolatesTest =
    initPool(SleepersMissShutdown, 1, false).then(submitTo(1)).then(finish(1)).then(closePool)
      .expect(not(closedPoolEnds) and not(invariant))
  run reuseIdleBelowCoreViolatesTest =
    initPool(ReuseIdleBelowCore, 2, true).then(submitTo(1)).then(finish(1)).then(submit)
      .expect(alive(s) == 1 and not(growsBeforeQueueing) and not(invariant))
  run panicKeepsBusyViolatesTest =
    initPool(PanicKeepsBusy, 1, true).then(submitTo(1)).then(panicIn(1))
      .expect(atFullThrottle(s) and not(countsMatch) and not(throttleMatches) and not(invariant))
  run panicCountsTwiceViolatesTest =
    initPool(PanicCountsTwice, 2, true).then(submitTo(1)).then(panicIn(1))
      .expect(s.poolSize == 2 and alive(s) == 1 and not(countsMatch) and not(invariant))
  run refusedSeatCountsViolatesTest =
    initPool(RefusedSeatCounts, 1, true).then(submitTo(1)).then(panicRefused(1))
      .expect(alive(s) == 0 and not(countsMatch) and not(throttleMatches) and not(invariant))
  run refusedThreadGoesOnViolatesTest =
    initPool(RefusedThreadGoesOn, 1, true).then(submitTo(1)).then(submit).then(panicRefused(1)).then(look(1))
      .expect(onThread(2, 1) and not(panickedThreadEnds) and not(invariant))
  run refusedTaskWaitsViolatesTest =
    initPool(RefusedTaskWaits, 2, true).then(submitTo(1)).then(submitRefused)
      .expect(s.queue == List(2) and not(growsBeforeQueueing) and not(invariant))
  run emptyIsFreeViolatesTest =
    initPool(EmptyIsFree, 1, true).expect(not(throttleMatches) and not(invariant))

  run boundedQueueGrowsToMaxAndRunsOnCallerTest =
    initBoundedPool(Fixed, 1, 2, 1, false)
      .then(submitTo(1)).expect(alive(s) == 1 and onThread(1, 1) and invariant)
      .then(submit).expect(alive(s) == 1 and s.queue == List(2) and invariant)
      .then(submitTo(2)).expect(alive(s) == 2 and onThread(3, 2) and s.queue == List(2) and invariant)
      .then(submit).expect(s.callerRan == Set(4) and s.done == Set(4) and alive(s) == 2 and invariant)
      .then(closePool).then(submit).expect(s.rejected == Set(5) and invariant)

  run noGrowthPastCoreViolatesTest =
    initBoundedPool(NoGrowthPastCore, 1, 2, 1, false)
      .then(submitTo(1)).then(submit).then(submit)
      .expect(s.callerRan == Set(3) and alive(s) == 1 and not(noPrematureCallerRun) and not(invariant))

  run rejectOnOverflowViolatesTest =
    initBoundedPool(RejectOnOverflow, 1, 2, 1, false)
      .then(submitTo(1)).then(submit).then(submitTo(2)).then(submit)
      .expect(s.rejected == Set(4) and not(overflowRunsOnCaller) and not(invariant))

  run growPastMaxPoolViolatesTest =
    initBoundedPool(GrowPastMaxPool, 1, 2, 1, false)
      .then(submitTo(1)).then(submit).then(submitTo(2)).then(submit)
      .expect(alive(s) == 3 and not(withinLimits) and not(invariant))

  run queuePastCapacityViolatesTest =
    initBoundedPool(QueuePastCapacity, 1, 2, 1, false)
      .then(submitTo(1)).then(submit).then(submit)
      .expect(s.queue == List(2, 3) and not(queueWithinCapacity) and not(invariant))
}

// The replay gives the pool one input, lets every thread go on until it runs a
// task, waits, or has ended, and then compares `shown` with what it sees. It is
// apart from the model because Apalache expands every definition of a module.
module std_thread_pool_replay {
  import std_thread_pool.*

  type Observed = {
    running: Set[int], taken: int, done: Set[int], panicked: Set[int], rejected: Set[int],
    callerRan: Set[int],
    // The numbers of the threads that ran a task, and how many of them ended.
    // Which of two waiting threads takes a task is the platform's choice.
    threads: Set[int], ended: int,
    // The answer of `is_at_full_throttle`, which nobody can ask after a drop.
    full: bool,
  }

  // Whether the keep-alive time is over before the next input comes.
  var passes: bool
  var shown: Observed

  pure def ranBy(st: State): Set[int] = TASKS.map(t => st.ranOn.get(t)).exclude(Set(0))
  pure def numbersIn(st: State, phase: Phase): Set[int] =
    SEATS.filter(w => phaseOf(st, w) == phase).map(w => st.threads.get(w).number)

  pure def observe(st: State): Observed = {
    running: SEATS.filter(w => phaseOf(st, w) == Busy).map(w => st.threads.get(w).task),
    taken: st.accepted.size(), done: st.done, panicked: st.panicked, rejected: st.rejected,
    callerRan: st.callerRan,
    threads: ranBy(st), ended: ranBy(st).exclude(SEATS.map(w => st.threads.get(w).number)).size(),
    full: st.dropped or atFullThrottle(st),
  }

  pure def goesOn(st: State, w: int, timesOut: bool): State =
    val told =
      if (phaseOf(st, w) == Waiting and st.notices > 0) moved({ ...st, notices: st.notices - 1 }, w, Woken) else st
    val after = if (Set(Started, Woken).contains(phaseOf(told, w))) looks(told, w) else told
    if (timesOut and phaseOf(after, w) == Waiting and after.threads.get(w).timed) looks(moved(after, w, TimedOut), w)
    else after

  pure def settle(st: State, timesOut: bool): State =
    { ...goesOn(goesOn(goesOn(st, 1, timesOut), 2, timesOut), 3, timesOut), notices: 0 }

  action startMode(mode: Mode): bool = {
    nondet core = Set(0, 1, 2).oneOf()
    nondet queueCap = Set(-1, 1).oneOf()
    nondet maxPool = (if (queueCap < 0) Set(limitOf(core)) else Set(limitOf(core), 2)).oneOf()
    nondet coreTimeout = Set(true, false).oneOf()
    nondet timesOut = (if (coreTimeout) Set(true, false) else Set(true)).oneOf()
    val st = poolWithBounded(mode, core, maxPool, queueCap, coreTimeout, 0, 0)
    all {
      s' = st,
      passes' = timesOut,
      shown' = observe(st),
    }
  }

  action start = startMode(Fixed)
  // The broken modes that differ between two inputs. The other five need a
  // thread that the system refuses, or a task that comes during a timeout.
  action startBroken = {
    nondet mode = Set(
      DropQueuedOnShutdown, AcceptAfterShutdown, NoReplacementAfterPanic, ReentrantExecuteBlocks,
      SilentQueue, CoreExpires, NeverExpires, CountAfterStart,
      SleepersMissShutdown, ReuseIdleBelowCore, PanicKeepsBusy, PanicCountsTwice, EmptyIsFree,
      NoGrowthPastCore, RejectOnOverflow, GrowPastMaxPool, QueuePastCapacity,
    ).oneOf()
    startMode(mode)
  }

  action becomes(st: State): bool = {
    val after = settle(st, passes)
    all { s' = after, passes' = passes, shown' = observe(after) }
  }

  // The replay cannot tell which of two waiting threads takes a task, unless one
  // of them replaced a panicked thread and has not run a task yet.
  def sleepersAlike: bool =
    numbersIn(s, Waiting).size() <= 1 or numbersIn(s, Waiting).subseteq(ranBy(s))
  def seatOf(t: int): int = if (s.threads.get(1).task == t) 1 else if (s.threads.get(2).task == t) 2 else 3
  def again: State = if (s.mode == ReentrantExecuteBlocks) { ...s, blocked: true } else submitted(s, true)

  action replaySubmit = all { canSubmit, grows(s) or sleepersAlike, becomes(submitted(s, true)) }
  // Two tasks come before the first one has reached a thread. When the queue is
  // bounded, require no waiting thread so an idle worker cannot race the second
  // submission and change whether the queue is full.
  action replayBurst = all {
    canSubmit, s.next + 1 < LAST, s.queueCap < 0 or count(s, Waiting) == 0,
    becomes(submitted(submitted(s, true), true)),
  }
  // The running task `t` submits the next one.
  action replayReenter = {
    nondet t = shown.running.oneOf()
    all { canSubmit, grows(s) or sleepersAlike, becomes(again) }
  }
  // It submits the next one and ends at once, as an actor that tells itself does.
  action replayRepeat = {
    nondet t = shown.running.oneOf()
    all {
      canSubmit, grows(s) or numbersIn(s, Waiting).subseteq(ranBy(s)),
      becomes(if (s.mode == ReentrantExecuteBlocks) again else ended(again, seatOf(t))),
    }
  }
  action replayFinish = {
    nondet t = shown.running.oneOf()
    all { not(s.blocked), becomes(ended(s, seatOf(t))) }
  }
  action replayPanic = {
    nondet t = shown.running.oneOf()
    all { not(s.blocked), becomes(panics(s, seatOf(t), true)) }
  }
  // The keep-alive time passes several times, and the core stays.
  action replayStay = all { passes, count(s, Waiting) > 0, becomes(s) }
  // Which walks close their pool early: see the head of this file.
  def mayClose: bool = s.next > 3 or (s.next == 0 and s.core == 0 and not(s.coreTimeout))
  action replayClose = all { mayClose, not(s.closed), becomes(close(s)) }
  action replayDrop = all { mayClose, not(s.dropped), becomes({ ...close(s), dropped: true }) }

  action replayStep = any {
    replaySubmit, replayBurst, replayReenter, replayRepeat, replayFinish, replayPanic,
    replayStay, replayClose, replayDrop,
  }
}
