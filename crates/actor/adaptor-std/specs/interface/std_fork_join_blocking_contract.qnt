// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// Public contract of managed blocking thread compensation for `ForkJoinExecutor`
// (`crates/actor/adaptor-std/src/thread_pool/managed_blocking.rs`,
// `crates/actor/adaptor-std/src/thread_pool/fork_join_config.rs`,
// `crates/actor/adaptor-std/src/thread_pool/fork_join_executor.rs`) (#2715).
//
// Pekko v2.0.0, actor/src/main/scala/org/apache/pekko, and
// actor/src/main/resources/reference.conf:
//   - dispatch/ThreadPoolBuilder.scala:214-232 (`PekkoManagedBlocker`,
//     `PekkoForkJoinWorkerThread.blockOn`) enters a managed blocking section on
//     a fork-join worker thread so the pool can compensate parallelism while the
//     worker is blocked, and leaves the section when the thunk returns or throws.
//   - dispatch/ForkJoinExecutorConfigurator.scala:26-59, 108-183
//     (`resolveMinimumRunnable`, `PekkoForkJoinPool`,
//     `ForkJoinExecutorServiceFactory`) configures `parallelism`,
//     `maximum-pool-size`, and `minimum-runnable` (`0` disables compensation).
//     `resolveMinimumRunnable` (39-45) turns the default of `-1`
//     (reference.conf:514) into `min(8, max(1, parallelism / 2))` on JDK 25+.
//   - dispatch/ForkJoinExecutorConfigurator.scala:72 (`atFullThrottle`) compares
//     the active threads with the configured parallelism.
//   - dispatch/ForkJoinPoolConstants.scala:21-22 sets `MaxCap = 0x7FFF` and
//     `DefaultKeepAliveMillis = 60000`.
//   - reference.conf:476-514 defines `fork-join-executor.maximum-pool-size` and
//     `fork-join-executor.minimum-runnable`.
//
// Public contract (observed through `ForkJoinConfig`, `ForkJoinExecutor`,
// `blocking`, and `DispatcherExecutor`):
//   - When no worker is inside `blocking`, at most `parallelism` tasks run
//     concurrently.
//   - When workers enter `blocking` and `minimum_runnable > 0`, the pool raises
//     its effective worker limit to
//     `min(max_pool_size, max(parallelism, blocked + min(minimum_runnable, parallelism)))`
//     so waiting tasks run on compensating workers without deadlock or starvation.
//   - Setting `minimum_runnable = 0` disables compensation entirely. A pool whose
//     configuration names no number uses `min(8, max(1, parallelism / 2))`.
//   - The pool is at full throttle while at least `parallelism` workers run a task
//     outside `blocking`. A blocked worker is not active.
//   - Nested `blocking` calls on the same worker thread count as a single blocked
//     worker until the outermost blocking section exits.
//   - Exiting `blocking` (normally or via panic unwind) restores the blocked
//     count and target parallelism; surplus compensating workers retire instead
//     of claiming new tasks above the restored limit.
//   - `shutdown` rejects subsequent submissions, drains already accepted tasks
//     (compensating blocked workers if needed), and terminates all worker threads
//     once all tasks have completed or unwound.
//
// Rust-specific transitions with no upstream counterpart:
//   (1) in-flight / deferred : entering/exiting `blocking` while tasks wait or
//       arrive concurrently, nested `blocking` depth, and panic unwind restoring
//       blocking state through an RAII drop guard.
//   (2) shutdown / Drop before completion : `closePool` while workers are
//       blocked with waiting tasks still queued.
//   (3) re-entry : a running worker submits a child task to its own pool and
//       immediately enters `blocking` (`forkAndBlock`).
//
// Broken modes (negative controls):
//   NoCompensation         : entering `blocking` does not raise the worker cap
//   UnboundedCompensation  : ignores `maxPool` cap during compensation
//   IgnoreMinRunnableZero  : compensates even when `minRunnable == 0`
//   LeakBlockOnPanic       : panic inside `blocking` fails to decrement `blocked`
//   DoubleCountNestedBlock : nested `blocking` increments `blocked` twice
//   NoSurplusRetirement    : cap never shrinks after `blocking` exits
//   AcceptAfterShutdown    : accepts submissions after `shutdown`
//   BlockedCountsAsActive  : full throttle compares all workers with the raised limit
//   DefaultRunnableOfOne   : the default `minimum_runnable` is 1 for every parallelism
module std_fork_join_blocking_contract {
  type Mode =
    | Fixed
    | NoCompensation
    | UnboundedCompensation
    | IgnoreMinRunnableZero
    | LeakBlockOnPanic
    | DoubleCountNestedBlock
    | NoSurplusRetirement
    | AcceptAfterShutdown
    | BlockedCountsAsActive
    | DefaultRunnableOfOne

  type State = {
    mode: Mode,
    parallelism: int,
    maxPool: int,
    minRunnable: int,
    // Effective active capacity tracked by the pool (diverges in NoSurplusRetirement).
    highWaterCap: int,
    runningCount: int,
    blockedCount: int,
    // Real number of distinct workers currently inside `blocking` (ghost for Leak/DoubleCount).
    actualBlocked: int,
    nestedCount: int,
    waitingCount: int,
    acceptedCount: int,
    completedCount: int,
    panickedCount: int,
    rejectedCount: int,
    closed: bool,
    allThreadsExited: bool,
    // The answer of `is_at_full_throttle`.
    fullThrottle: bool,
    // Whether the configuration names neither a pool size nor a runnable minimum.
    usesDefaults: bool,
    // Ghosts for contract invariants.
    acceptedAfterClose: bool,
    overCap: bool,
    starvedWhileCompensable: bool,
    leakedBlock: bool,
    surplusClaimed: bool,
  }

  pure val MAX_ACCEPTED = 9

  // `ForkJoinPoolConstants.MaxCap` (`ForkJoinPoolConstants.scala:21`).
  pure val DEFAULT_MAX_POOL = 32767

  // `resolveMinimumRunnable` for `-1` on JDK 25+
  // (`ForkJoinExecutorConfigurator.scala:39-45`).
  pure def defaultMinimumRunnable(parallelism: int): int =
    val half = parallelism / 2
    if (half < 1) 1 else if (half > 8) 8 else half

  // `atFullThrottle` (`ForkJoinExecutorConfigurator.scala:72`).
  pure def atFullThrottle(active: int, parallelism: int): bool =
    active >= parallelism

  pure def effectiveLimit(parallelism: int, maxPool: int, minRunnable: int, blocked: int): int =
    val effMin = if (minRunnable < parallelism) minRunnable else parallelism
    if (blocked == 0 or effMin == 0)
      parallelism
    else
      val target = if (parallelism >= blocked + effMin) parallelism else blocked + effMin
      if (target <= maxPool) target else maxPool

  pure def modeLimit(st: State): int =
    val trueCap = effectiveLimit(st.parallelism, st.maxPool, st.minRunnable, st.blockedCount)
    if (st.mode == NoCompensation)
      st.parallelism
    else if (st.mode == UnboundedCompensation)
      val effMin = if (st.minRunnable < st.parallelism) st.minRunnable else st.parallelism
      if (st.blockedCount == 0 or effMin == 0) st.parallelism
      else if (st.parallelism >= st.blockedCount + effMin) st.parallelism
      else st.blockedCount + effMin
    else if (st.mode == IgnoreMinRunnableZero)
      effectiveLimit(st.parallelism, st.maxPool, if (st.minRunnable == 0) 1 else st.minRunnable, st.blockedCount)
    else if (st.mode == NoSurplusRetirement)
      if (trueCap > st.highWaterCap) trueCap else st.highWaterCap
    else
      trueCap

  pure def settle(st: State): State =
    val cap = modeLimit(st)
    val trueCap = effectiveLimit(st.parallelism, st.maxPool, st.minRunnable, st.actualBlocked)
    val inFlight = st.runningCount + st.actualBlocked
    val free = if (cap > inFlight) cap - inFlight else 0
    val started = if (st.waitingCount <= free) st.waitingCount else free
    val nextRunning = st.runningCount + started
    val nextWaiting = st.waitingCount - started
    val nextInFlight = nextRunning + st.actualBlocked
    val nextHighWater = if (cap > st.highWaterCap) cap else st.highWaterCap
    val exited = st.closed and nextRunning == 0 and st.actualBlocked == 0 and nextWaiting == 0
    val starved = nextWaiting > 0 and nextInFlight < trueCap
    val exceededMax = nextInFlight > st.maxPool
    val claimedSurplus = started > 0 and nextInFlight > trueCap
    val full =
      if (st.mode == BlockedCountsAsActive) nextInFlight >= cap
      else atFullThrottle(nextRunning, st.parallelism)
    {
      ...st,
      highWaterCap: nextHighWater,
      runningCount: nextRunning,
      waitingCount: nextWaiting,
      allThreadsExited: exited,
      fullThrottle: full,
      overCap: st.overCap or exceededMax,
      starvedWhileCompensable: st.starvedWhileCompensable or starved,
      surplusClaimed: st.surplusClaimed or claimedSurplus,
    }

  pure def initState(mode: Mode, parallelism: int, maxPool: int, minRunnable: int): State = {
    mode: mode,
    parallelism: parallelism,
    maxPool: maxPool,
    minRunnable: minRunnable,
    highWaterCap: parallelism,
    runningCount: 0,
    blockedCount: 0,
    actualBlocked: 0,
    nestedCount: 0,
    waitingCount: 0,
    acceptedCount: 0,
    completedCount: 0,
    panickedCount: 0,
    rejectedCount: 0,
    closed: false,
    allThreadsExited: false,
    fullThrottle: false,
    usesDefaults: false,
    acceptedAfterClose: false,
    overCap: false,
    starvedWhileCompensable: false,
    leakedBlock: false,
    surplusClaimed: false,
  }

  pure def doSubmit(st: State): State =
    if (st.closed and st.mode != AcceptAfterShutdown)
      settle({ ...st, rejectedCount: st.rejectedCount + 1 })
    else
      settle({
        ...st,
        acceptedCount: st.acceptedCount + 1,
        waitingCount: st.waitingCount + 1,
        acceptedAfterClose: st.acceptedAfterClose or st.closed,
      })

  pure def doEnterBlock(st: State): State =
    settle({
      ...st,
      runningCount: st.runningCount - 1,
      blockedCount: st.blockedCount + 1,
      actualBlocked: st.actualBlocked + 1,
    })

  pure def doEnterNestedBlock(st: State): State =
    val extra = if (st.mode == DoubleCountNestedBlock) 1 else 0
    settle({
      ...st,
      nestedCount: st.nestedCount + 1,
      blockedCount: st.blockedCount + extra,
      leakedBlock: st.leakedBlock or (extra > 0),
    })

  pure def doExitNestedBlock(st: State): State =
    val dropExtra = if (st.mode == DoubleCountNestedBlock and st.blockedCount > st.actualBlocked) 1 else 0
    settle({
      ...st,
      nestedCount: st.nestedCount - 1,
      blockedCount: st.blockedCount - dropExtra,
    })

  pure def doExitBlock(st: State): State =
    settle({
      ...st,
      runningCount: st.runningCount + 1,
      blockedCount: st.blockedCount - 1,
      actualBlocked: st.actualBlocked - 1,
    })

  pure def doForkAndBlock(st: State): State =
    val submitted = doSubmit(st)
    if (st.closed and st.mode != AcceptAfterShutdown)
      doEnterBlock(submitted)
    else
      doEnterBlock(submitted)

  pure def doPanicInBlock(st: State): State =
    val kept = if (st.mode == LeakBlockOnPanic) 0 else 1
    settle({
      ...st,
      blockedCount: st.blockedCount - kept,
      actualBlocked: st.actualBlocked - 1,
      panickedCount: st.panickedCount + 1,
      leakedBlock: st.leakedBlock or (kept == 0),
    })

  pure def doFinish(st: State): State =
    settle({
      ...st,
      runningCount: st.runningCount - 1,
      completedCount: st.completedCount + 1,
    })

  pure def doClose(st: State): State =
    settle({ ...st, closed: true })

  var s: State

  action startConfig(mode: Mode, parallelism: int, maxPool: int, minRunnable: int): bool =
    s' = initState(mode, parallelism, maxPool, minRunnable)

  action start = {
    nondet parallelism = Set(1, 2).oneOf()
    nondet maxPool = Set(2, 3).oneOf()
    nondet minRunnable = Set(0, 1).oneOf()
    all {
      maxPool >= parallelism,
      startConfig(Fixed, parallelism, maxPool, minRunnable),
    }
  }

  action startDefaultsOf(mode: Mode, parallelism: int, minRunnable: int): bool =
    s' = { ...initState(mode, parallelism, DEFAULT_MAX_POOL, minRunnable), usesDefaults: true }

  action startDefaults = startDefaultsOf(Fixed, 4, defaultMinimumRunnable(4))
  action startDefaultRunnableOfOne = startDefaultsOf(DefaultRunnableOfOne, 4, 1)
  action startTwoWorkers = startConfig(Fixed, 2, 3, 1)
  action startBlockedCountsAsActive = startConfig(BlockedCountsAsActive, 2, 3, 1)
  action startCompensating = startConfig(Fixed, 1, 3, 1)
  action startDisabled = startConfig(Fixed, 1, 3, 0)
  action startNoCompensation = startConfig(NoCompensation, 1, 3, 1)
  action startUnboundedCompensation = startConfig(UnboundedCompensation, 1, 2, 1)
  action startIgnoreMinRunnableZero = startConfig(IgnoreMinRunnableZero, 1, 3, 0)
  action startLeakBlockOnPanic = startConfig(LeakBlockOnPanic, 1, 3, 1)
  action startDoubleCountNestedBlock = startConfig(DoubleCountNestedBlock, 1, 3, 1)
  action startNoSurplusRetirement = startConfig(NoSurplusRetirement, 1, 3, 1)
  action startAcceptAfterShutdown = startConfig(AcceptAfterShutdown, 1, 3, 1)

  action init = start

  action submitOutside = all {
    s.acceptedCount + s.rejectedCount < MAX_ACCEPTED,
    s' = doSubmit(s),
  }

  action enterBlock = all {
    s.runningCount > 0,
    s' = doEnterBlock(s),
  }

  action forkAndBlock = all {
    s.runningCount > 0,
    s.acceptedCount + s.rejectedCount < MAX_ACCEPTED,
    s' = doForkAndBlock(s),
  }

  action enterNestedBlock = all {
    s.actualBlocked > s.nestedCount,
    s' = doEnterNestedBlock(s),
  }

  action exitNestedBlock = all {
    s.nestedCount > 0,
    s' = doExitNestedBlock(s),
  }

  action exitBlock = all {
    s.actualBlocked > s.nestedCount,
    s' = doExitBlock(s),
  }

  action panicInBlock = all {
    s.actualBlocked > s.nestedCount,
    s' = doPanicInBlock(s),
  }

  action finish = all {
    s.runningCount > 0,
    s' = doFinish(s),
  }

  action closePool = all {
    not(s.closed),
    s.acceptedCount >= 2,
    s' = doClose(s),
  }

  action step = any {
    submitOutside,
    enterBlock,
    forkAndBlock,
    enterNestedBlock,
    exitNestedBlock,
    exitBlock,
    panicInBlock,
    finish,
    closePool,
  }

  // Focused action mix that exercises compensation, exit, retirement, and resubmission.
  action retireStep = any {
    submitOutside,
    forkAndBlock,
    exitBlock,
    finish,
  }

  // Focused action mix that blocks enough workers to reach the runnable minimum.
  action compensateStep = any {
    submitOutside,
    forkAndBlock,
  }

  // ---- Invariants

  // Every accepted task is running, blocked, waiting, completed, or panicked.
  val tasksConserved =
    s.acceptedCount == s.runningCount + s.actualBlocked + s.waitingCount + s.completedCount + s.panickedCount

  // In-flight workers never exceed `maxPool`.
  val boundedByMaxPool = not(s.overCap) and (s.runningCount + s.actualBlocked <= s.maxPool)

  // While waiting tasks exist and compensation can provide another worker, tasks do not starve.
  val noStarvationWhileCompensable = not(s.starvedWhileCompensable)

  // Block count tracks distinct blocked workers accurately across nesting and panics.
  val blockCountExact = not(s.leakedBlock) and (s.blockedCount == s.actualBlocked)

  // Target parallelism is restored after blocking exits: no task starts above effective limit.
  val surplusNotClaimed = not(s.surplusClaimed)

  // Submissions after shutdown are rejected.
  val shutdownRejectsLate = not(s.acceptedAfterClose)

  // When closed with no remaining tasks, all threads exit.
  val cleanShutdownExit =
    s.allThreadsExited == (s.closed and s.runningCount == 0 and s.actualBlocked == 0 and s.waitingCount == 0)

  // Full throttle counts the workers that run outside `blocking`.
  val fullThrottleIgnoresBlocked = s.fullThrottle == (s.runningCount >= s.parallelism)

  // While work waits, a pool of default settings keeps half of its parallelism,
  // at least one and at most eight workers, runnable.
  val defaultKeepsHalfRunnable =
    (s.usesDefaults and s.waitingCount > 0) implies
      (s.runningCount >= 8 or (s.runningCount >= 1 and 2 * s.runningCount + 1 >= s.parallelism))

  val invariant = and {
    tasksConserved,
    boundedByMaxPool,
    noStarvationWhileCompensable,
    blockCountExact,
    surplusNotClaimed,
    shutdownRejectsLate,
    cleanShutdownExit,
    fullThrottleIgnoresBlocked,
    defaultKeepsHalfRunnable,
  }

  // ---- Positive Runs

  run forkAndBlockCompensatesWithoutDeadlockTest =
    startCompensating
      .then(submitOutside)
      .expect(s.runningCount == 1 and s.waitingCount == 0 and invariant)
      .then(forkAndBlock)
      .expect(s.blockedCount == 1 and s.runningCount == 1 and s.waitingCount == 0 and invariant)
      .then(finish)
      .expect(s.blockedCount == 1 and s.runningCount == 0 and s.completedCount == 1 and invariant)
      .then(exitBlock)
      .then(finish)
      .expect(s.completedCount == 2 and s.runningCount == 0 and invariant)

  run boundedByMaxPoolTest =
    startCompensating
      .then(submitOutside)
      .then(forkAndBlock)
      .then(forkAndBlock)
      .then(forkAndBlock)
      .expect(s.blockedCount == 3 and s.runningCount == 0 and s.waitingCount == 1 and invariant)
      .then(exitBlock)
      .then(finish)
      .expect(s.blockedCount == 2 and s.runningCount == 1 and s.waitingCount == 0 and invariant)

  run nestedBlockingCountsOnceAndPanicRestoresTest =
    startCompensating
      .then(submitOutside)
      .then(submitOutside)
      .then(submitOutside)
      .then(enterBlock)
      .expect(s.blockedCount == 1 and s.runningCount == 1 and s.waitingCount == 1 and invariant)
      .then(enterNestedBlock)
      .expect(s.blockedCount == 1 and s.nestedCount == 1 and s.runningCount == 1 and s.waitingCount == 1 and invariant)
      .then(exitNestedBlock)
      .then(panicInBlock)
      .expect(s.blockedCount == 0 and s.panickedCount == 1 and s.runningCount == 1 and s.waitingCount == 1 and invariant)
      .then(finish)
      .expect(s.runningCount == 1 and s.waitingCount == 0 and invariant)

  run minimumRunnableZeroDisablesCompensationTest =
    startDisabled
      .then(submitOutside)
      .then(forkAndBlock)
      .expect(s.blockedCount == 1 and s.runningCount == 0 and s.waitingCount == 1 and invariant)
      .then(exitBlock)
      .then(finish)
      .expect(s.runningCount == 1 and s.waitingCount == 0 and invariant)

  run shutdownDrainsBlockedTasksAndExitsTest =
    startCompensating
      .then(submitOutside)
      .then(submitOutside)
      .then(closePool)
      .then(submitOutside)
      .expect(s.rejectedCount == 1 and s.waitingCount == 1 and invariant)
      .then(enterBlock)
      .expect(s.blockedCount == 1 and s.runningCount == 1 and s.waitingCount == 0 and invariant)
      .then(finish)
      .then(exitBlock)
      .then(finish)
      .expect(s.allThreadsExited and s.completedCount == 2 and invariant)

  run surplusRetiresAfterExitBlockTest =
    startCompensating
      .then(submitOutside)
      .then(forkAndBlock)
      .then(exitBlock)
      .then(finish)
      .then(submitOutside)
      .expect(s.runningCount == 1 and s.waitingCount == 1 and invariant)

  run fullThrottleIgnoresBlockedWorkersTest =
    startTwoWorkers
      .then(submitOutside)
      .expect(not(s.fullThrottle) and invariant)
      .then(submitOutside)
      .expect(s.fullThrottle and invariant)
      .then(enterBlock)
      .expect(s.blockedCount == 1 and s.runningCount == 1 and not(s.fullThrottle) and invariant)
      .then(exitBlock)
      .expect(s.fullThrottle and invariant)

  // `ForkJoinExecutorConfiguratorSpec.scala:101-108`.
  run defaultMinimumRunnableFollowsParallelismTest =
    startDefaults
      .expect(and {
        defaultMinimumRunnable(1) == 1,
        defaultMinimumRunnable(2) == 1,
        defaultMinimumRunnable(4) == 2,
        defaultMinimumRunnable(8) == 4,
        defaultMinimumRunnable(16) == 8,
        defaultMinimumRunnable(64) == 8,
      })
      .then(3.reps(_ => submitOutside))
      .then(3.reps(_ => forkAndBlock))
      .expect(s.blockedCount == 3 and s.runningCount == 2 and s.waitingCount == 1 and invariant)

  // ---- Negative Controls

  run noCompensationViolatesTest =
    startNoCompensation
      .then(submitOutside)
      .then(forkAndBlock)
      .expect(s.runningCount == 0 and s.waitingCount == 1 and not(noStarvationWhileCompensable) and not(invariant))

  run unboundedCompensationViolatesTest =
    startUnboundedCompensation
      .then(submitOutside)
      .then(forkAndBlock)
      .then(forkAndBlock)
      .expect(s.runningCount == 1 and s.blockedCount == 2 and not(boundedByMaxPool) and not(invariant))

  run ignoreMinRunnableZeroViolatesTest =
    startIgnoreMinRunnableZero
      .then(submitOutside)
      .then(forkAndBlock)
      .expect(s.runningCount == 1 and s.waitingCount == 0 and not(surplusNotClaimed) and not(invariant))

  run leakBlockOnPanicViolatesTest =
    startLeakBlockOnPanic
      .then(submitOutside)
      .then(enterBlock)
      .then(panicInBlock)
      .expect(s.blockedCount == 1 and s.actualBlocked == 0 and not(blockCountExact) and not(invariant))

  run doubleCountNestedBlockViolatesTest =
    startDoubleCountNestedBlock
      .then(submitOutside)
      .then(submitOutside)
      .then(submitOutside)
      .then(enterBlock)
      .then(enterNestedBlock)
      .expect(s.blockedCount == 2 and s.runningCount == 2 and not(blockCountExact) and not(invariant))

  run noSurplusRetirementViolatesTest =
    startNoSurplusRetirement
      .then(submitOutside)
      .then(forkAndBlock)
      .then(exitBlock)
      .then(finish)
      .then(submitOutside)
      .expect(s.runningCount == 2 and s.waitingCount == 0 and not(surplusNotClaimed) and not(invariant))

  run acceptAfterShutdownViolatesTest =
    startAcceptAfterShutdown
      .then(submitOutside)
      .then(submitOutside)
      .then(closePool)
      .then(submitOutside)
      .expect(s.rejectedCount == 0 and not(shutdownRejectsLate) and not(invariant))

  run blockedCountsAsActiveViolatesTest =
    startBlockedCountsAsActive
      .then(submitOutside)
      .then(submitOutside)
      .then(enterBlock)
      .expect(s.runningCount == 1 and s.fullThrottle and not(fullThrottleIgnoresBlocked) and not(invariant))

  run defaultRunnableOfOneViolatesTest =
    startDefaultRunnableOfOne
      .then(3.reps(_ => submitOutside))
      .then(3.reps(_ => forkAndBlock))
      .expect(s.runningCount == 1 and s.waitingCount == 2 and not(defaultKeepsHalfRunnable) and not(invariant))
}

// The proof by induction that `quint verify` checks, for walks of any length.
// A walk starts with a new pool, or in any state that keeps `kept`, and makes
// one step from there. `kept` holds in every new pool and after every such step,
// so the contract holds after any number of steps.
module std_fork_join_blocking_induction {
  import std_fork_join_blocking_contract as pool

  // Whether the state is still the freely chosen one.
  var isAnywhere: bool

  // The configurations of `start` and the one of `startDefaults`.
  pure val DEFAULTS =
    { parallelism: 4, maxPool: pool::DEFAULT_MAX_POOL, minRunnable: pool::defaultMinimumRunnable(4), usesDefaults: true }
  pure val CONFIGS = Set(
    { parallelism: 1, maxPool: 2, minRunnable: 0, usesDefaults: false },
    { parallelism: 1, maxPool: 2, minRunnable: 1, usesDefaults: false },
    { parallelism: 1, maxPool: 3, minRunnable: 0, usesDefaults: false },
    { parallelism: 1, maxPool: 3, minRunnable: 1, usesDefaults: false },
    { parallelism: 2, maxPool: 2, minRunnable: 0, usesDefaults: false },
    { parallelism: 2, maxPool: 2, minRunnable: 1, usesDefaults: false },
    { parallelism: 2, maxPool: 3, minRunnable: 0, usesDefaults: false },
    { parallelism: 2, maxPool: 3, minRunnable: 1, usesDefaults: false },
    DEFAULTS,
  )

  // At most `MAX_ACCEPTED` workers block, and each raises the limit by one.
  pure val MAX_CAP = 4 + pool::MAX_ACCEPTED

  // What the contract leaves unsaid about a pool. The bounds are also those of
  // the ranges in `anywhere`, so that `anywhere` reaches every state of `kept`.
  val wellFormed = and {
    pool::s.mode == pool::Fixed,
    CONFIGS.contains({
      parallelism: pool::s.parallelism,
      maxPool: pool::s.maxPool,
      minRunnable: pool::s.minRunnable,
      usesDefaults: pool::s.usesDefaults,
    }),
    pool::s.highWaterCap >= pool::s.parallelism,
    pool::s.highWaterCap <= pool::s.maxPool,
    pool::s.highWaterCap <= MAX_CAP,
    pool::s.runningCount >= 0,
    pool::s.nestedCount >= 0,
    pool::s.nestedCount <= pool::s.actualBlocked,
    pool::s.waitingCount >= 0,
    pool::s.completedCount >= 0,
    pool::s.panickedCount >= 0,
    pool::s.rejectedCount >= 0,
    pool::s.acceptedCount + pool::s.rejectedCount <= pool::MAX_ACCEPTED,
  }

  val kept = pool::invariant and wellFormed

  // The fields that `pool::invariant` ties to others by an equation take the
  // value of that equation, and every other field is free.
  action anywhere = {
    nondet config = CONFIGS.oneOf()
    nondet highWaterCap = 1.to(MAX_CAP).oneOf()
    nondet running = 0.to(pool::MAX_ACCEPTED).oneOf()
    nondet blocked = 0.to(pool::MAX_ACCEPTED).oneOf()
    nondet nested = 0.to(pool::MAX_ACCEPTED).oneOf()
    nondet waiting = 0.to(pool::MAX_ACCEPTED).oneOf()
    nondet completed = 0.to(pool::MAX_ACCEPTED).oneOf()
    nondet panicked = 0.to(pool::MAX_ACCEPTED).oneOf()
    nondet rejected = 0.to(pool::MAX_ACCEPTED).oneOf()
    nondet closed = Bool.oneOf()
    pool::s' = {
      mode: pool::Fixed,
      parallelism: config.parallelism,
      maxPool: config.maxPool,
      minRunnable: config.minRunnable,
      highWaterCap: highWaterCap,
      runningCount: running,
      blockedCount: blocked,
      actualBlocked: blocked,
      nestedCount: nested,
      waitingCount: waiting,
      acceptedCount: running + blocked + waiting + completed + panicked,
      completedCount: completed,
      panickedCount: panicked,
      rejectedCount: rejected,
      closed: closed,
      allThreadsExited: closed and running == 0 and blocked == 0 and waiting == 0,
      fullThrottle: running >= config.parallelism,
      usesDefaults: config.usesDefaults,
      acceptedAfterClose: false,
      overCap: false,
      starvedWhileCompensable: false,
      leakedBlock: false,
      surplusClaimed: false,
    }
  }

  action init = any {
    all { isAnywhere' = false, pool::start },
    all { isAnywhere' = false, pool::startDefaults },
    all { isAnywhere' = true, anywhere },
  }

  action step = all { isAnywhere, kept, isAnywhere' = false, pool::step }

  // `isAnywhere or kept`, in the form that Apalache splits into the parts of
  // the invariant.
  val invariant = (if (isAnywhere) Set() else Set(true)).forall(_ => kept)
}
