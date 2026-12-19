// spec-kind: interface
// Clean-room specification of the parallel executor lifecycle, system
// termination settling, fatal delivery state machine, and per-actor
// CallingThread locking (#1224, #2179).
//
// Pekko v2.0.0 upstream contracts:
// - actor/src/main/scala/org/apache/pekko/dispatch/Dispatcher.scala:146-171
//   (`registerForExecution`: per-mailbox scheduling, independent actors run in parallel)
// - actor/src/main/scala/org/apache/pekko/dispatch/Mailbox.scala:255-272
//   (`run`: per-actor mutual exclusion, idle transition and re-register in finally)
// - actor/src/main/scala/org/apache/pekko/actor/ActorSystem.scala:1335-1363
//   (`TerminationCallbacks`: reverse-order callback execution before `terminationFuture`
//   completes; registration after close is rejected)
// - testkit/src/main/scala/org/apache/pekko/testkit/CallingThreadDispatcher.scala:144-160,
//   183-191, 209-221, 232-246, 310-336
//   (per-actor `ctdLock`: same-thread reentry enqueues only; another thread running
//   the same actor waits/retries; unrelated actors never block or defer each other)
//
// State variables are kept as flat scalars so Apalache verifies within the
// 48-second budget (80% of the 60-second CI guideline).
module parallel_executor_lifecycle {
  pure val threads = Set(1, 2)
  pure val actors = Set(1, 2)

  // System end states.
  pure val END_ACTIVE = 0
  pure val END_RESERVED = 1
  pure val END_REQUESTED = 2
  pure val END_TERMINATING = 3
  pure val END_FINISH_READY = 4
  pure val END_TERMINATED = 5

  // Fatal delivery states (Idle -> Escaped -> Handling -> ShutdownRequested -> Handling -> Idle).
  pure val FATAL_IDLE = 0
  pure val FATAL_ESCAPED = 1
  pure val FATAL_HANDLING = 2
  pure val FATAL_SHUTDOWN_REQUESTED = 3

  // Pure decision outcomes for TerminationSettleDecision (Lean target: TerminationSettle).
  pure val SETTLE_IDLE = 0
  pure val SETTLE_DRIVE_FATAL = 1
  pure val SETTLE_FINISH_SYSTEM = 2
  pure val SETTLE_ADVANCE_END = 3

  // Pure decision outcomes for CallingThreadLockDecision (Lean target: CallingThreadLock).
  pure val CT_ENQUEUE_ONLY = 0
  pure val CT_ACQUIRE_AND_PROCESS = 1
  pure val CT_WAIT_AND_RETRY = 2
  pure val CT_DONE = 3

  // Child spawn outcome for distinguishing self-hook refusal vs unrelated actor success.
  pure val SPAWN_NONE = 0
  pure val SPAWN_OK = 1
  pure val SPAWN_REFUSED = 2

  // Pure judgment: TerminationSettleDecision::decide.
  pure def decideTerminationSettle(
    activeRunsCount: int,
    drivingCallbacks: bool,
    isTerminating: bool,
    fatalShutdownRequested: bool,
    finishReady: bool,
    endRequested: bool,
    reserved: bool,
    manualEmpty: bool
  ): int =
    if (activeRunsCount > 0 or drivingCallbacks) SETTLE_IDLE
    else if (fatalShutdownRequested)
      (if (isTerminating) SETTLE_IDLE else SETTLE_DRIVE_FATAL)
    else if (finishReady) SETTLE_FINISH_SYSTEM
    else if (isTerminating) SETTLE_IDLE
    else if (endRequested or (reserved and manualEmpty)) SETTLE_ADVANCE_END
    else SETTLE_IDLE

  // What a settle that reads `SettleAttention` lowered skips (#2323): with no
  // fatal shutdown, no finish, no drive of the end, no request and no
  // reservation, the decision is idle whatever the runs, the callbacks and
  // the manual queue are, so skipping it changes nothing.
  pure val quietIsIdle =
    0.to(2).forall(runs =>
      Set(false, true).forall(callbacks =>
        Set(false, true).forall(manualEmpty =>
          decideTerminationSettle(runs, callbacks, false, false, false, false, false, manualEmpty) == SETTLE_IDLE)))

  // Pure transitions: FatalDeliveryState (Lean target: FatalDelivery).
  pure def fatalRecordEscape(state: int): int =
    if (state == FATAL_IDLE) FATAL_ESCAPED else state

  pure def fatalBeginHandling(state: int): int =
    if (state == FATAL_ESCAPED) FATAL_HANDLING else state

  pure def fatalRequestShutdown(state: int): int =
    if (state == FATAL_HANDLING) FATAL_SHUTDOWN_REQUESTED else state

  pure def fatalBeginShutdown(state: int): int =
    if (state == FATAL_SHUTDOWN_REQUESTED) FATAL_HANDLING else state

  pure def fatalFinish(state: int): int =
    if (state == FATAL_HANDLING) FATAL_IDLE else state

  // Pure judgment: CallingThreadLockDecision::decide.
  pure def decideCallingThreadLock(
    isHeldByCurrent: bool,
    isFree: bool,
    hasWork: bool
  ): int =
    if (isHeldByCurrent) CT_ENQUEUE_ONLY
    else if (not(hasWork)) CT_DONE
    else if (isFree) CT_ACQUIRE_AND_PROCESS
    else CT_WAIT_AND_RETRY

  // Per-actor execution state (actors 1 and 2).
  var runner1: int
  var runner2: int
  var sched1: bool
  var sched2: bool
  var q1: int
  var q2: int
  var hook1: bool
  var hook2: bool
  var ctLock1: int
  var ctLock2: int
  var ctDepth1: int
  var ctDepth2: int

  // Per-thread state (threads 1 and 2).
  // `tPrevAct*` holds the suspended outer actor when a thread synchronously enters
  // a different idle CallingThread actor (Pekko CallingThreadDispatcher).
  var tAct1: int
  var tAct2: int
  var tPrevAct1: int
  var tPrevAct2: int
  var tWaitCt1: int
  var tWaitCt2: int
  var tUserFail1: bool
  var tUserFail2: bool

  // System-wide lifecycle and callback state.
  // Callbacks are identified by 1..2 in registration order (`cbSlot1`, `cbSlot2`)
  // and drained in reverse order (LIFO: `cbSlot2` before `cbSlot1`), recording
  // the last executed callback ID in `lastCbRan`.
  var activeRuns: int
  var endState: int
  var termDriver: int
  var fatalState: int
  var cbClosed: bool
  var cbPending: int
  var cbNextId: int
  var cbSlot1: int
  var cbSlot2: int
  var lastCbRan: int
  var cbOrderViolation: bool
  var cbRunning: int
  var whenTerminated: bool

  // Observable outcome and violation witness flags.
  var lastSpawnResult: int
  var lateCbAccepted: bool
  var unrelatedHookRefused: bool
  var earlyUserFailRelease: bool
  var ctDeferredWhileActorIdle: bool

  def runnerOf(a: int): int = if (a == 1) runner1 else runner2
  def schedOf(a: int): bool = if (a == 1) sched1 else sched2
  def queueOf(a: int): int = if (a == 1) q1 else q2
  def hookOf(a: int): bool = if (a == 1) hook1 else hook2
  def ctLockOf(a: int): int = if (a == 1) ctLock1 else ctLock2
  def ctDepthOf(a: int): int = if (a == 1) ctDepth1 else ctDepth2

  def tActOf(t: int): int = if (t == 1) tAct1 else tAct2
  def tPrevActOf(t: int): int = if (t == 1) tPrevAct1 else tPrevAct2
  def tWaitCtOf(t: int): int = if (t == 1) tWaitCt1 else tWaitCt2
  def tUserFailOf(t: int): bool = if (t == 1) tUserFail1 else tUserFail2

  def threadIdle(t: int): bool =
    tActOf(t) == 0 and tPrevActOf(t) == 0 and tWaitCtOf(t) == 0 and termDriver != t and cbRunning != t

  def holdsAnyCtLock(t: int): bool = ctLock1 == t or ctLock2 == t

  action keepActors = all {
    runner1' = runner1, runner2' = runner2,
    sched1' = sched1, sched2' = sched2,
    q1' = q1, q2' = q2,
    hook1' = hook1, hook2' = hook2,
    ctLock1' = ctLock1, ctLock2' = ctLock2,
    ctDepth1' = ctDepth1, ctDepth2' = ctDepth2,
  }

  action keepThreads = all {
    tAct1' = tAct1, tAct2' = tAct2,
    tPrevAct1' = tPrevAct1, tPrevAct2' = tPrevAct2,
    tWaitCt1' = tWaitCt1, tWaitCt2' = tWaitCt2,
    tUserFail1' = tUserFail1, tUserFail2' = tUserFail2,
  }

  action keepCallbacks = all {
    cbClosed' = cbClosed,
    cbPending' = cbPending,
    cbNextId' = cbNextId,
    cbSlot1' = cbSlot1,
    cbSlot2' = cbSlot2,
    lastCbRan' = lastCbRan,
    cbOrderViolation' = cbOrderViolation,
    cbRunning' = cbRunning,
  }

  action keepSystem = all {
    activeRuns' = activeRuns,
    endState' = endState,
    termDriver' = termDriver,
    fatalState' = fatalState,
    keepCallbacks,
    whenTerminated' = whenTerminated,
  }

  action keepFlags = all {
    lastSpawnResult' = lastSpawnResult,
    lateCbAccepted' = lateCbAccepted,
    unrelatedHookRefused' = unrelatedHookRefused,
    earlyUserFailRelease' = earlyUserFailRelease,
    ctDeferredWhileActorIdle' = ctDeferredWhileActorIdle,
  }

  action init = all {
    runner1' = 0, runner2' = 0,
    sched1' = true, sched2' = true,
    q1' = 1, q2' = 1,
    hook1' = false, hook2' = false,
    ctLock1' = 0, ctLock2' = 0,
    ctDepth1' = 0, ctDepth2' = 0,
    tAct1' = 0, tAct2' = 0,
    tPrevAct1' = 0, tPrevAct2' = 0,
    tWaitCt1' = 0, tWaitCt2' = 0,
    tUserFail1' = false, tUserFail2' = false,
    activeRuns' = 0,
    endState' = END_ACTIVE,
    termDriver' = 0,
    fatalState' = FATAL_IDLE,
    cbClosed' = false,
    cbPending' = 0,
    cbNextId' = 1,
    cbSlot1' = 0,
    cbSlot2' = 0,
    lastCbRan' = 0,
    cbOrderViolation' = false,
    cbRunning' = 0,
    whenTerminated' = false,
    lastSpawnResult' = SPAWN_NONE,
    lateCbAccepted' = false,
    unrelatedHookRefused' = false,
    earlyUserFailRelease' = false,
    ctDeferredWhileActorIdle' = false,
  }

  // Enqueue a message and schedule an idle actor.
  action enqueueMessage(a: int): bool = all {
    endState != END_TERMINATED,
    queueOf(a) < 2,
    runner1' = runner1, runner2' = runner2,
    sched1' = if (a == 1) true else sched1,
    sched2' = if (a == 2) true else sched2,
    q1' = if (a == 1) q1 + 1 else q1,
    q2' = if (a == 2) q2 + 1 else q2,
    hook1' = hook1, hook2' = hook2,
    ctLock1' = ctLock1, ctLock2' = ctLock2,
    ctDepth1' = ctDepth1, ctDepth2' = ctDepth2,
    keepThreads,
    keepSystem,
    keepFlags,
  }

  // Start running actor `a` on idle thread `t`.
  // Different actors may run concurrently on threads 1 and 2.
  action startRun(t: int, a: int): bool = all {
    threadIdle(t),
    endState != END_TERMINATED,
    not(whenTerminated),
    schedOf(a),
    runnerOf(a) == 0,
    ctLockOf(a) == 0,
    runner1' = if (a == 1) t else runner1,
    runner2' = if (a == 2) t else runner2,
    sched1' = sched1, sched2' = sched2,
    q1' = q1, q2' = q2,
    hook1' = hook1, hook2' = hook2,
    ctLock1' = ctLock1, ctLock2' = ctLock2,
    ctDepth1' = ctDepth1, ctDepth2' = ctDepth2,
    tAct1' = if (t == 1) a else tAct1,
    tAct2' = if (t == 2) a else tAct2,
    tPrevAct1' = tPrevAct1, tPrevAct2' = tPrevAct2,
    tWaitCt1' = tWaitCt1, tWaitCt2' = tWaitCt2,
    tUserFail1' = tUserFail1, tUserFail2' = tUserFail2,
    activeRuns' = activeRuns + 1,
    endState' = endState,
    termDriver' = termDriver,
    fatalState' = fatalState,
    keepCallbacks,
    whenTerminated' = whenTerminated,
    keepFlags,
  }

  // Enter `child_terminated` hook on the actor currently running on thread `t`.
  action enterChildTerminatedHook(t: int, a: int): bool = all {
    tActOf(t) == a,
    runnerOf(a) == t,
    not(hookOf(a)),
    runner1' = runner1, runner2' = runner2,
    sched1' = sched1, sched2' = sched2,
    q1' = q1, q2' = q2,
    hook1' = if (a == 1) true else hook1,
    hook2' = if (a == 2) true else hook2,
    ctLock1' = ctLock1, ctLock2' = ctLock2,
    ctDepth1' = ctDepth1, ctDepth2' = ctDepth2,
    keepThreads,
    keepSystem,
    keepFlags,
  }

  // Leave `child_terminated` hook on actor `a`.
  action leaveChildTerminatedHook(t: int, a: int): bool = all {
    tActOf(t) == a,
    runnerOf(a) == t,
    hookOf(a),
    runner1' = runner1, runner2' = runner2,
    sched1' = sched1, sched2' = sched2,
    q1' = q1, q2' = q2,
    hook1' = if (a == 1) false else hook1,
    hook2' = if (a == 2) false else hook2,
    ctLock1' = ctLock1, ctLock2' = ctLock2,
    ctDepth1' = ctDepth1, ctDepth2' = ctDepth2,
    keepThreads,
    keepSystem,
    keepFlags,
  }

  // Spawn a child under actor `a`. Only actor `a`'s own hook flag refuses creation.
  // Records `SPAWN_REFUSED` when refused and `SPAWN_OK` when allowed.
  // With `globalHookBug = true`, a single global flag refuses unrelated actors (C1 bug).
  action spawnChildWith(t: int, a: int, globalHookBug: bool): bool = all {
    tActOf(t) == a,
    runnerOf(a) == t,
    keepActors,
    keepThreads,
    keepSystem,
    val ownRefused = hookOf(a)
    val crossRefused = globalHookBug and not(ownRefused) and (hook1 or hook2)
    all {
      lastSpawnResult' = if (ownRefused or crossRefused) SPAWN_REFUSED else SPAWN_OK,
      lateCbAccepted' = lateCbAccepted,
      unrelatedHookRefused' = if (crossRefused) true else unrelatedHookRefused,
      earlyUserFailRelease' = earlyUserFailRelease,
      ctDeferredWhileActorIdle' = ctDeferredWhileActorIdle,
    },
  }

  action spawnChild(t: int, a: int): bool = spawnChildWith(t, a, false)

  action bugSpawnChildGlobalHook(t: int, a: int): bool = spawnChildWith(t, a, true)

  // Record a pending `UserGuardianFailure` on thread `t`'s own InRunGuard.
  action recordUserFailure(t: int, a: int): bool = all {
    tActOf(t) == a,
    runnerOf(a) == t,
    not(tUserFailOf(t)),
    keepActors,
    tAct1' = tAct1, tAct2' = tAct2,
    tPrevAct1' = tPrevAct1, tPrevAct2' = tPrevAct2,
    tWaitCt1' = tWaitCt1, tWaitCt2' = tWaitCt2,
    tUserFail1' = if (t == 1) true else tUserFail1,
    tUserFail2' = if (t == 2) true else tUserFail2,
    keepSystem,
    keepFlags,
  }

  // Finish running actor `a` on thread `t`.
  // With `sharedRunReturnedBug = true`, finishing thread `t` steals the other thread's
  // pending `UserGuardianFailure` (C2 bug).
  action finishRunWith(t: int, a: int, sharedRunReturnedBug: bool): bool = all {
    tActOf(t) == a,
    runnerOf(a) == t,
    not(hookOf(a)),
    ctLockOf(a) == 0,
    val other = 3 - t
    val stealsOther = sharedRunReturnedBug and not(tUserFailOf(t)) and tUserFailOf(other)
    all {
      runner1' = if (a == 1) 0 else runner1,
      runner2' = if (a == 2) 0 else runner2,
      sched1' = if (a == 1) (q1 > 1) else sched1,
      sched2' = if (a == 2) (q2 > 1) else sched2,
      q1' = if (a == 1 and q1 > 0) q1 - 1 else q1,
      q2' = if (a == 2 and q2 > 0) q2 - 1 else q2,
      hook1' = hook1, hook2' = hook2,
      ctLock1' = ctLock1, ctLock2' = ctLock2,
      ctDepth1' = ctDepth1, ctDepth2' = ctDepth2,
      tAct1' = if (t == 1) 0 else tAct1,
      tAct2' = if (t == 2) 0 else tAct2,
      tPrevAct1' = tPrevAct1, tPrevAct2' = tPrevAct2,
      tWaitCt1' = tWaitCt1, tWaitCt2' = tWaitCt2,
      tUserFail1' = if (t == 1 or (stealsOther and other == 1)) false else tUserFail1,
      tUserFail2' = if (t == 2 or (stealsOther and other == 2)) false else tUserFail2,
      activeRuns' = activeRuns - 1,
      endState' = endState,
      termDriver' = termDriver,
      fatalState' = fatalState,
      keepCallbacks,
      whenTerminated' = whenTerminated,
      lastSpawnResult' = lastSpawnResult,
      lateCbAccepted' = lateCbAccepted,
      unrelatedHookRefused' = unrelatedHookRefused,
      earlyUserFailRelease' = if (stealsOther) true else earlyUserFailRelease,
      ctDeferredWhileActorIdle' = ctDeferredWhileActorIdle,
    },
  }

  action finishRun(t: int, a: int): bool = finishRunWith(t, a, false)

  action bugFinishRunSharedReturned(t: int, a: int): bool = finishRunWith(t, a, true)

  // CallingThread send from thread `t` to actor `a`.
  // Uses `decideCallingThreadLock`:
  // - Same-thread reentry: enqueue only (depth increments, never blocks).
  // - Idle actor: acquire actor's `ctdLock` and run on sender thread (even if `t` is
  //   currently running another actor, saving the outer actor in `tPrevAct`).
  // - Same actor held by other thread: enqueue the message first (Pekko dispatch contract)
  //   and wait on actor `a`'s `ctdLock` (only if `t` holds no ctLock).
  // With `globalDeferBug = true`, defers when any other actor is active (#1831 bug).
  action callingThreadSendWith(t: int, a: int, globalDeferBug: bool): bool = all {
    endState != END_TERMINATED,
    not(whenTerminated),
    tWaitCtOf(t) == 0,
    termDriver != t,
    cbRunning != t,
    queueOf(a) < 4,
    val decision = decideCallingThreadLock(ctLockOf(a) == t, ctLockOf(a) == 0 and runnerOf(a) == 0, true)
    if (decision == CT_ENQUEUE_ONLY) all {
      ctDepthOf(a) < 2,
      runner1' = runner1, runner2' = runner2,
      sched1' = sched1, sched2' = sched2,
      q1' = if (a == 1 and q1 < 4) q1 + 1 else q1,
      q2' = if (a == 2 and q2 < 4) q2 + 1 else q2,
      hook1' = hook1, hook2' = hook2,
      ctLock1' = ctLock1, ctLock2' = ctLock2,
      ctDepth1' = if (a == 1) ctDepth1 + 1 else ctDepth1,
      ctDepth2' = if (a == 2) ctDepth2 + 1 else ctDepth2,
      keepThreads,
      keepSystem,
      keepFlags,
    } else if (decision == CT_ACQUIRE_AND_PROCESS) all {
      // Allow top-level call or nested call from another actor on `t` (at most 1 nested frame).
      tPrevActOf(t) == 0,
      if (globalDeferBug and activeRuns > 0) all {
        keepActors,
        keepThreads,
        keepSystem,
        lastSpawnResult' = lastSpawnResult,
        lateCbAccepted' = lateCbAccepted,
        unrelatedHookRefused' = unrelatedHookRefused,
        earlyUserFailRelease' = earlyUserFailRelease,
        ctDeferredWhileActorIdle' = true,
      } else all {
        runner1' = if (a == 1) t else runner1,
        runner2' = if (a == 2) t else runner2,
        sched1' = sched1, sched2' = sched2,
        q1' = if (a == 1 and q1 < 4) q1 + 1 else q1,
        q2' = if (a == 2 and q2 < 4) q2 + 1 else q2,
        hook1' = hook1, hook2' = hook2,
        ctLock1' = if (a == 1) t else ctLock1,
        ctLock2' = if (a == 2) t else ctLock2,
        ctDepth1' = if (a == 1) 1 else ctDepth1,
        ctDepth2' = if (a == 2) 1 else ctDepth2,
        tAct1' = if (t == 1) a else tAct1,
        tAct2' = if (t == 2) a else tAct2,
        tPrevAct1' = if (t == 1) tAct1 else tPrevAct1,
        tPrevAct2' = if (t == 2) tAct2 else tPrevAct2,
        tWaitCt1' = tWaitCt1, tWaitCt2' = tWaitCt2,
        tUserFail1' = tUserFail1, tUserFail2' = tUserFail2,
        activeRuns' = activeRuns + 1,
        endState' = endState,
        termDriver' = termDriver,
        fatalState' = fatalState,
        keepCallbacks,
        whenTerminated' = whenTerminated,
        keepFlags,
      },
    } else all {
      // CT_WAIT_AND_RETRY: enqueue message first (Pekko CallingThreadDispatcher.dispatch),
      // then wait on actor `a`'s ctdLock if `t` holds no ctdLock.
      tActOf(t) == 0,
      tPrevActOf(t) == 0,
      ctLockOf(a) != 0,
      not(holdsAnyCtLock(t)),
      runner1' = runner1, runner2' = runner2,
      sched1' = sched1, sched2' = sched2,
      q1' = if (a == 1 and q1 < 4) q1 + 1 else q1,
      q2' = if (a == 2 and q2 < 4) q2 + 1 else q2,
      hook1' = hook1, hook2' = hook2,
      ctLock1' = ctLock1, ctLock2' = ctLock2,
      ctDepth1' = ctDepth1, ctDepth2' = ctDepth2,
      tAct1' = tAct1, tAct2' = tAct2,
      tPrevAct1' = tPrevAct1, tPrevAct2' = tPrevAct2,
      tWaitCt1' = if (t == 1) a else tWaitCt1,
      tWaitCt2' = if (t == 2) a else tWaitCt2,
      tUserFail1' = tUserFail1, tUserFail2' = tUserFail2,
      keepSystem,
      keepFlags,
    },
  }

  action callingThreadSend(t: int, a: int): bool = callingThreadSendWith(t, a, false)

  action bugCallingThreadGlobalDefer(t: int, a: int): bool = callingThreadSendWith(t, a, true)

  // Complete a CallingThread run (or unwind one reentrant depth) on actor `a`.
  // Restores `tPrevAct` if `t` entered `a` while running another actor.
  action finishCallingThread(t: int, a: int): bool = all {
    ctLockOf(a) == t,
    runnerOf(a) == t,
    tActOf(t) == a,
    not(hookOf(a)),
    if (ctDepthOf(a) > 1) all {
      runner1' = runner1, runner2' = runner2,
      sched1' = sched1, sched2' = sched2,
      q1' = if (a == 1 and q1 > 0) q1 - 1 else q1,
      q2' = if (a == 2 and q2 > 0) q2 - 1 else q2,
      hook1' = hook1, hook2' = hook2,
      ctLock1' = ctLock1, ctLock2' = ctLock2,
      ctDepth1' = if (a == 1) ctDepth1 - 1 else ctDepth1,
      ctDepth2' = if (a == 2) ctDepth2 - 1 else ctDepth2,
      keepThreads,
      keepSystem,
      keepFlags,
    } else if (queueOf(a) > 1) all {
      // Drain remaining queued messages before releasing ctdLock (CallingThreadDispatcher.scala:279-306).
      runner1' = runner1, runner2' = runner2,
      sched1' = sched1, sched2' = sched2,
      q1' = if (a == 1) q1 - 1 else q1,
      q2' = if (a == 2) q2 - 1 else q2,
      hook1' = hook1, hook2' = hook2,
      ctLock1' = ctLock1, ctLock2' = ctLock2,
      ctDepth1' = ctDepth1, ctDepth2' = ctDepth2,
      keepThreads,
      keepSystem,
      keepFlags,
    } else all {
      val other = 3 - t
      val wakesOther = tWaitCtOf(other) == a
      val restoredAct = tPrevActOf(t)
      all {
        runner1' = if (a == 1) (if (wakesOther) other else 0) else runner1,
        runner2' = if (a == 2) (if (wakesOther) other else 0) else runner2,
        sched1' = sched1, sched2' = sched2,
        q1' = if (a == 1 and q1 > 0) q1 - 1 else q1,
        q2' = if (a == 2 and q2 > 0) q2 - 1 else q2,
        hook1' = hook1, hook2' = hook2,
        ctLock1' = if (a == 1) (if (wakesOther) other else 0) else ctLock1,
        ctLock2' = if (a == 2) (if (wakesOther) other else 0) else ctLock2,
        ctDepth1' = if (a == 1) (if (wakesOther) 1 else 0) else ctDepth1,
        ctDepth2' = if (a == 2) (if (wakesOther) 1 else 0) else ctDepth2,
        tAct1' = if (t == 1) restoredAct else if (wakesOther and other == 1) a else tAct1,
        tAct2' = if (t == 2) restoredAct else if (wakesOther and other == 2) a else tAct2,
        tPrevAct1' = if (t == 1) 0 else tPrevAct1,
        tPrevAct2' = if (t == 2) 0 else tPrevAct2,
        tWaitCt1' = if (wakesOther and other == 1) 0 else tWaitCt1,
        tWaitCt2' = if (wakesOther and other == 2) 0 else tWaitCt2,
        tUserFail1' = if (t == 1 and restoredAct == 0) false else tUserFail1,
        tUserFail2' = if (t == 2 and restoredAct == 0) false else tUserFail2,
        activeRuns' = if (wakesOther) activeRuns else activeRuns - 1,
        endState' = endState,
        termDriver' = termDriver,
        fatalState' = fatalState,
        keepCallbacks,
        whenTerminated' = whenTerminated,
        keepFlags,
      },
    },
  }

  // Reserve termination (waits until manual queue is empty).
  action reserveEnd(t: int): bool = all {
    endState == END_ACTIVE,
    keepActors,
    keepThreads,
    activeRuns' = activeRuns,
    endState' = END_RESERVED,
    termDriver' = termDriver,
    fatalState' = fatalState,
    keepCallbacks,
    whenTerminated' = whenTerminated,
    keepFlags,
  }

  // Request immediate system termination.
  action requestEnd(t: int): bool = all {
    endState == END_ACTIVE or endState == END_RESERVED,
    keepActors,
    keepThreads,
    activeRuns' = activeRuns,
    endState' = END_REQUESTED,
    termDriver' = termDriver,
    fatalState' = fatalState,
    keepCallbacks,
    whenTerminated' = whenTerminated,
    keepFlags,
  }

  // Fatal delivery transitions driven by the pure `FatalDeliveryState` table.
  action fatalEscape(t: int, a: int): bool = all {
    tActOf(t) == a,
    fatalState == FATAL_IDLE,
    keepActors,
    keepThreads,
    activeRuns' = activeRuns,
    endState' = endState,
    termDriver' = termDriver,
    fatalState' = fatalRecordEscape(fatalState),
    keepCallbacks,
    whenTerminated' = whenTerminated,
    keepFlags,
  }

  action fatalBeginHandle(t: int): bool = all {
    fatalState == FATAL_ESCAPED,
    keepActors,
    keepThreads,
    activeRuns' = activeRuns,
    endState' = endState,
    termDriver' = termDriver,
    fatalState' = fatalBeginHandling(fatalState),
    keepCallbacks,
    whenTerminated' = whenTerminated,
    keepFlags,
  }

  action fatalRequestShutdownStep(t: int): bool = all {
    fatalState == FATAL_HANDLING,
    keepActors,
    keepThreads,
    activeRuns' = activeRuns,
    endState' = endState,
    termDriver' = termDriver,
    fatalState' = fatalRequestShutdown(fatalState),
    keepCallbacks,
    whenTerminated' = whenTerminated,
    keepFlags,
  }

  // Register a termination callback (ActorSystem.scala:1335-1363).
  // Rejected once `cbClosed` is true.
  // With `acceptAfterClose = true`, models the bug of accepting a registration after close.
  action registerTerminationCallbackWith(t: int, acceptAfterClose: bool): bool = all {
    keepActors,
    keepThreads,
    activeRuns' = activeRuns,
    endState' = endState,
    termDriver' = termDriver,
    fatalState' = fatalState,
    cbClosed' = cbClosed,
    val accepted = (not(cbClosed) or acceptAfterClose) and cbPending < 2
    all {
      cbPending' = if (accepted) cbPending + 1 else cbPending,
      cbNextId' = if (accepted) cbNextId + 1 else cbNextId,
      cbSlot1' = if (accepted and cbPending == 0) cbNextId else cbSlot1,
      cbSlot2' = if (accepted and cbPending == 1) cbNextId else cbSlot2,
      lastCbRan' = lastCbRan,
      cbOrderViolation' = cbOrderViolation,
      cbRunning' = cbRunning,
      whenTerminated' = whenTerminated,
      lastSpawnResult' = lastSpawnResult,
      lateCbAccepted' = if (cbClosed and accepted) true else lateCbAccepted,
      unrelatedHookRefused' = unrelatedHookRefused,
      earlyUserFailRelease' = earlyUserFailRelease,
      ctDeferredWhileActorIdle' = ctDeferredWhileActorIdle,
    },
  }

  action registerTerminationCallback(t: int): bool = registerTerminationCallbackWith(t, false)

  action bugRegisterLateCallback(t: int): bool = registerTerminationCallbackWith(t, true)

  // Begin driving termination (`advance_end` or fatal shutdown) using `decideTerminationSettle`.
  // Never re-enters `END_TERMINATING` once `endState == END_TERMINATED`.
  action beginAdvanceEnd(t: int): bool = all {
    threadIdle(t),
    termDriver == 0,
    endState != END_TERMINATED,
    val actionKind = decideTerminationSettle(
      activeRuns,
      cbRunning != 0,
      endState == END_TERMINATING,
      fatalState == FATAL_SHUTDOWN_REQUESTED,
      endState == END_FINISH_READY,
      endState == END_REQUESTED,
      endState == END_RESERVED,
      q1 == 0 and q2 == 0
    )
    all {
      actionKind == SETTLE_DRIVE_FATAL or actionKind == SETTLE_ADVANCE_END,
      keepActors,
      keepThreads,
      activeRuns' = activeRuns,
      endState' = END_TERMINATING,
      termDriver' = t,
      fatalState' =
        if (actionKind == SETTLE_DRIVE_FATAL) fatalBeginShutdown(fatalState) else fatalState,
      keepCallbacks,
      whenTerminated' = whenTerminated,
      keepFlags,
    },
  }

  // Complete end stages: close callback registration and transition to FinishReady.
  action completeEndStages(t: int): bool = all {
    termDriver == t,
    endState == END_TERMINATING,
    keepActors,
    keepThreads,
    activeRuns' = activeRuns,
    endState' = END_FINISH_READY,
    termDriver' = 0,
    fatalState' = if (fatalState == FATAL_HANDLING) fatalFinish(fatalState) else fatalState,
    cbClosed' = true,
    cbPending' = cbPending,
    cbNextId' = cbNextId,
    cbSlot1' = cbSlot1,
    cbSlot2' = cbSlot2,
    lastCbRan' = lastCbRan,
    cbOrderViolation' = cbOrderViolation,
    cbRunning' = cbRunning,
    whenTerminated' = whenTerminated,
    keepFlags,
  }

  // Finish the system: enter Terminated and begin draining callbacks off-lock.
  // With `allowWhileActive = true`, ignores `activeRuns > 0` (Bug 1).
  // With `completeBeforeCallbacks = true`, completes `whenTerminated` before callbacks finish (Bug 2).
  action finishSystemWith(t: int, allowWhileActive: bool, completeBeforeCallbacks: bool): bool = all {
    threadIdle(t),
    endState == END_FINISH_READY,
    allowWhileActive or (
      decideTerminationSettle(
        activeRuns,
        cbRunning != 0,
        endState == END_TERMINATING,
        fatalState == FATAL_SHUTDOWN_REQUESTED,
        endState == END_FINISH_READY,
        endState == END_REQUESTED,
        endState == END_RESERVED,
        q1 == 0 and q2 == 0
      ) == SETTLE_FINISH_SYSTEM
    ),
    keepActors,
    keepThreads,
    activeRuns' = activeRuns,
    endState' = END_TERMINATED,
    termDriver' = 0,
    fatalState' = fatalState,
    cbClosed' = true,
    cbPending' = cbPending,
    cbNextId' = cbNextId,
    cbSlot1' = cbSlot1,
    cbSlot2' = cbSlot2,
    lastCbRan' = lastCbRan,
    cbOrderViolation' = cbOrderViolation,
    cbRunning' = if (cbPending > 0) t else 0,
    whenTerminated' = if (completeBeforeCallbacks or cbPending == 0) true else false,
    keepFlags,
  }

  action finishSystem(t: int): bool = finishSystemWith(t, false, false)

  action bugFinishWhileActive(t: int): bool = finishSystemWith(t, true, false)

  action bugCompleteBeforeCallbacks(t: int): bool = finishSystemWith(t, false, true)

  // Execute one drained termination callback off-lock in reverse registration order (LIFO);
  // complete `whenTerminated` after the last one.
  action runOneTerminationCallback(t: int): bool = all {
    cbRunning == t,
    endState == END_TERMINATED,
    cbPending > 0,
    val ranId = if (cbPending == 2) cbSlot2 else cbSlot1
    all {
      keepActors,
      keepThreads,
      activeRuns' = activeRuns,
      endState' = endState,
      termDriver' = termDriver,
      fatalState' = fatalState,
      cbClosed' = cbClosed,
      cbPending' = cbPending - 1,
      cbNextId' = cbNextId,
      cbSlot1' = if (cbPending == 1) 0 else cbSlot1,
      cbSlot2' = if (cbPending == 2) 0 else cbSlot2,
      lastCbRan' = ranId,
      cbOrderViolation' = if (lastCbRan != 0 and ranId >= lastCbRan) true else cbOrderViolation,
      cbRunning' = if (cbPending == 1) 0 else t,
      whenTerminated' = if (cbPending == 1) true else whenTerminated,
      keepFlags,
    },
  }

  action step = {
    nondet t = threads.oneOf()
    any {
      {
        nondet a = actors.oneOf()
        any {
          enqueueMessage(a),
          startRun(t, a),
          enterChildTerminatedHook(t, a),
          leaveChildTerminatedHook(t, a),
          spawnChild(t, a),
          recordUserFailure(t, a),
          finishRun(t, a),
          callingThreadSend(t, a),
          finishCallingThread(t, a),
          fatalEscape(t, a),
        }
      },
      reserveEnd(t),
      requestEnd(t),
      fatalBeginHandle(t),
      fatalRequestShutdownStep(t),
      registerTerminationCallback(t),
      beginAdvanceEnd(t),
      completeEndStages(t),
      finishSystem(t),
      runOneTerminationCallback(t),
    }
  }

  // Negative-control steps for Apalache `[violation]` checks (not connected to `step`).
  action stepBugFinishWhileActive = {
    nondet t = threads.oneOf()
    any {
      {
        nondet a = actors.oneOf()
        any {
          startRun(t, a),
          finishRun(t, a),
        }
      },
      requestEnd(t),
      beginAdvanceEnd(t),
      completeEndStages(t),
      bugFinishWhileActive(t),
    }
  }

  action stepBugCompleteBeforeCallbacks = {
    nondet t = threads.oneOf()
    any {
      requestEnd(t),
      registerTerminationCallback(t),
      beginAdvanceEnd(t),
      completeEndStages(t),
      bugCompleteBeforeCallbacks(t),
    }
  }

  action stepBugGlobalHookFlag = {
    nondet t = threads.oneOf()
    nondet a = actors.oneOf()
    any {
      startRun(t, a),
      enterChildTerminatedHook(t, a),
      bugSpawnChildGlobalHook(t, a),
    }
  }

  action stepBugSharedRunReturned = {
    nondet t = threads.oneOf()
    nondet a = actors.oneOf()
    any {
      startRun(t, a),
      recordUserFailure(t, a),
      bugFinishRunSharedReturned(t, a),
    }
  }

  action stepBugCallingThreadGlobalDefer = {
    nondet t = threads.oneOf()
    nondet a = actors.oneOf()
    any {
      startRun(t, a),
      bugCallingThreadGlobalDefer(t, a),
    }
  }

  action stepBugLateCallbackAccepted = {
    nondet t = threads.oneOf()
    any {
      requestEnd(t),
      beginAdvanceEnd(t),
      completeEndStages(t),
      bugRegisterLateCallback(t),
    }
  }

  // Safety invariants (flat scalar predicates for Apalache performance).
  val atMostOneRunnerPerActor =
    (runner1 == 0 or runner1 == 1 or runner1 == 2)
      and (runner2 == 0 or runner2 == 1 or runner2 == 2)
      and (tAct1 == 1 implies runner1 == 1)
      and (tAct1 == 2 implies runner2 == 1)
      and (tPrevAct1 == 1 implies runner1 == 1)
      and (tPrevAct1 == 2 implies runner2 == 1)
      and (tAct2 == 1 implies runner1 == 2)
      and (tAct2 == 2 implies runner2 == 2)
      and (tPrevAct2 == 1 implies runner1 == 2)
      and (tPrevAct2 == 2 implies runner2 == 2)
      and not(tAct1 != 0 and tAct1 == tAct2)
      and not(tAct1 != 0 and tAct1 == tPrevAct1)
      and not(tAct2 != 0 and tAct2 == tPrevAct2)

  val activeRunsMatchesRunners =
    activeRuns == (if (runner1 != 0) 1 else 0) + (if (runner2 != 0) 1 else 0)

  val noFinishWhileActive =
    (endState == END_TERMINATED or whenTerminated)
      implies (activeRuns == 0 and runner1 == 0 and runner2 == 0)

  val atMostOneTerminator =
    termDriver != 0 implies endState == END_TERMINATING

  val whenTerminatedAfterCallbacks =
    whenTerminated implies (endState == END_TERMINATED and cbClosed and cbPending == 0 and cbRunning == 0)

  val callbacksRunInReverseOrder = not(cbOrderViolation)

  val noLateCallbackAccepted = not(lateCbAccepted)

  val noCrossActorHookRefusal = not(unrelatedHookRefused)

  val noEarlyUserFailRelease = not(earlyUserFailRelease)

  val noCallingThreadWaitCycle =
    not(tWaitCt1 != 0 and ctLockOf(tWaitCt1) == 2 and tWaitCt2 != 0 and ctLockOf(tWaitCt2) == 1)

  val callingThreadRunsOnSenderWhenActorIdle = not(ctDeferredWhileActorIdle)

  val fatalStateValid =
    fatalState >= FATAL_IDLE and fatalState <= FATAL_SHUTDOWN_REQUESTED

  val invariant =
    atMostOneRunnerPerActor
      and activeRunsMatchesRunners
      and noFinishWhileActive
      and atMostOneTerminator
      and whenTerminatedAfterCallbacks
      and callbacksRunInReverseOrder
      and noLateCallbackAccepted
      and noCrossActorHookRefusal
      and noEarlyUserFailRelease
      and noCallingThreadWaitCycle
      and callingThreadRunsOnSenderWhenActorIdle
      and fatalStateValid

  // Positive scenario tests.
  run quietIsIdleTest =
    init.expect(quietIsIdle and invariant)

  run parallelActorsRunConcurrentlyTest =
    init
      .then(startRun(1, 1)).expect(runner1 == 1 and activeRuns == 1 and invariant)
      .then(startRun(2, 2)).expect(runner1 == 1 and runner2 == 2 and activeRuns == 2 and invariant)
      .then(finishRun(1, 1)).expect(runner1 == 0 and runner2 == 2 and activeRuns == 1 and invariant)
      .then(finishRun(2, 2)).expect(runner1 == 0 and runner2 == 0 and activeRuns == 0 and invariant)

  run terminationWaitsForActiveRunsAndReverseCallbacksTest =
    init
      .then(registerTerminationCallback(1)).expect(cbPending == 1 and cbSlot1 == 1)
      .then(registerTerminationCallback(2)).expect(cbPending == 2 and cbSlot2 == 2)
      .then(startRun(1, 1)).expect(activeRuns == 1)
      .then(requestEnd(2)).expect(endState == END_REQUESTED)
      .then(finishRun(1, 1)).expect(activeRuns == 0)
      .then(beginAdvanceEnd(2)).expect(endState == END_TERMINATING and termDriver == 2)
      .then(completeEndStages(2)).expect(endState == END_FINISH_READY and cbClosed)
      .then(registerTerminationCallback(1)).expect(cbPending == 2 and invariant)
      .then(finishSystem(2)).expect(endState == END_TERMINATED and not(whenTerminated) and cbRunning == 2)
      .then(runOneTerminationCallback(2)).expect(lastCbRan == 2 and cbPending == 1 and not(whenTerminated) and invariant)
      .then(runOneTerminationCallback(2)).expect(lastCbRan == 1 and cbPending == 0 and whenTerminated and cbRunning == 0 and invariant)

  run fatalDeliveryLifecycleTest =
    init
      .then(startRun(1, 1))
      .then(fatalEscape(1, 1)).expect(fatalState == FATAL_ESCAPED)
      .then(fatalBeginHandle(2)).expect(fatalState == FATAL_HANDLING)
      .then(fatalRequestShutdownStep(2)).expect(fatalState == FATAL_SHUTDOWN_REQUESTED)
      .then(finishRun(1, 1)).expect(activeRuns == 0)
      .then(beginAdvanceEnd(2)).expect(endState == END_TERMINATING and fatalState == FATAL_HANDLING)
      .then(completeEndStages(2)).expect(endState == END_FINISH_READY and fatalState == FATAL_IDLE)
      .then(finishSystem(2)).expect(whenTerminated and invariant)

  // Regression: after normal termination reaches END_TERMINATED with an unconsumed FATAL_ESCAPED,
  // fatal shutdown cannot revert END_TERMINATED back to END_TERMINATING.
  run noFatalRestartAfterTerminatedTest =
    init
      .then(startRun(1, 1))
      .then(fatalEscape(1, 1)).expect(fatalState == FATAL_ESCAPED)
      .then(finishRun(1, 1)).expect(activeRuns == 0)
      .then(requestEnd(2))
      .then(beginAdvanceEnd(2))
      .then(completeEndStages(2))
      .then(finishSystem(2)).expect(endState == END_TERMINATED and whenTerminated)
      .then(fatalBeginHandle(2)).expect(fatalState == FATAL_HANDLING)
      .then(fatalRequestShutdownStep(2)).expect(fatalState == FATAL_SHUTDOWN_REQUESTED and endState == END_TERMINATED and invariant)
      .then(beginAdvanceEnd(2).fail())

  // Normal registration after cbClosed leaves an open slot untouched.
  run closedCallbackRejectsWithOpenSlotTest =
    init
      .then(registerTerminationCallback(1)).expect(cbPending == 1 and cbSlot1 == 1 and cbSlot2 == 0)
      .then(requestEnd(1))
      .then(beginAdvanceEnd(1))
      .then(completeEndStages(1)).expect(cbClosed)
      .then(registerTerminationCallback(2)).expect(cbPending == 1 and cbSlot2 == 0 and not(lateCbAccepted) and invariant)

  // Per-actor child_terminated hook refuses only the hooked actor, not a concurrent unrelated actor.
  run hookRefusesOnlyOwnActorTest =
    init
      .then(startRun(1, 1))
      .then(startRun(2, 2))
      .then(enterChildTerminatedHook(1, 1))
      .then(spawnChild(1, 1)).expect(lastSpawnResult == SPAWN_REFUSED and invariant)
      .then(spawnChild(2, 2)).expect(lastSpawnResult == SPAWN_OK and invariant)

  // CallingThread reentry, waiting enqueue, handover, and nested call into an unrelated idle actor.
  run callingThreadReentryAndHandoverTest =
    init
      .then(callingThreadSend(1, 1)).expect(ctLock1 == 1 and ctDepth1 == 1 and activeRuns == 1)
      .then(callingThreadSend(1, 1)).expect(ctLock1 == 1 and ctDepth1 == 2 and activeRuns == 1)
      .then(callingThreadSend(2, 1)).expect(tWaitCt2 == 1 and ctLock1 == 1 and q1 == 4 and invariant)
      .then(finishCallingThread(1, 1)).expect(ctLock1 == 1 and ctDepth1 == 1 and q1 == 3)
      .then(finishCallingThread(1, 1)).expect(ctLock1 == 1 and ctDepth1 == 1 and q1 == 2)
      .then(finishCallingThread(1, 1)).expect(ctLock1 == 1 and ctDepth1 == 1 and q1 == 1)
      .then(finishCallingThread(1, 1)).expect(ctLock1 == 2 and tAct2 == 1 and tWaitCt2 == 0 and activeRuns == 1 and q1 == 0)
      .then(finishCallingThread(2, 1)).expect(ctLock1 == 0 and activeRuns == 0 and q1 == 0 and invariant)

  run callingThreadNestedOtherActorTest =
    init
      .then(startRun(1, 1)).expect(tAct1 == 1 and activeRuns == 1)
      .then(callingThreadSend(1, 2)).expect(tAct1 == 2 and tPrevAct1 == 1 and ctLock2 == 1 and q2 == 2 and activeRuns == 2 and invariant)
      .then(finishCallingThread(1, 2)).expect(tAct1 == 2 and ctLock2 == 1 and q2 == 1)
      .then(finishCallingThread(1, 2)).expect(tAct1 == 1 and tPrevAct1 == 0 and ctLock2 == 0 and q2 == 0 and activeRuns == 1 and invariant)
      .then(finishRun(1, 1)).expect(tAct1 == 0 and activeRuns == 0 and invariant)

  // Negative-control runs (each must break its target invariant).
  run negativeBugFinishWhileActiveTest =
    init
      .then(requestEnd(1))
      .then(beginAdvanceEnd(1))
      .then(completeEndStages(1))
      .then(startRun(1, 1))
      .then(bugFinishWhileActive(2))
      .expect(not(noFinishWhileActive))

  run negativeBugCompleteBeforeCallbacksTest =
    init
      .then(registerTerminationCallback(1))
      .then(requestEnd(1))
      .then(beginAdvanceEnd(1))
      .then(completeEndStages(1))
      .then(bugCompleteBeforeCallbacks(1))
      .expect(not(whenTerminatedAfterCallbacks))

  run negativeBugGlobalHookFlagTest =
    init
      .then(startRun(1, 1))
      .then(startRun(2, 2))
      .then(enterChildTerminatedHook(1, 1))
      .then(bugSpawnChildGlobalHook(2, 2))
      .expect(not(noCrossActorHookRefusal))

  run negativeBugSharedRunReturnedTest =
    init
      .then(startRun(1, 1))
      .then(startRun(2, 2))
      .then(recordUserFailure(1, 1))
      .then(bugFinishRunSharedReturned(2, 2))
      .expect(not(noEarlyUserFailRelease))

  run negativeBugCallingThreadGlobalDeferTest =
    init
      .then(startRun(1, 1))
      .then(bugCallingThreadGlobalDefer(2, 2))
      .expect(not(callingThreadRunsOnSenderWhenActorIdle))

  run negativeBugLateCallbackAcceptedTest =
    init
      .then(requestEnd(1))
      .then(beginAdvanceEnd(1))
      .then(completeEndStages(1))
      .then(bugRegisterLateCallback(1))
      .expect(not(noLateCallbackAccepted))
}
