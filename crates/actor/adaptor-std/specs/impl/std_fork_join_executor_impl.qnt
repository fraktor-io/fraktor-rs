// SPDX-License-Identifier: Apache-2.0
// spec-kind: impl
// The scheduling of `ForkJoinExecutor`
// (`crates/actor/adaptor-std/src/thread_pool/fork_join_executor.rs`) (#118).
//
// Pekko v2.0.0 names the fork-join executor and its FIFO/LIFO peeking modes
// (`reference.conf:388-400,476-490,643-653`), starts threads lazily and ends
// idle threads after 60 s (`ForkJoinExecutorConfigurator.scala:50-59`,
// `ForkJoinPoolConstants.scala:22`), and asks that external tasks are not
// starved by internal traffic (`ForkJoinPoolStarvationSpec.scala:60-80`).
// This model covers lazy worker creation (`Gone` -> `Signalled` -> `Held`),
// idle keep-alive retirement (`Asleep` -> `Gone`) and restart, and both FIFO
// and LIFO local peeking modes (#2399). Pekko specifies neither a wake count,
// nor a local limit, nor what a panic does to a thread: the wake rule, the cap,
// `Drop`, and the replacement of a thread after an unwind are Rust-specific
// paths with no upstream counterpart. `isAtFullThrottle` is
// `PekkoForkJoinPool.atFullThrottle` (`ForkJoinExecutorConfigurator.scala:72`):
// as many active threads as the configured parallelism, here two. An unstarted
// or ended worker (`Gone`) is not active. Pekko's code does not settle whether
// a signalled worker is active before it takes its task. Here it is, as one
// more task would wait.
//
// Two workers. Each owns a local queue, which takes what its own callback
// submits; `outside` takes every other submission. A task's id is its place in
// the order of all submissions, so the smallest id is the oldest task. The
// foreign work of a worker is what waits in `outside` and in its peer's queue.
// The executor keeps all of this behind one lock. Publishing a task and choosing
// whom to wake is one action, and so is claiming a task or going to sleep.
// The notification itself, which the executor sends after it lets the lock go,
// is not a step. Nor is a worker that answers a left-over signal itself instead
// of sleeping: here it sleeps, and the signalled one wakes and sleeps again,
// which ends in the same counts. `tools/lean/product/ForkJoinDecision` has both steps.
//
// Rust-specific transitions:
//   (1) in-flight / deferred : a claimed task whose callback has not returned,
//       a signal its worker has not answered, and the queue a panic leaves.
//   (2) shutdown / Drop before completion : `closePool` while tasks wait.
//   (3) re-entry : a running callback submits to its own pool, and may then
//       block until that task has run (`fork` with no `finish` after it).
//
// Apalache explores `step`, with one action at a time.
//
// Broken modes (negative controls):
//   Lifo          : a FIFO queue yields its newest task
//   FifoWhenLifo  : a LIFO queue yields its oldest task
//   EagerStart    : workers spawn eagerly at pool creation instead of lazily
//   NoIdleExpiry  : an idle worker ignores keep-alive expiry
//   MissLocalWake : (3) a callback's own submission wakes nobody
//   OneSignal     : (1) one signal stands for every task that waits
//   DuplicateWake : a signal goes out for a task that has one already
//   IgnoreCap     : a worker never leaves its local queue while it has tasks
//   IgnorePeers   : tasks behind a blocked peer do not count as foreign work
//   Discard       : (2) shutdown drops what waits in `outside`
//   AcceptLate    : (2) a task is taken after shutdown
//   LeaveEarly    : (2) a worker ends after shutdown while tasks wait
//   Abandon       : (1) a panic ends the worker and nobody replaces it
//   CountEnded    : (2) a worker that has ended counts as active
//   OneBusyIsFull : the pool says that it is full while a worker is free
module std_fork_join_executor {
  type Mode =
    | Fixed
    | Lifo
    | FifoWhenLifo
    | EagerStart
    | NoIdleExpiry
    | MissLocalWake
    | OneSignal
    | DuplicateWake
    | IgnoreCap
    | IgnorePeers
    | Discard
    | AcceptLate
    | LeaveEarly
    | Abandon
    | CountEnded
    | OneBusyIsFull

  type Phase = Held | Asleep | Signalled | Gone

  type Worker = {
    phase: Phase,
    task: int,
    local: List[int],
    streak: int,
    // Ghost: local claims in a row made while foreign work waited.
    bypassed: int,
    // Whether the thread is one that replaced a panicked one.
    renewed: bool,
    // Whether the current live thread on this slot has run at least one task.
    hasRun: bool,
    // Thread number (`<n>` in `<name>-<n>`), or 0 while `Gone`.
    threadNum: int,
  }

  type State = {
    mode: Mode,
    lifo: bool,
    expires: bool,
    workers: int -> Worker,
    outside: List[int],
    next: int,
    claimed: int,
    rejected: int,
    nextThread: int,
    maxRanThread: int,
    closed: bool,
    dropped: bool,
    // Ghosts: the tasks taken before the shutdown, whether a claim ever
    // violated configured FIFO/LIFO or oldest-foreign order, whether a signal
    // ever went out beyond waiting tasks, whether a worker exited early or was
    // abandoned, whether workers started eagerly, and whether idle expiry failed.
    acceptedAtClose: int,
    disorder: bool,
    spare: bool,
    leftEarly: bool,
    startedEagerly: bool,
    missedExpiry: bool,
    // The answer of `isAtFullThrottle`, which only the replay keeps.
    full: bool,
  }

  pure val WORKERS = Set(1, 2)
  pure val cap = 3

  // The pure decisions (`fork_join_decision.rs`).
  pure def wakesPeer(pending: int, asleep: int, signalled: int): bool =
    asleep > 0 and signalled < pending
  pure def prefersLocal(own: int, foreign: int, streak: int): bool =
    own > 0 and (foreign == 0 or streak < cap)
  pure def nextStreak(streak: int, fromLocal: bool): int =
    if (not(fromLocal)) 0 else if (streak < cap) streak + 1 else cap

  var s: State

  action initHoldingConfig(mode: Mode, held: int, lifo: bool, expires: bool): bool = {
    val eager = mode == EagerStart
    s' = {
      mode: mode,
      lifo: lifo,
      expires: expires,
      workers: WORKERS.mapBy(w =>
        if (w <= held)
          { phase: Held, task: w, local: List(), streak: 0, bypassed: 0, renewed: false, hasRun: true, threadNum: w }
        else if (eager)
          { phase: Asleep, task: 0, local: List(), streak: 0, bypassed: 0, renewed: false, hasRun: false, threadNum: w }
        else
          { phase: Gone, task: 0, local: List(), streak: 0, bypassed: 0, renewed: false, hasRun: false, threadNum: 0 }),
      outside: List(), next: held + 1, claimed: held, rejected: 0,
      nextThread: if (eager) 2 else held,
      maxRanThread: held,
      closed: false, dropped: false, acceptedAtClose: 0,
      disorder: false, spare: false, leftEarly: false,
      startedEagerly: eager and held < 2,
      missedExpiry: false,
      full: if (mode == OneBusyIsFull) held > 0 else if (mode == CountEnded) true else held == 2,
    }
  }

  action initHolding(mode: Mode, held: int): bool = initHoldingConfig(mode, held, false, false)

  // Two busy workers, `streak` local claims into passing over task 1, which
  // waits in `outside` or behind the callback of worker 2. Up to the numbers of
  // the tasks, `busyWorkersYieldToExternalTest` and
  // `busyWorkerServesBlockedPeerQueueTest` pass through each such state, so a
  // short check from here covers the claims around the cap.
  action initBypassingConfig(mode: Mode, streak: int, behindPeer: bool, lifo: bool): bool =
    s' = {
      mode: mode,
      lifo: lifo,
      expires: false,
      workers: WORKERS.mapBy(w => {
        phase: Held, task: w + 1, renewed: false, hasRun: true, threadNum: w,
        local: if (w == 2 and behindPeer) List(1) else List(),
        streak: if (w == 1) streak else 0, bypassed: if (w == 1) streak else 0,
      }),
      outside: if (behindPeer) List() else List(1), next: 4, claimed: 2, rejected: 0,
      nextThread: 2, maxRanThread: 2,
      closed: false, dropped: false, acceptedAtClose: 0,
      disorder: false, spare: false, leftEarly: false, startedEagerly: false, missedExpiry: false,
      full: true,
    }

  action initBypassing(mode: Mode, streak: int, behindPeer: bool): bool =
    initBypassingConfig(mode, streak, behindPeer, false)

  // Worker 1 ran the task worker 2 was signalled for, and sleeps before worker 2
  // answers. `spareSignalServesNextTaskTest` passes through this state.
  action initSpareSignal(mode: Mode): bool =
    s' = {
      mode: mode,
      lifo: false,
      expires: false,
      workers: WORKERS.mapBy(w => {
        phase: if (w == 1) Asleep else Signalled, task: 0,
        local: List(), streak: 0, bypassed: 0, renewed: false,
        hasRun: w == 1, threadNum: w,
      }),
      outside: List(), next: 3, claimed: 2, rejected: 0,
      nextThread: 2, maxRanThread: 2,
      closed: false, dropped: false, acceptedAtClose: 0,
      disorder: false, spare: false, leftEarly: false, startedEagerly: false, missedExpiry: false,
      full: false,
    }

  action initMode(mode: Mode): bool = {
    nondet held = 0.to(2).oneOf()
    nondet streak = 0.to(cap).oneOf()
    nondet behindPeer = Set(true, false).oneOf()
    nondet lifo = Set(true, false).oneOf()
    any {
      initHoldingConfig(mode, held, lifo, false),
      initBypassingConfig(mode, streak, behindPeer, lifo),
      initSpareSignal(mode),
    }
  }

  action init = initMode(Fixed)
  action initLifo = initMode(Lifo)
  action initFifoWhenLifo = initMode(FifoWhenLifo)
  action initEagerStart = initMode(EagerStart)
  action initNoIdleExpiry = initMode(NoIdleExpiry)
  action initMissLocalWake = initMode(MissLocalWake)
  action initOneSignal = initMode(OneSignal)
  action initDuplicateWake = initMode(DuplicateWake)
  action initIgnoreCap = initMode(IgnoreCap)
  action initIgnorePeers = initMode(IgnorePeers)
  action initDiscard = initMode(Discard)
  action initAcceptLate = initMode(AcceptLate)
  action initLeaveEarly = initMode(LeaveEarly)
  action initAbandon = initMode(Abandon)
  action initCountEnded = initMode(CountEnded)
  action initOneBusyIsFull = initMode(OneBusyIsFull)

  pure def pendingOf(st: State): int =
    st.outside.length() + st.workers.get(1).local.length() + st.workers.get(2).local.length()

  pure def count(st: State, phase: Phase): int =
    WORKERS.filter(w => st.workers.get(w).phase == phase).size()

  pure def isAtFullThrottle(st: State): bool =
    if (st.mode == OneBusyIsFull) count(st, Held) > 0
    else if (st.mode == CountEnded) count(st, Asleep) == 0
    else count(st, Asleep) + count(st, Gone) == 0

  // Marks one sleeping worker as signalled, or lazily starts a `Gone` worker
  // when no worker is asleep and the decision asks for one.
  pure def signal(st: State): State =
    val pending = pendingOf(st)
    val asleep = count(st, Asleep)
    val gone = if (st.closed) 0 else count(st, Gone)
    val signalled = count(st, Signalled)
    val wakes = wakesPeer(
      if (st.mode == OneSignal) 1 else pending,
      asleep + gone,
      if (st.mode == DuplicateWake) 0 else signalled)
    if (not(wakes)) st
    else if (asleep > 0)
      val w = if (st.workers.get(1).phase == Asleep) 1 else 2
      { ...st, spare: (st.spare or signalled >= pending),
        workers: st.workers.setBy(w, me => { ...me, phase: Signalled }) }
    else
      val w = if (st.workers.get(1).phase == Gone) 1 else 2
      val num = st.nextThread + 1
      { ...st, nextThread: num, spare: (st.spare or signalled >= pending),
        workers: st.workers.setBy(w, me =>
          { ...me, phase: Signalled, renewed: false, hasRun: false, threadNum: num }) }

  // `origin` is the submitting worker, or 0 outside the pool.
  pure def stored(st: State, origin: int): State =
    if (st.closed and st.mode != AcceptLate) { ...st, rejected: st.rejected + 1 }
    else if (origin == 0) { ...st, next: st.next + 1, outside: st.outside.append(st.next) }
    else { ...st, next: st.next + 1,
           workers: st.workers.setBy(origin, me => { ...me, local: me.local.append(st.next) }) }

  pure def announced(st: State, origin: int): State =
    if (st.mode == MissLocalWake and origin != 0) st else signal(st)

  pure def enqueue(st: State, origin: int): State =
    val kept = stored(st, origin)
    announced(kept, origin)

  pure def olderHead(a: List[int], b: List[int]): bool =
    a.length() > 0 and (b.length() == 0 or a[0] < b[0])

  // Worker `w` has no callback: it claims a task, sleeps, or ends.
  pure def taken(st: State, w: int): State =
    val me = st.workers.get(w)
    val peer = 3 - w
    val theirs = st.workers.get(peer).local
    val foreign = st.outside.length() + theirs.length()
    val counted = if (st.mode == IgnorePeers) st.outside.length() else foreign
    val own = me.local.length()
    val ranMax = if (me.threadNum > st.maxRanThread) me.threadNum else st.maxRanThread
    if (own + foreign == 0 or (st.closed and st.mode == LeaveEarly))
      { ...st,
        leftEarly: st.leftEarly or (st.closed and own + foreign > 0),
        workers: st.workers.set(w, {
          ...me, task: 0, streak: 0, bypassed: 0,
          phase: if (st.closed) Gone else Asleep,
          hasRun: if (st.closed) false else me.hasRun,
          threadNum: if (st.closed) 0 else me.threadNum,
        }) }
    else if (prefersLocal(own, counted, me.streak) or (own > 0 and st.mode == IgnoreCap))
      val newest =
        if (st.mode == Lifo) true
        else if (st.mode == FifoWhenLifo) false
        else st.lifo
      val t = if (newest) me.local[own - 1] else me.local[0]
      val expectedLocal = if (st.lifo) me.local[own - 1] else me.local[0]
      { ...st, claimed: st.claimed + 1, maxRanThread: ranMax,
        disorder: (st.disorder or t != expectedLocal),
        workers: st.workers.set(w, { ...me, phase: Held, task: t, hasRun: true,
          local: if (newest) me.local.slice(0, own - 1) else me.local.tail(),
          streak: nextStreak(me.streak, true),
          bypassed: if (foreign > 0) me.bypassed + 1 else 0 }) }
    else
      val fromPeer = olderHead(theirs, st.outside) and not(st.mode == IgnorePeers and st.outside.length() > 0)
      val t = if (fromPeer) theirs[0] else st.outside[0]
      val held = { ...me, phase: Held, task: t, hasRun: true, streak: nextStreak(me.streak, false), bypassed: 0 }
      { ...st, claimed: st.claimed + 1, maxRanThread: ranMax,
        disorder: (st.disorder or (not(fromPeer) and olderHead(theirs, st.outside))),
        outside: if (fromPeer) st.outside else st.outside.tail(),
        workers: if (fromPeer) st.workers.set(w, held).setBy(peer, p => { ...p, local: p.local.tail() })
                 else st.workers.set(w, held) }

  pure def panicked(st: State, w: int): State =
    if (st.mode == Abandon)
      { ...st,
        leftEarly: st.leftEarly or not(st.closed) or pendingOf(st) > 0,
        workers: st.workers.setBy(w, me => { ...me, phase: Gone, task: 0, hasRun: false, threadNum: 0 }) }
    else if (st.closed and pendingOf(st) == 0)
      { ...st,
        workers: st.workers.setBy(w, me => { ...me, phase: Gone, task: 0, hasRun: false, threadNum: 0 }) }
    else
      val num = st.nextThread + 1
      val replaced = {
        ...st, nextThread: num,
        workers: st.workers.setBy(w, me => { ...me, renewed: true, hasRun: false, threadNum: num }),
      }
      taken(replaced, w)

  // An idle sleeping worker ends after keep-alive timeout when no work waits.
  pure def expired(st: State, w: int): State =
    if (st.mode == NoIdleExpiry)
      { ...st, missedExpiry: true }
    else
      { ...st, workers: st.workers.setBy(w, me =>
        { ...me, phase: Gone, task: 0, streak: 0, bypassed: 0, renewed: false, hasRun: false, threadNum: 0 }) }

  pure def close(st: State): State =
    { ...st, closed: true, acceptedAtClose: st.next,
      outside: if (st.mode == Discard) List() else st.outside,
      workers: st.workers.keys().mapBy(w =>
        val me = st.workers.get(w)
        if (me.phase == Asleep) { ...me, phase: Signalled } else me) }

  def held(w: int): bool = s.workers.get(w).phase == Held

  // Apalache copies an expression into each of its uses. Choosing the state
  // between two decisions from a singleton gives it one value instead.
  action publish(origin: int): bool = {
    nondet kept = Set(stored(s, origin)).oneOf()
    s' = announced(kept, origin)
  }

  action submit = publish(0)
  action fork(w: int): bool = all { held(w), publish(w) }
  action finish(w: int): bool = all { held(w), s' = taken(s, w) }
  action panicIn(w: int): bool = all { held(w), s' = panicked(s, w) }
  action wake(w: int): bool = all { s.workers.get(w).phase == Signalled, s' = taken(s, w) }
  action idleTimeout(w: int): bool = all {
    not(s.closed), s.workers.get(w).phase == Asleep, pendingOf(s) == 0, s' = expired(s, w),
  }
  action closePool = all { not(s.closed), s' = close(s) }

  action step = any {
    submit,
    nondet w = WORKERS.oneOf()
    any { fork(w), finish(w), panicIn(w), wake(w), idleTimeout(w) },
    closePool,
  }

  // ---- Invariants

  val pending = pendingOf(s)

  // Every accepted task waits or was claimed, once.
  val conserved = s.next - 1 == s.claimed + pending
  // A claim matches configured FIFO/LIFO local order, or oldest foreign order.
  val oldestFirst = not(s.disorder)
  // While an idle or unstarted worker exists on an open pool, every waiting task
  // has a signal/spawn under way.
  val workVisible = (s.closed or count(s, Asleep) + count(s, Gone) == 0) or count(s, Signalled) >= pending
  // No signal goes out for a task that has one already.
  val noSpareSignal = not(s.spare)
  val boundedWait = WORKERS.forall(w => s.workers.get(w).bypassed <= cap)
  val admissionClosed = not(s.closed) or s.next == s.acceptedAtClose
  // No worker leaves early while work waits or abandons a panicked slot.
  val workersStay = not(s.leftEarly)
  // Workers start lazily (not eagerly at pool creation) and expire when idle.
  val lazyStart = not(s.startedEagerly)
  val idleExpires = not(s.missedExpiry)

  // The pool is full exactly while every worker has a task or a signal.
  val fullWhenNobodyIsFree =
    isAtFullThrottle(s) == WORKERS.forall(w => {
      val phase = s.workers.get(w).phase
      phase == Held or phase == Signalled
    })

  val invariant = and {
    conserved, oldestFirst, workVisible, noSpareSignal, boundedWait, admissionClosed, workersStay,
    lazyStart, idleExpires, fullWhenNobodyIsFree,
  }

  def runs(w: int, t: int): bool = s.workers.get(w).phase == Held and s.workers.get(w).task == t

  // ---- Runs

  // `fork(w)` then `finish(w)`: a callback submits its successor and returns, as
  // an actor that tells itself does.

  // The callback of task 1 blocks on its child, which the sleeping peer runs.
  run blockedCallbackChildRunsTest =
    initHolding(Fixed, 1).then(fork(1)).then(wake(2))
      .expect(runs(1, 1) and runs(2, 2) and pending == 0 and invariant)

  run burstSignalsEachSleeperTest =
    initHolding(Fixed, 0).then(submit).then(submit)
      .expect(count(s, Signalled) == 2 and pending == 2 and invariant)
      .then(submit).expect(count(s, Signalled) == 2 and pending == 3 and invariant)
      .then(wake(2)).then(wake(1))
      .expect(runs(2, 1) and runs(1, 2) and pending == 1 and invariant)

  // Worker 2 is still on its way for a task that worker 1 took. The next task
  // needs no second signal, and one more task does.
  run spareSignalServesNextTaskTest =
    initHolding(Fixed, 1).then(fork(1)).then(finish(1)).then(finish(1))
      .expect(count(s, Asleep) == 1 and count(s, Signalled) == 1 and pending == 0 and invariant)
      .then(submit).expect(count(s, Asleep) == 1 and count(s, Signalled) == 1 and invariant)
      .then(submit).expect(count(s, Signalled) == 2 and invariant)

  // The owner takes its task before the woken peer answers; the peer sleeps
  // again, and the next task wakes it again.
  run ownerWinsRaceTest =
    initHolding(Fixed, 1).then(fork(1)).then(finish(1))
      .expect(runs(1, 2) and s.workers.get(2).phase == Signalled and invariant)
      .then(wake(2)).expect(count(s, Asleep) == 1 and invariant)
      .then(submit).expect(count(s, Signalled) == 1 and invariant)

  run busyWorkersYieldToExternalTest =
    initHolding(Fixed, 2).then(submit)
      .then(fork(1)).then(finish(1)).then(fork(1)).then(finish(1))
      .then(fork(1)).then(finish(1))
      .expect(s.workers.get(1).bypassed == 3 and s.outside.length() == 1 and invariant)
      .then(fork(1)).then(finish(1)).expect(runs(1, 3) and s.workers.get(1).bypassed == 0 and invariant)

  run busyWorkerServesBlockedPeerQueueTest =
    initHolding(Fixed, 2).then(fork(2))
      .then(fork(1)).then(finish(1)).then(fork(1)).then(finish(1))
      .then(fork(1)).then(finish(1)).then(fork(1)).then(finish(1))
      .expect(runs(1, 3) and runs(2, 2) and s.workers.get(2).local.length() == 0 and invariant)

  run oldestForeignTaskFirstTest =
    initHolding(Fixed, 2).then(fork(2)).then(submit).then(finish(1))
      .expect(runs(1, 3) and invariant)
      .then(finish(1)).expect(runs(1, 4) and invariant)

  run panicLeavesQueueToReplacementTest =
    initHolding(Fixed, 2).then(fork(1)).then(panicIn(1))
      .expect(runs(1, 3) and s.workers.get(1).renewed and invariant)

  run panicDuringDrainTest =
    initHolding(Fixed, 2).then(fork(1)).then(submit).then(closePool).then(panicIn(1)).then(finish(1))
      .expect(runs(1, 4) and pending == 0 and invariant)
      .then(finish(1)).then(finish(2)).expect(count(s, Gone) == 2 and invariant)

  run shutdownRefusesReentryAndDrainsTest =
    initHolding(Fixed, 1).then(closePool).then(fork(1)).then(submit)
      .expect(s.rejected == 2 and pending == 0 and invariant)
      .then(finish(1)).expect(count(s, Gone) == 2 and invariant)

  // A signalled worker is active before it answers, and a free one is not.
  run fullThrottleFollowsTheWorkersTest =
    initHolding(Fixed, 1).expect(not(isAtFullThrottle(s)) and invariant)
      .then(submit).expect(count(s, Signalled) == 1 and isAtFullThrottle(s) and invariant)
      .then(wake(2)).expect(isAtFullThrottle(s) and invariant)
      .then(finish(1)).expect(not(isAtFullThrottle(s)) and invariant)
      .then(closePool).then(finish(2)).expect(not(isAtFullThrottle(s)) and invariant)

  run lazyStartIdleExpireAndRestartTest =
    initHolding(Fixed, 0).expect(count(s, Gone) == 2 and s.nextThread == 0 and invariant)
      .then(submit).then(wake(1)).expect(runs(1, 1) and count(s, Gone) == 1 and s.nextThread == 1 and invariant)
      .then(finish(1)).then(idleTimeout(1)).expect(count(s, Gone) == 2 and invariant)
      .then(submit).then(wake(1)).expect(runs(1, 2) and s.nextThread == 2 and invariant)

  run lifoConfigClaimsNewestLocalAndOldestForeignTest =
    initHoldingConfig(Fixed, 2, true, false).then(fork(1)).then(fork(1)).then(finish(1))
      .expect(runs(1, 4) and invariant)
      .then(finish(1)).expect(runs(1, 3) and invariant)

  // Negative controls

  run lifoViolatesTest =
    initHolding(Lifo, 2).then(fork(1)).then(fork(1)).then(finish(1))
      .expect(runs(1, 4) and not(oldestFirst) and not(invariant))

  run fifoWhenLifoViolatesTest =
    initHoldingConfig(FifoWhenLifo, 2, true, false).then(fork(1)).then(fork(1)).then(finish(1))
      .expect(runs(1, 3) and not(oldestFirst) and not(invariant))

  run eagerStartViolatesTest =
    initHolding(EagerStart, 0).expect(count(s, Asleep) == 2 and not(lazyStart) and not(invariant))

  run noIdleExpiryViolatesTest =
    initHoldingConfig(NoIdleExpiry, 1, false, true).then(finish(1)).then(idleTimeout(1))
      .expect(count(s, Asleep) == 1 and not(idleExpires) and not(invariant))

  run missLocalWakeViolatesTest =
    initHolding(MissLocalWake, 1).then(fork(1))
      .expect(count(s, Gone) == 1 and pending == 1 and not(workVisible) and not(invariant))

  run oneSignalViolatesTest =
    initHolding(OneSignal, 0).then(submit).then(submit).then(wake(1))
      .expect(count(s, Gone) == 1 and pending == 1 and not(workVisible) and not(invariant))

  run duplicateWakeViolatesTest =
    initHolding(DuplicateWake, 1).then(fork(1)).then(finish(1)).then(finish(1)).then(submit)
      .expect(count(s, Signalled) == 2 and pending == 1 and not(noSpareSignal) and not(invariant))

  run ignoreCapViolatesTest =
    initHolding(IgnoreCap, 2).then(submit)
      .then(fork(1)).then(finish(1)).then(fork(1)).then(finish(1))
      .then(fork(1)).then(finish(1)).then(fork(1)).then(finish(1))
      .expect(s.workers.get(1).bypassed == 4 and not(boundedWait) and not(invariant))

  run ignorePeersViolatesTest =
    initHolding(IgnorePeers, 2).then(fork(2))
      .then(fork(1)).then(finish(1)).then(fork(1)).then(finish(1))
      .then(fork(1)).then(finish(1)).then(fork(1)).then(finish(1))
      .expect(s.workers.get(1).bypassed == 4 and not(boundedWait) and not(invariant))

  run discardViolatesTest =
    initHolding(Discard, 2).then(submit).then(closePool)
      .expect(pending == 0 and s.claimed == 2 and not(conserved) and not(invariant))

  run acceptLateViolatesTest =
    initHolding(AcceptLate, 2).then(closePool).then(submit)
      .expect(s.rejected == 0 and not(admissionClosed) and not(invariant))

  run leaveEarlyViolatesTest =
    initHolding(LeaveEarly, 2).then(submit).then(closePool).then(finish(1))
      .expect(pending == 1 and count(s, Gone) == 1 and not(workersStay) and not(invariant))

  run abandonViolatesTest =
    initHolding(Abandon, 2).then(panicIn(1))
      .expect(count(s, Gone) == 1 and not(workersStay) and not(invariant))

  run countEndedViolatesTest =
    initHolding(CountEnded, 1).then(closePool)
      .expect(isAtFullThrottle(s) and count(s, Gone) == 1 and not(fullWhenNobodyIsFree) and not(invariant))

  run oneBusyIsFullViolatesTest =
    initHolding(OneBusyIsFull, 1)
      .expect(isAtFullThrottle(s) and count(s, Gone) == 1 and not(fullWhenNobodyIsFree) and not(invariant))
}

// The replay runs one input and then lets every signalled worker answer: the
// states between two inputs that the real executor also reaches, which the MBT
// compares. It is apart from the model because Apalache expands every
// definition of a module, and these nest several claims.
module std_fork_join_executor_replay {
  import std_fork_join_executor.*

  // `hold0` to `hold2` name the start for the driver.
  action hold0(mode: Mode, lifo: bool, expires: bool): bool = initHoldingConfig(mode, 0, lifo, expires)
  action hold1(mode: Mode, lifo: bool, expires: bool): bool = initHoldingConfig(mode, 1, lifo, expires)
  action hold2(mode: Mode, lifo: bool, expires: bool): bool = initHoldingConfig(mode, 2, lifo, expires)
  action startConfig(mode: Mode, lifo: bool, expires: bool): bool =
    any { hold0(mode, lifo, expires), hold1(mode, lifo, expires), hold2(mode, lifo, expires) }
  action startMode(mode: Mode): bool = startConfig(mode, false, false)

  action start = startConfig(Fixed, false, false)
  action startLifoPool = startConfig(Fixed, true, false)
  action startExpiringPool = {
    nondet lifo = Set(false, true).oneOf()
    startConfig(Fixed, lifo, true)
  }
  action startLifo = startConfig(Lifo, false, false)
  action startFifoWhenLifo = startConfig(FifoWhenLifo, true, false)
  action startEagerStart = startConfig(EagerStart, false, false)
  action startNoIdleExpiry = startConfig(NoIdleExpiry, false, true)
  action startMissLocalWake = startMode(MissLocalWake)
  action startOneSignal = startMode(OneSignal)
  action startDuplicateWake = startMode(DuplicateWake)
  action startIgnoreCap = startMode(IgnoreCap)
  action startIgnorePeers = startMode(IgnorePeers)
  action startDiscard = startMode(Discard)
  action startAcceptLate = startMode(AcceptLate)
  action startLeaveEarly = startMode(LeaveEarly)
  action startAbandon = startMode(Abandon)
  action startCountEnded = startMode(CountEnded)
  action startOneBusyIsFull = startMode(OneBusyIsFull)

  pure def answer(st: State, w: int): State =
    if (st.workers.get(w).phase == Signalled) taken(st, w) else st
  pure def expireIdle(st: State, w: int): State =
    if (st.expires and not(st.closed) and pendingOf(st) == 0 and st.workers.get(w).phase == Asleep)
      expired(st, w)
    else st
  pure def settle(st: State): State =
    val answered = answer(answer(st, 1), 2)
    val settled = expireIdle(expireIdle(answered, 1), 2)
    { ...settled, full: isAtFullThrottle(settled) }

  // Which of two sleeping threads wakes is the platform's choice. The replay
  // cannot tell them apart unless one of them replaced a panicked thread or has
  // not run a task yet.
  def sleepersAlike: bool =
    s.mode == EagerStart
      or s.workers.get(1).phase != Asleep or s.workers.get(2).phase != Asleep
      or (s.workers.get(1).renewed == s.workers.get(2).renewed
          and s.workers.get(1).hasRun and s.workers.get(2).hasRun)

  action replaySubmit = all { not(s.dropped), sleepersAlike, s.next < 12, s' = settle(enqueue(s, 0)) }
  // Two tasks arrive before a woken worker answers. Avoid bursting across one
  // renewed sleeper and one unstarted worker, where OS scheduling decides which
  // thread claims the older task.
  action replayBurst = all {
    not(s.dropped), sleepersAlike,
    count(s, Held) > 0 or s.workers.get(1).renewed == s.workers.get(2).renewed,
    s.next < 12,
    s' = settle(enqueue(enqueue(s, 0), 0)),
  }
  action replayFork(w: int): bool = all {
    not(s.dropped), held(w), s.next < 12, s' = settle(enqueue(s, w)),
  }
  action replayRepeat(w: int): bool = all {
    not(s.dropped), held(w), s.next < 12, count(s, Asleep) == 0, count(s, Gone) == 0,
    s' = settle(taken(enqueue(s, w), w)),
  }
  action replayFinish(w: int): bool = all { held(w), s' = settle(taken(s, w)) }
  action replayPanic(w: int): bool = all { held(w), s' = settle(panicked(s, w)) }
  action fork1 = replayFork(1)
  action fork2 = replayFork(2)
  action repeat1 = replayRepeat(1)
  action repeat2 = replayRepeat(2)
  action finish1 = replayFinish(1)
  action finish2 = replayFinish(2)
  action panic1 = replayPanic(1)
  action panic2 = replayPanic(2)
  action replayClose = all { not(s.closed), s' = settle(close(s)) }
  // Dropping the last handle closes the pool, and leaves nobody to submit.
  action replayDrop = all { not(s.closed), s' = { ...settle(close(s)), dropped: true } }

  action replayStep = any {
    replaySubmit, replayBurst,
    fork1, fork2, repeat1, repeat2, finish1, finish2, panic1, panic2,
    replayClose, replayDrop,
  }

  // Two fixed mixes of the same actions, which reach the claim after a long
  // local streak and the panic with a queue sooner than `replayStep`.
  action replayBusyStep = any { replaySubmit, fork2, repeat1, finish1 }
  action replayPanicStep = any { replaySubmit, fork1, panic1 }

  run dropDrainsTest =
    initHolding(Fixed, 2).then(fork1).then(replaySubmit).then(replayDrop).then(finish2).then(finish1)
      .expect(s.dropped and runs(1, 4) and runs(2, 3) and pending == 0 and invariant)

  run settledStatesKeepWorkersBusyTest =
    initHolding(Fixed, 0).then(replayBurst).then(replayBurst)
      .expect(runs(1, 1) and runs(2, 2) and s.outside.length() == 2 and invariant)
}
