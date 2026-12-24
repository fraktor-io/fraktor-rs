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
// This model verifies the default FIFO peeking mode; `ForkJoinConfig` also
// supports LIFO peeking and configurable keep-alive expiry (#2399). Pekko
// specifies neither a wake count, nor a local limit, nor what a panic does
// to a thread: the wake rule, the cap, `Drop`, and the replacement of a
// thread after an unwind are Rust-specific paths with no upstream counterpart.
// `isAtFullThrottle` is `PekkoForkJoinPool.atFullThrottle`
// (`ForkJoinExecutorConfigurator.scala:72`): as many active threads as the
// configured parallelism, here two. An ended worker is not active. Pekko's code
// does not settle whether a signalled worker is active before it takes its
// task. Here it is, as one more task would wait. `Asleep` also stands for a
// worker whose thread has not come yet.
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
//   Lifo          : a queue yields its newest task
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
  }

  type State = {
    mode: Mode,
    workers: int -> Worker,
    outside: List[int],
    next: int,
    claimed: int,
    rejected: int,
    closed: bool,
    dropped: bool,
    // Ghosts: the tasks taken before the shutdown, and whether a claim ever
    // passed over an older task of the queues it chose from, and whether a
    // signal ever went out beyond the tasks that wait.
    acceptedAtClose: int,
    disorder: bool,
    spare: bool,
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

  action initHolding(mode: Mode, held: int): bool =
    s' = {
      mode: mode,
      workers: WORKERS.mapBy(w => {
        phase: if (w <= held) Held else Asleep, task: if (w <= held) w else 0,
        local: List(), streak: 0, bypassed: 0, renewed: false,
      }),
      outside: List(), next: held + 1, claimed: held, rejected: 0,
      closed: false, dropped: false, acceptedAtClose: 0, disorder: false, spare: false,
      full: if (mode == OneBusyIsFull) held > 0 else held == 2,
    }

  // Two busy workers, `streak` local claims into passing over task 1, which
  // waits in `outside` or behind the callback of worker 2. Up to the numbers of
  // the tasks, `busyWorkersYieldToExternalTest` and
  // `busyWorkerServesBlockedPeerQueueTest` pass through each such state, so a
  // short check from here covers the claims around the cap.
  action initBypassing(mode: Mode, streak: int, behindPeer: bool): bool =
    s' = {
      mode: mode,
      workers: WORKERS.mapBy(w => {
        phase: Held, task: w + 1, renewed: false,
        local: if (w == 2 and behindPeer) List(1) else List(),
        streak: if (w == 1) streak else 0, bypassed: if (w == 1) streak else 0,
      }),
      outside: if (behindPeer) List() else List(1), next: 4, claimed: 2, rejected: 0,
      closed: false, dropped: false, acceptedAtClose: 0, disorder: false, spare: false,
      full: true,
    }

  // Worker 1 ran the task worker 2 was signalled for, and sleeps before worker 2
  // answers. `spareSignalServesNextTaskTest` passes through this state.
  action initSpareSignal(mode: Mode): bool =
    s' = {
      mode: mode,
      workers: WORKERS.mapBy(w => {
        phase: if (w == 1) Asleep else Signalled, task: 0,
        local: List(), streak: 0, bypassed: 0, renewed: false,
      }),
      outside: List(), next: 3, claimed: 2, rejected: 0,
      closed: false, dropped: false, acceptedAtClose: 0, disorder: false, spare: false,
      full: false,
    }

  action initMode(mode: Mode): bool = {
    nondet held = 0.to(2).oneOf()
    nondet streak = 0.to(cap).oneOf()
    nondet behindPeer = Set(true, false).oneOf()
    any { initHolding(mode, held), initBypassing(mode, streak, behindPeer), initSpareSignal(mode) }
  }

  action init = initMode(Fixed)
  action initLifo = initMode(Lifo)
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

  // Marks one sleeping worker as signalled when the decision asks for it.
  pure def signal(st: State): State =
    val signalled = count(st, Signalled)
    val wakes = wakesPeer(
      if (st.mode == OneSignal) 1 else pendingOf(st), count(st, Asleep),
      if (st.mode == DuplicateWake) 0 else signalled)
    if (not(wakes)) st
    else
      val w = if (st.workers.get(1).phase == Asleep) 1 else 2
      { ...st, spare: (st.spare or signalled >= pendingOf(st)),
        workers: st.workers.setBy(w, me => { ...me, phase: Signalled }) }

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
    if (own + foreign == 0 or (st.closed and st.mode == LeaveEarly))
      { ...st, workers: st.workers.set(w, { ...me, task: 0, streak: 0, bypassed: 0,
                                            phase: if (st.closed) Gone else Asleep }) }
    else if (prefersLocal(own, counted, me.streak) or (own > 0 and st.mode == IgnoreCap))
      val newest = st.mode == Lifo
      val t = if (newest) me.local[own - 1] else me.local[0]
      { ...st, claimed: st.claimed + 1, disorder: (st.disorder or t != me.local[0]),
        workers: st.workers.set(w, { ...me, phase: Held, task: t,
          local: if (newest) me.local.slice(0, own - 1) else me.local.tail(),
          streak: nextStreak(me.streak, true),
          bypassed: if (foreign > 0) me.bypassed + 1 else 0 }) }
    else
      val fromPeer = olderHead(theirs, st.outside) and not(st.mode == IgnorePeers and st.outside.length() > 0)
      val t = if (fromPeer) theirs[0] else st.outside[0]
      val held = { ...me, phase: Held, task: t, streak: nextStreak(me.streak, false), bypassed: 0 }
      { ...st, claimed: st.claimed + 1,
        disorder: (st.disorder or (not(fromPeer) and olderHead(theirs, st.outside))),
        outside: if (fromPeer) st.outside else st.outside.tail(),
        workers: if (fromPeer) st.workers.set(w, held).setBy(peer, p => { ...p, local: p.local.tail() })
                 else st.workers.set(w, held) }

  pure def panicked(st: State, w: int): State =
    if (st.mode == Abandon)
      { ...st, workers: st.workers.setBy(w, me => { ...me, phase: Gone, task: 0 }) }
    else
      val replaced = { ...st, workers: st.workers.setBy(w, me => { ...me, renewed: true }) }
      taken(replaced, w)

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
  action closePool = all { not(s.closed), s' = close(s) }

  action step = any {
    submit,
    nondet w = WORKERS.oneOf()
    any { fork(w), finish(w), panicIn(w), wake(w) },
    closePool,
  }

  // ---- Invariants

  val pending = pendingOf(s)

  // Every accepted task waits or was claimed, once.
  val conserved = s.next - 1 == s.claimed + pending
  // A claim takes the oldest task of the own queue, or the oldest foreign one.
  val oldestFirst = not(s.disorder)
  // While a worker sleeps, every task that waits has a signal of its own under
  // way: a callback that blocks on the task it submitted cannot strand it, and
  // no claim has to pass a signal on.
  val workVisible = count(s, Asleep) == 0 or count(s, Signalled) >= pending
  // No signal goes out for a task that has one already.
  val noSpareSignal = not(s.spare)
  val boundedWait = WORKERS.forall(w => s.workers.get(w).bypassed <= cap)
  val admissionClosed = not(s.closed) or s.next == s.acceptedAtClose
  // A worker ends only after shutdown, and not before the queues are empty.
  val workersStay = count(s, Gone) == 0 or (s.closed and pending == 0)

  // The pool is full exactly while every worker has a task or a signal.
  val fullWhenNobodyIsFree =
    isAtFullThrottle(s) == WORKERS.forall(w => {
      val phase = s.workers.get(w).phase
      phase == Held or phase == Signalled
    })

  val invariant = and {
    conserved, oldestFirst, workVisible, noSpareSignal, boundedWait, admissionClosed, workersStay,
    fullWhenNobodyIsFree,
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
      .then(wake(2)).then(finish(1)).expect(count(s, Gone) == 2 and invariant)

  // A signalled worker is active before it answers, and a free one is not.
  run fullThrottleFollowsTheWorkersTest =
    initHolding(Fixed, 1).expect(not(isAtFullThrottle(s)) and invariant)
      .then(submit).expect(count(s, Signalled) == 1 and isAtFullThrottle(s) and invariant)
      .then(wake(2)).expect(isAtFullThrottle(s) and invariant)
      .then(finish(1)).expect(not(isAtFullThrottle(s)) and invariant)
      .then(closePool).then(finish(2)).expect(not(isAtFullThrottle(s)) and invariant)

  // Negative controls

  run lifoViolatesTest =
    initHolding(Lifo, 2).then(fork(1)).then(fork(1)).then(finish(1))
      .expect(runs(1, 4) and not(oldestFirst) and not(invariant))

  run missLocalWakeViolatesTest =
    initHolding(MissLocalWake, 1).then(fork(1))
      .expect(count(s, Asleep) == 1 and pending == 1 and not(workVisible) and not(invariant))

  run oneSignalViolatesTest =
    initHolding(OneSignal, 0).then(submit).then(submit).then(wake(1))
      .expect(count(s, Asleep) == 1 and pending == 1 and not(workVisible) and not(invariant))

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
    initHolding(CountEnded, 1).then(closePool).then(wake(2))
      .expect(isAtFullThrottle(s) and count(s, Gone) == 1 and not(fullWhenNobodyIsFree) and not(invariant))

  run oneBusyIsFullViolatesTest =
    initHolding(OneBusyIsFull, 1)
      .expect(isAtFullThrottle(s) and count(s, Asleep) == 1 and not(fullWhenNobodyIsFree) and not(invariant))
}

// The replay runs one input and then lets every signalled worker answer: the
// states between two inputs that the real executor also reaches, which the MBT
// compares. It is apart from the model because Apalache expands every
// definition of a module, and these nest several claims.
module std_fork_join_executor_replay {
  import std_fork_join_executor.*

  // `hold0` to `hold2` name the start for the driver.
  action hold0(mode: Mode): bool = initHolding(mode, 0)
  action hold1(mode: Mode): bool = initHolding(mode, 1)
  action hold2(mode: Mode): bool = initHolding(mode, 2)
  action startMode(mode: Mode): bool = any { hold0(mode), hold1(mode), hold2(mode) }

  action start = startMode(Fixed)
  action startLifo = startMode(Lifo)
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
  pure def settle(st: State): State =
    val settled = answer(answer(st, 1), 2)
    { ...settled, full: isAtFullThrottle(settled) }

  // Which of two sleeping threads wakes is the platform's choice. The replay
  // cannot tell them apart unless one of them replaced a panicked thread.
  def sleepersAlike: bool =
    s.workers.get(1).phase != Asleep or s.workers.get(2).phase != Asleep
      or s.workers.get(1).renewed == s.workers.get(2).renewed

  action replaySubmit = all { not(s.dropped), sleepersAlike, s.next < 12, s' = settle(enqueue(s, 0)) }
  // Two tasks arrive before a woken worker answers.
  action replayBurst = all {
    not(s.dropped), sleepersAlike, s.next < 12,
    s' = settle(enqueue(enqueue(s, 0), 0)),
  }
  action replayFork(w: int): bool = all {
    not(s.dropped), held(w), s.next < 12, s' = settle(enqueue(s, w)),
  }
  action replayRepeat(w: int): bool = all {
    not(s.dropped), held(w), s.next < 12, count(s, Asleep) == 0, s' = settle(taken(enqueue(s, w), w)),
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
