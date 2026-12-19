// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// Clean-room boundary specification for the standard library's deadline timer
// (`crates/fraktor-actor-adaptor-std/src/deadline.rs`: `DeadlineTimer` for
// `StdExecutionHost`, its timer thread and its delivery threads) (#2176).
//
// Contract (from the port `DeadlineTimer`):
//   - `schedule_after(delay, decide)` runs `decide` once, `delay` from now, on
//     the timer's own thread, and returns the job that stops it.
//   - What `decide` hands back runs on a delivery thread, so a delivery that
//     blocks does not delay another deadline's delivery.
//   - Stopping and running exclude each other: a stop that comes first means
//     nothing runs; a stop after `decide` ran does nothing. Dropping the stop
//     job without running it stops nothing.
//   - `decide` runs without the timer's queue held, so it may schedule again.
//
// Rust-specific transitions:
//   (1) in-flight : a delivery that blocks while another deadline is due.
//   (2) stopped / dropped before completion : the stop job run, or dropped,
//       before the deadline.
//   (3) re-entry : a decision schedules another deadline from the timer thread.
//
// Broken modes (negative controls):
//   CancelIgnored        : (2) a stop before the deadline does not stop it
//   CancelOnDrop         : (2) dropping the stop job stops the decision
//   SingleDeliveryThread : (1) a blocked delivery holds back the next one
//   DecideUnderLock      : (3) `decide` runs with the queue held and its
//                          re-entrant schedule blocks the timer
//   SpawnFailStalls      : (1) worker spawn fails with no live worker and the
//                          queued delivery stalls until a later submit (#163);
//                          inline fallback applies strictly when totalWorkers == 0
//                          and OS thread creation fails
module std_deadline_timer {
  type Mode =
    | Fixed
    | CancelIgnored
    | CancelOnDrop
    | SingleDeliveryThread
    | DecideUnderLock
    | SpawnFailStalls

  type PoolDecision =
    | NotifyIdle
    | SpawnWorker
    | RunInline
    | NotifyExisting
    | Done

  type Kind =
    | NoDelivery
    | Delivers
    | BlockingDelivery
    | Reschedules
    | SpawnFailDelivery

  type Phase =
    | Idle
    | Pending
    | Cancelled
    | Decided
    | AwaitingDelivery
    | Delivering
    | Delivered
    | Stuck

  type State = {
    mode: Mode,
    next: int,
    phase: int -> Phase,
    stopped: Set[int],
    stoppedEarly: Set[int],
    dropped: Set[int],
    timerStuck: bool,
  }

  pure val DECISIONS = Set(1, 2, 3, 4)

  var s: State

  action initWith(mode: Mode): bool =
    s' = { mode: mode, next: 0, phase: DECISIONS.mapBy(_ => Idle), stopped: Set(), stoppedEarly: Set(), dropped: Set(), timerStuck: false }

  action init = initWith(Fixed)
  action initCancelIgnored = initWith(CancelIgnored)
  action initCancelOnDrop = initWith(CancelOnDrop)
  action initSingleDeliveryThread = initWith(SingleDeliveryThread)
  action initDecideUnderLock = initWith(DecideUnderLock)
  action initSpawnFailStalls = initWith(SpawnFailStalls)

  pure def decidePoolSubmit(queueLen: int, idleWorkers: int): PoolDecision =
    if (queueLen <= 0) Done
    else if (idleWorkers >= queueLen) NotifyIdle
    else SpawnWorker

  pure def decidePoolSpawnFailure(queueLen: int, totalWorkers: int): PoolDecision =
    if (queueLen <= 0) Done
    else if (totalWorkers <= 0) RunInline
    else NotifyExisting

  pure def shouldRetirePoolWorker(queueLen: int, totalWorkers: int, minIdleWorkers: int, timedOut: bool): bool =
    queueLen == 0 and timedOut and totalWorkers > minIdleWorkers

  def busyDelivery(st: State): bool =
    DECISIONS.exists(d => st.phase.get(d) == Delivering)

  // The timer runs the decision `d` of kind `k` at its deadline.
  def decide(st: State, d: int, k: Kind): State =
    if (st.timerStuck)
      { ...st, phase: st.phase.set(d, Pending) }
    else if (k == NoDelivery)
      { ...st, phase: st.phase.set(d, Decided) }
    else if (k == Reschedules)
      if (st.mode == DecideUnderLock)
        { ...st, phase: st.phase.set(d, Stuck).set(d + 1, Pending), timerStuck: true }
      else
        { ...st, phase: st.phase.set(d, Decided).set(d + 1, Decided) }
    else if (k == SpawnFailDelivery)
      if (st.mode == SpawnFailStalls)
        { ...st, phase: st.phase.set(d, AwaitingDelivery) }
      else if (decidePoolSpawnFailure(1, 0) == RunInline)
        { ...st, phase: st.phase.set(d, Delivered) }
      else
        { ...st, phase: st.phase.set(d, AwaitingDelivery) }
    else if (st.mode == SingleDeliveryThread and busyDelivery(st))
      { ...st, phase: st.phase.set(d, AwaitingDelivery) }
    else if (k == BlockingDelivery)
      { ...st, phase: st.phase.set(d, Delivering) }
    else
      { ...st, phase: st.phase.set(d, Delivered) }

  action scheduleDue(k: Kind): bool = all {
    s.next < 3,
    val d = s.next + 1
    s' = decide({ ...s, next: if (k == Reschedules) d + 1 else d }, d, k),
  }

  action scheduleSoon = all {
    s.next < 4,
    val d = s.next + 1
    s' = { ...s, next: d, phase: s.phase.set(d, Pending) },
  }

  action cancel(d: int): bool = all {
    s.phase.get(d) != Idle,
    not(s.stopped.contains(d)),
    not(s.dropped.contains(d)),
    val early = s.phase.get(d) == Pending
    val marked = { ...s, stopped: s.stopped.union(Set(d)),
                   stoppedEarly: if (early) s.stoppedEarly.union(Set(d)) else s.stoppedEarly }
    if (early and s.mode != CancelIgnored)
      s' = { ...marked, phase: s.phase.set(d, Cancelled) }
    else
      s' = marked,
  }

  action dropHandle(d: int): bool = all {
    s.phase.get(d) == Pending,
    not(s.stopped.contains(d)),
    not(s.dropped.contains(d)),
    val marked = { ...s, dropped: s.dropped.union(Set(d)) }
    if (s.mode == CancelOnDrop)
      s' = { ...marked, phase: s.phase.set(d, Cancelled) }
    else
      s' = marked,
  }

  // The soon deadlines pass: every decision still pending runs.
  action elapse = all {
    not(s.timerStuck),
    s' = { ...s, phase: DECISIONS.mapBy(d => if (s.phase.get(d) == Pending) Decided else s.phase.get(d)) },
  }

  action releaseDelivery = all {
    busyDelivery(s),
    s' = { ...s, phase: DECISIONS.mapBy(d =>
      if (s.phase.get(d) == Delivering or s.phase.get(d) == AwaitingDelivery) Delivered else s.phase.get(d)) },
  }

  action idle = s' = s

  action step = any {
    nondet k = oneOf(Set(NoDelivery, Delivers, BlockingDelivery, Reschedules, SpawnFailDelivery))
    scheduleDue(k),
    scheduleSoon,
    nondet d = oneOf(DECISIONS)
    any { cancel(d), dropHandle(d) },
    elapse,
    releaseDelivery,
    idle,
  }

  // (2) a stop that came before the deadline keeps the decision from running.
  val stoppedBeforeDeadlineNeverRuns =
    s.stoppedEarly.forall(d => s.phase.get(d) == Cancelled)
  // (2) dropping the stop job stops nothing.
  val droppedStopJobStopsNothing =
    s.dropped.forall(d => s.phase.get(d) != Cancelled)
  // (1) a delivery never waits for another one.
  val deliveryNeverWaits =
    DECISIONS.forall(d => s.phase.get(d) != AwaitingDelivery)
  // (3) a decision that schedules again never stops the timer.
  val timerNeverStuck =
    not(s.timerStuck)

  val invariant =
    stoppedBeforeDeadlineNeverRuns
      and droppedStopJobStopsNothing
      and deliveryNeverWaits
      and timerNeverStuck

  run dueDecisionDeliversTest =
    initWith(Fixed)
      .then(scheduleDue(Delivers))
      .then(scheduleDue(NoDelivery))
      .expect(s.phase.get(1) == Delivered and s.phase.get(2) == Decided and invariant)

  run stopBeforeDeadlineStopsTest =
    initWith(Fixed)
      .then(scheduleSoon)
      .then(cancel(1))
      .then(elapse)
      .expect(s.phase.get(1) == Cancelled and invariant)

  run stopAfterRunDoesNothingTest =
    initWith(Fixed)
      .then(scheduleDue(NoDelivery))
      .then(cancel(1))
      .expect(s.phase.get(1) == Decided and invariant)

  run droppedStopJobStillRunsTest =
    initWith(Fixed)
      .then(scheduleSoon)
      .then(dropHandle(1))
      .then(elapse)
      .expect(s.phase.get(1) == Decided and invariant)

  run blockedDeliveryDoesNotDelayOthersTest =
    initWith(Fixed)
      .then(scheduleDue(BlockingDelivery))
      .then(scheduleDue(Delivers))
      .then(releaseDelivery)
      .expect(s.phase.get(1) == Delivered and s.phase.get(2) == Delivered and invariant)

  run decisionReschedulesFromTimerThreadTest =
    initWith(Fixed)
      .then(scheduleDue(Reschedules))
      .expect(s.phase.get(1) == Decided and s.phase.get(2) == Decided and invariant)

  run spawnFailureStillDeliversTest =
    initWith(Fixed)
      .then(scheduleDue(SpawnFailDelivery))
      .expect(s.phase.get(1) == Delivered and invariant)

  // Negative controls
  run cancelIgnoredViolatesInvariantTest =
    initWith(CancelIgnored)
      .then(scheduleSoon)
      .then(cancel(1))
      .then(elapse)
      .expect(s.phase.get(1) == Decided and not(stoppedBeforeDeadlineNeverRuns) and not(invariant))

  run cancelOnDropViolatesInvariantTest =
    initWith(CancelOnDrop)
      .then(scheduleSoon)
      .then(dropHandle(1))
      .then(elapse)
      .expect(s.phase.get(1) == Cancelled and not(droppedStopJobStopsNothing) and not(invariant))

  run singleDeliveryThreadViolatesInvariantTest =
    initWith(SingleDeliveryThread)
      .then(scheduleDue(BlockingDelivery))
      .then(scheduleDue(Delivers))
      .expect(s.phase.get(2) == AwaitingDelivery and not(deliveryNeverWaits) and not(invariant))

  run decideUnderLockViolatesInvariantTest =
    initWith(DecideUnderLock)
      .then(scheduleDue(Reschedules))
      .expect(s.phase.get(1) == Stuck and not(timerNeverStuck) and not(invariant))

  run spawnFailStallsViolatesInvariantTest =
    initWith(SpawnFailStalls)
      .then(scheduleDue(SpawnFailDelivery))
      .expect(s.phase.get(1) == AwaitingDelivery and not(deliveryNeverWaits) and not(invariant))
}
