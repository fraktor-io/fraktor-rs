// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// Clean-room boundary specification for `SenderThreadTrampoline`
// (`crates/fraktor-actor-adaptor-std/src/dead_letter.rs`), the dead letter
// trampoline that keeps its queue in thread-local state (#2176).
//
// Contract (from the port `DeadLetterTrampoline`):
//   - The outermost `run` on a thread runs its job, then every job a nested
//     `run` queued meanwhile, first in first out, each after the previous one
//     has returned: jobs never nest.
//   - When a job panics, the outermost run clears the thread's state and
//     drops the jobs still queued, so later runs on the thread work again.
//   - A queued job dropped that way may itself call `run` from its `Drop`;
//     that call runs as a new outermost run.
//
// Rust-specific transitions:
//   (1) deferred : a nested `run` queues its job until the outer job returns.
//   (2) unwound before completion : a panicking job drops the queued jobs.
//   (3) re-entry : the `Drop` of a dropped job calls `run` again.
//
// Events are encoded as `10 * job + 1` (start) and `10 * job + 2` (end).
//
// Broken modes (negative controls):
//   NestedRunsInline : (1) a nested `run` runs its job inside the outer job
//   StuckAfterPanic  : (2) a panic leaves the thread marked as running
//   DropInsideBorrow : (3) the queued jobs are dropped while the queue is
//                      borrowed, so the re-entrant `run` is lost
module std_dead_letter_trampoline {
  type Mode =
    | Fixed
    | NestedRunsInline
    | StuckAfterPanic
    | DropInsideBorrow

  type State = {
    mode: Mode,
    next: int,
    events: List[int],
    dropped: Set[int],
    lost: Set[int],
    panics: int,
    stuck: bool,
    maxDepth: int,
  }

  var s: State

  action initWith(mode: Mode): bool =
    s' = { mode: mode, next: 0, events: List(), dropped: Set(), lost: Set(), panics: 0, stuck: false, maxDepth: 0 }

  action init = initWith(Fixed)
  action initNestedRunsInline = initWith(NestedRunsInline)
  action initStuckAfterPanic = initWith(StuckAfterPanic)
  action initDropInsideBorrow = initWith(DropInsideBorrow)

  pure def started(j: int): int = 10 * j + 1
  pure def ended(j: int): int = 10 * j + 2

  // An outermost run of job `j`; a thread left marked as running queues it.
  def runFlatFrom(st: State, j: int): State =
    if (st.stuck)
      st
    else
      { ...st, events: st.events.append(started(j)).append(ended(j)), maxDepth: if (st.maxDepth < 1) 1 else st.maxDepth }

  action runFlat = all {
    s.next < 6,
    val j = s.next + 1
    s' = runFlatFrom({ ...s, next: j }, j),
  }

  // Job `a` publishes `b` and `c` from inside its body.
  action runNesting = all {
    s.next < 4,
    not(s.stuck),
    val a = s.next + 1
    val b = a + 1
    val c = a + 2
    val counted = { ...s, next: c }
    if (s.mode == NestedRunsInline)
      s' = { ...counted, maxDepth: 2,
             events: s.events.concat([started(a), started(b), ended(b), started(c), ended(c), ended(a)]) }
    else
      s' = { ...counted, maxDepth: if (s.maxDepth < 1) 1 else s.maxDepth,
             events: s.events.concat([started(a), ended(a), started(b), ended(b), started(c), ended(c)]) },
  }

  // Job `a` publishes `b`, then panics.
  action runPanicking = all {
    s.next < 5,
    not(s.stuck),
    val a = s.next + 1
    val b = a + 1
    s' = { ...s, next: b, events: s.events.append(started(a)), dropped: s.dropped.union(Set(b)),
           panics: s.panics + 1, stuck: s.mode == StuckAfterPanic },
  }

  // Job `a` publishes `b`, whose `Drop` runs `c`, then panics.
  action runPanickingReentrantDrop = all {
    s.next < 4,
    not(s.stuck),
    val a = s.next + 1
    val b = a + 1
    val c = a + 2
    val unwound = { ...s, next: c, events: s.events.append(started(a)), dropped: s.dropped.union(Set(b)),
                    panics: s.panics + 1 }
    if (s.mode == DropInsideBorrow)
      s' = { ...unwound, lost: s.lost.union(Set(c)) }
    else
      s' = { ...unwound, events: unwound.events.append(started(c)).append(ended(c)) },
  }

  action idle = s' = s

  action step = any {
    runFlat,
    runNesting,
    runPanicking,
    runPanickingReentrantDrop,
    idle,
  }

  // (1) jobs never nest.
  val jobsNeverNest =
    s.maxDepth <= 1
  // (2) a panic never leaves the thread unable to run.
  val runsAfterPanic =
    not(s.stuck)
  // (3) a run from a dropped job's `Drop` is never lost.
  val reentrantRunIsNeverLost =
    s.lost == Set()
  val droppedJobNeverStarts =
    s.dropped.forall(j => s.events.foldl(true, (ok, e) => ok and e != started(j)))

  val invariant =
    jobsNeverNest
      and runsAfterPanic
      and reentrantRunIsNeverLost
      and droppedJobNeverStarts

  run nestedRunsAreFlattenedTest =
    initWith(Fixed)
      .then(runNesting)
      .then(runFlat)
      .expect(s.events.length() == 8 and invariant)

  run panicDropsQueuedAndRecoversTest =
    initWith(Fixed)
      .then(runPanicking)
      .then(runFlat)
      .expect(s.dropped == Set(2) and s.events == [11, 31, 32] and invariant)

  run droppedJobRunsAgainFromDropTest =
    initWith(Fixed)
      .then(runPanickingReentrantDrop)
      .then(runFlat)
      .expect(s.events == [11, 31, 32, 41, 42] and invariant)

  // Negative controls
  run nestedRunsInlineViolatesInvariantTest =
    initWith(NestedRunsInline)
      .then(runNesting)
      .expect(not(jobsNeverNest) and not(invariant))

  run stuckAfterPanicViolatesInvariantTest =
    initWith(StuckAfterPanic)
      .then(runPanicking)
      .then(runFlat)
      .expect(s.events == [11] and not(runsAfterPanic) and not(invariant))

  run dropInsideBorrowViolatesInvariantTest =
    initWith(DropInsideBorrow)
      .then(runPanickingReentrantDrop)
      .expect(s.lost == Set(3) and not(reentrantRunIsNeverLost) and not(invariant))
}
