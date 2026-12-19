// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// Clean-room boundary specification for the per-thread state of the standard
// library's adaptors (#2176):
//   - `StdExecutionHost::context_id` (`crates/fraktor-actor-adaptor-std/src/host.rs`):
//     each thread has its own context, stable for the thread's life.
//   - `RandomIdGenerator` (`crates/fraktor-actor-adaptor-std/src/id/random_id_generator.rs`):
//     the thread-local pseudo-random state is seeded on a thread's first draw
//     and advances with every draw.
//   - `StdLockFactory` (`crates/fraktor-actor-adaptor-std/src/sync.rs`): a lock
//     runs one section at a time; `try_lock` refuses while any section of the
//     lock runs, on another thread or further out on the caller's own stack;
//     a section that panics leaves the lock usable.
//
// Rust-specific transitions:
//   (1) in-flight : a section held open on one thread while another thread
//       tries the lock; the per-thread random state carried between draws.
//   (2) unwound before completion : a section that panics, after which the
//       lock still serves.
//   (3) re-entry : `try_lock` from inside a section of the same lock.
//
// Broken modes (negative controls):
//   SharedContextId      : two threads get the same context id
//   FrozenRandomState    : (1) the thread-local state does not advance
//   TryIgnoresHolder     : (1) `try_lock` runs while another thread holds the lock
//   ReentrantTryAcquires : (3) `try_lock` inside a section runs a second section
//   PoisonRefuses        : (2) a lock a panic poisoned refuses later sections
module std_thread_context {
  type Mode =
    | Fixed
    | SharedContextId
    | FrozenRandomState
    | TryIgnoresHolder
    | ReentrantTryAcquires
    | PoisonRefuses

  type Try =
    | NoTry
    | Acquired
    | Refused

  type Draws =
    | NoDraws
    | Varied
    | Frozen

  type State = {
    mode: Mode,
    seen: int -> int,
    classes: int,
    contexts: List[int],
    held: bool,
    poisoned: bool,
    sections: int,
    refusals: int,
    lastTry: Try,
    overlapped: bool,
    draws: Draws,
  }

  pure val THREADS = Set(1, 2)

  var s: State

  action initWith(mode: Mode): bool =
    s' = {
      mode: mode,
      seen: THREADS.mapBy(_ => -1),
      classes: 0,
      contexts: List(),
      held: false,
      poisoned: false,
      sections: 0,
      refusals: 0,
      lastTry: NoTry,
      overlapped: false,
      draws: NoDraws,
    }

  action init = initWith(Fixed)
  action initSharedContextId = initWith(SharedContextId)
  action initFrozenRandomState = initWith(FrozenRandomState)
  action initTryIgnoresHolder = initWith(TryIgnoresHolder)
  action initReentrantTryAcquires = initWith(ReentrantTryAcquires)
  action initPoisonRefuses = initWith(PoisonRefuses)

  // Thread `t` reads its context id; ids are compared by first appearance.
  action contextOn(t: int): bool = all {
    s.contexts.length() < 4,
    if (s.seen.get(t) >= 0)
      s' = { ...s, contexts: s.contexts.append(s.seen.get(t)) }
    else
      val id = if (s.mode == SharedContextId) 0 else s.classes
      val classes = if (s.mode == SharedContextId) 1 else s.classes + 1
      s' = { ...s, seen: s.seen.set(t, id), classes: classes, contexts: s.contexts.append(id) },
  }

  // A fresh thread draws several identifiers from its thread-local state.
  action drawIds = all {
    s.draws == NoDraws,
    s' = { ...s, draws: if (s.mode == FrozenRandomState) Frozen else Varied },
  }

  // A section that calls `try_lock` on its own lock.
  action lockWithReentrantTry = all {
    not(s.held),
    if (s.poisoned and s.mode == PoisonRefuses)
      s' = { ...s, refusals: s.refusals + 1, lastTry: NoTry }
    else if (s.mode == ReentrantTryAcquires)
      s' = { ...s, sections: s.sections + 2, lastTry: Acquired, overlapped: true }
    else
      s' = { ...s, sections: s.sections + 1, lastTry: Refused },
  }

  action panicInSection = all {
    not(s.held),
    not(s.poisoned and s.mode == PoisonRefuses),
    s' = { ...s, poisoned: true },
  }

  // Thread 1 enters a section and stays in it.
  action holdLock = all {
    not(s.held),
    not(s.poisoned and s.mode == PoisonRefuses),
    s' = { ...s, held: true },
  }

  // Thread 2 tries the lock.
  action tryFromOther = all {
    if (s.held and s.mode != TryIgnoresHolder)
      s' = { ...s, lastTry: Refused }
    else if (s.held)
      s' = { ...s, lastTry: Acquired, sections: s.sections + 1, overlapped: true }
    else if (s.poisoned and s.mode == PoisonRefuses)
      s' = { ...s, lastTry: Refused, refusals: s.refusals + 1 }
    else
      s' = { ...s, lastTry: Acquired, sections: s.sections + 1 },
  }

  action releaseLock = all {
    s.held,
    s' = { ...s, held: false, sections: s.sections + 1 },
  }

  action idle = s' = s

  action step = any {
    nondet t = oneOf(THREADS)
    contextOn(t),
    drawIds,
    lockWithReentrantTry,
    panicInSection,
    holdLock,
    tryFromOther,
    releaseLock,
    idle,
  }

  // Each thread has a context of its own.
  val contextsArePerThread =
    THREADS.forall(a => THREADS.forall(b =>
      (a != b and s.seen.get(a) >= 0 and s.seen.get(b) >= 0) implies s.seen.get(a) != s.seen.get(b)))
  // (1) the thread-local random state advances.
  val randomStateAdvances =
    s.draws != Frozen
  // (1) (3) two sections of one lock never run at once.
  val sectionsNeverOverlap =
    not(s.overlapped)
  // (2) a panic in a section never makes the lock refuse.
  val poisonNeverRefuses =
    s.refusals == 0

  val invariant =
    contextsArePerThread
      and randomStateAdvances
      and sectionsNeverOverlap
      and poisonNeverRefuses

  run contextIsStablePerThreadTest =
    initWith(Fixed)
      .then(contextOn(1))
      .then(contextOn(2))
      .then(contextOn(1))
      .expect(s.contexts == [0, 1, 0] and invariant)

  run threadLocalDrawsVaryTest =
    initWith(Fixed)
      .then(drawIds)
      .expect(s.draws == Varied and invariant)

  run reentrantTryIsRefusedTest =
    initWith(Fixed)
      .then(lockWithReentrantTry)
      .expect(s.lastTry == Refused and s.sections == 1 and invariant)

  run heldLockRefusesOtherThreadTest =
    initWith(Fixed)
      .then(holdLock)
      .then(tryFromOther)
      .then(releaseLock)
      .then(tryFromOther)
      .expect(s.lastTry == Acquired and s.sections == 2 and invariant)

  run panicLeavesLockUsableTest =
    initWith(Fixed)
      .then(panicInSection)
      .then(lockWithReentrantTry)
      .then(tryFromOther)
      .expect(s.lastTry == Acquired and s.sections == 2 and invariant)

  // Negative controls
  run sharedContextIdViolatesInvariantTest =
    initWith(SharedContextId)
      .then(contextOn(1))
      .then(contextOn(2))
      .expect(s.contexts == [0, 0] and not(contextsArePerThread) and not(invariant))

  run frozenRandomStateViolatesInvariantTest =
    initWith(FrozenRandomState)
      .then(drawIds)
      .expect(not(randomStateAdvances) and not(invariant))

  run tryIgnoresHolderViolatesInvariantTest =
    initWith(TryIgnoresHolder)
      .then(holdLock)
      .then(tryFromOther)
      .expect(s.lastTry == Acquired and not(sectionsNeverOverlap) and not(invariant))

  run reentrantTryAcquiresViolatesInvariantTest =
    initWith(ReentrantTryAcquires)
      .then(lockWithReentrantTry)
      .expect(s.lastTry == Acquired and not(sectionsNeverOverlap) and not(invariant))

  run poisonRefusesViolatesInvariantTest =
    initWith(PoisonRefuses)
      .then(panicInSection)
      .then(lockWithReentrantTry)
      .expect(s.sections == 0 and not(poisonNeverRefuses) and not(invariant))
}
