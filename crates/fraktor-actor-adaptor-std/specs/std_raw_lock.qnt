// SPDX-License-Identifier: Apache-2.0
// spec-kind: impl
// Clean-room specification of the protocol of the lock `StdLockFactory` makes
// (`crates/fraktor-actor-adaptor-std/src/sync.rs`, #2325).
//
// The lock is one byte: free, held, or held with a thread that may sleep for
// it ("contended"). A thread takes a free lock with one compare-and-set. A
// thread that finds it taken tries again a bounded number of times, then
// takes the `sleepers` mutex, swaps in "contended", and either finds the lock
// free (and holds it) or sleeps on the `wake` condition variable, which lets
// `sleepers` go in the same step. A thread that lets the lock go swaps in
// "free"; when it read "contended" it takes and drops `sleepers`, then wakes
// one sleeper. A sleeper also wakes on its own (a spurious wakeup).
//
// Rust-specific transitions:
//   (1) in-flight : a waiter between its swap and its sleep, and a releaser
//       between its swap and its wake.
//   (2) unwound before completion : a section that unwinds lets the lock go
//       through the same release (the `Held` guard), so it is not modelled
//       apart.
//   (3) re-entry : taking the lock again inside a section never returns, as
//       the port's `RawLock` contract says; it is not modelled.
//
// Broken modes (negative controls):
//   ReleaseSkipsWake      : a release that read "contended" wakes no one
//   MarkWithoutSleepers   : (1) a waiter swaps in "contended" and sleeps
//                           without holding `sleepers`, so a wake can fall
//                           between its swap and its sleep
module std_raw_lock {
  type Mode =
    | Fixed
    | ReleaseSkipsWake
    | MarkWithoutSleepers

  // Where each thread is in the protocol.
  type Pc =
    | Idle
    | Spinning
    | Marking
    | PreSleep
    | Asleep
    | Woken
    | InSection
    | Waking
    | WakeArmed

  pure val FREE = 0
  pure val HELD = 1
  pure val CONTENDED = 2
  pure val NOBODY = 0
  pure val THREADS = Set(1, 2, 3)

  var mode: Mode
  var lockState: int
  var pc: int -> Pc
  // The thread that holds `sleepers`, or `NOBODY`.
  var sleepersHolder: int
  // The threads asleep on `wake`.
  var asleep: Set[int]

  action initWith(m: Mode): bool = all {
    mode' = m,
    lockState' = FREE,
    pc' = THREADS.mapBy(_ => Idle),
    sleepersHolder' = NOBODY,
    asleep' = Set(),
  }

  action init = initWith(Fixed)

  action unchangedSleepers: bool = all { sleepersHolder' = sleepersHolder, asleep' = asleep }

  // The first compare-and-set of `lock`.
  action request(t: int): bool = all {
    pc.get(t) == Idle,
    mode' = mode,
    unchangedSleepers,
    if (lockState == FREE)
      all { lockState' = HELD, pc' = pc.set(t, InSection) }
    else
      all { lockState' = lockState, pc' = pc.set(t, Spinning) },
  }

  // One more compare-and-set of a bounded spin.
  action spin(t: int): bool = all {
    pc.get(t) == Spinning,
    lockState == FREE,
    mode' = mode,
    unchangedSleepers,
    lockState' = HELD,
    pc' = pc.set(t, InSection),
  }

  // The spin ran out: the waiter takes `sleepers` (the broken mode skips it).
  action giveUp(t: int): bool = all {
    pc.get(t) == Spinning or pc.get(t) == Woken,
    mode' = mode,
    lockState' = lockState,
    asleep' = asleep,
    if (mode == MarkWithoutSleepers)
      all { sleepersHolder' = sleepersHolder, pc' = pc.set(t, Marking) }
    else
      all { sleepersHolder == NOBODY, sleepersHolder' = t, pc' = pc.set(t, Marking) },
  }

  // The waiter swaps in "contended".
  action mark(t: int): bool = all {
    pc.get(t) == Marking,
    mode' = mode,
    lockState' = CONTENDED,
    asleep' = asleep,
    if (lockState == FREE)
      all {
        sleepersHolder' = if (sleepersHolder == t) NOBODY else sleepersHolder,
        pc' = pc.set(t, InSection),
      }
    else
      all { sleepersHolder' = sleepersHolder, pc' = pc.set(t, PreSleep) },
  }

  // `wait` lets `sleepers` go and sleeps in one step.
  action sleep(t: int): bool = all {
    pc.get(t) == PreSleep,
    mode' = mode,
    lockState' = lockState,
    sleepersHolder' = if (sleepersHolder == t) NOBODY else sleepersHolder,
    asleep' = asleep.union(Set(t)),
    pc' = pc.set(t, Asleep),
  }

  // A condition variable may wake a sleeper with no notify.
  action spuriousWake(t: int): bool = all {
    pc.get(t) == Asleep,
    mode' = mode,
    lockState' = lockState,
    sleepersHolder' = sleepersHolder,
    asleep' = asleep.exclude(Set(t)),
    pc' = pc.set(t, Woken),
  }

  // The holder swaps in "free".
  action leave(t: int): bool = all {
    pc.get(t) == InSection,
    mode' = mode,
    lockState' = FREE,
    unchangedSleepers,
    pc' = pc.set(t, if (lockState == CONTENDED and mode != ReleaseSkipsWake) Waking else Idle),
  }

  // The releaser takes and drops `sleepers`, which waits for a waiter that
  // holds it to fall asleep.
  action armWake(t: int): bool = all {
    pc.get(t) == Waking,
    sleepersHolder == NOBODY,
    mode' = mode,
    lockState' = lockState,
    unchangedSleepers,
    pc' = pc.set(t, WakeArmed),
  }

  // `notify_one` wakes one sleeper, if any.
  action wakeOne(t: int): bool = all {
    pc.get(t) == WakeArmed,
    mode' = mode,
    lockState' = lockState,
    sleepersHolder' = sleepersHolder,
    if (asleep == Set())
      all { asleep' = asleep, pc' = pc.set(t, Idle) }
    else
      nondet w = oneOf(asleep)
      all { asleep' = asleep.exclude(Set(w)), pc' = pc.set(t, Idle).set(w, Woken) },
  }

  action step = {
    nondet t = oneOf(THREADS)
    any {
      request(t),
      spin(t),
      giveUp(t),
      mark(t),
      sleep(t),
      spuriousWake(t),
      leave(t),
      armWake(t),
      wakeOne(t),
    }
  }

  // One section at a time.
  val oneHolder =
    THREADS.filter(t => pc.get(t) == InSection).size() <= 1

  // A thread in a section holds the lock.
  val heldWhileInSection =
    THREADS.exists(t => pc.get(t) == InSection) implies lockState != FREE

  // A sleeper is never forgotten: while one sleeps, the lock is contended
  // with a holder that will wake someone, or a thread is on its way to set
  // "contended" or to wake someone.
  val noSleeperForgotten =
    asleep != Set() implies (
      (lockState == CONTENDED and THREADS.exists(t => pc.get(t) == InSection))
        or THREADS.exists(t => Set(Waking, WakeArmed, Woken, Marking, PreSleep).contains(pc.get(t)))
    )

  val invariant =
    oneHolder and heldWhileInSection and noSleeperForgotten

  // Thread 2 sleeps behind thread 1, and thread 1's release hands it the lock.
  run sleeperTakesTheLockOnReleaseTest =
    initWith(Fixed)
      .then(request(1))
      .then(request(2))
      .then(giveUp(2))
      .then(mark(2))
      .then(sleep(2))
      .then(leave(1))
      .then(armWake(1))
      .then(wakeOne(1))
      .then(giveUp(2))
      .then(mark(2))
      .expect(pc.get(2) == InSection and lockState == CONTENDED and asleep == Set() and invariant)

  // A release that wakes no one leaves no sleeper behind when no one sleeps.
  run uncontendedReleaseWakesNoOneTest =
    initWith(Fixed)
      .then(request(1))
      .then(leave(1))
      .then(request(2))
      .expect(pc.get(1) == Idle and pc.get(2) == InSection and lockState == HELD and invariant)

  // The releaser's wake waits for a waiter that holds `sleepers` to sleep.
  run wakeWaitsForTheSleeperTest =
    initWith(Fixed)
      .then(request(1))
      .then(request(2))
      .then(giveUp(2))
      .then(mark(2))
      .then(leave(1))
      .expect(pc.get(1) == Waking and sleepersHolder == 2 and invariant)

  // Negative controls
  run releaseSkipsWakeViolatesInvariantTest =
    initWith(ReleaseSkipsWake)
      .then(request(1))
      .then(request(2))
      .then(giveUp(2))
      .then(mark(2))
      .then(sleep(2))
      .then(leave(1))
      .expect(asleep == Set(2) and pc.get(1) == Idle and not(noSleeperForgotten) and not(invariant))

  run markWithoutSleepersViolatesInvariantTest =
    initWith(MarkWithoutSleepers)
      .then(request(1))
      .then(request(2))
      .then(giveUp(2))
      .then(mark(2))
      .then(leave(1))
      .then(armWake(1))
      .then(wakeOne(1))
      .then(sleep(2))
      .expect(asleep == Set(2) and lockState == FREE and not(noSleeperForgotten) and not(invariant))
}
