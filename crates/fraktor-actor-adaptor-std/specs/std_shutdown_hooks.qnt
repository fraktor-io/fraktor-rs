// SPDX-License-Identifier: Apache-2.0
// spec-kind: boundary
// Clean-room boundary specification of the process-wide shutdown hook registry
// (`crates/fraktor-actor-adaptor-std/src/shutdown_hooks/shutdown_hook_registry.rs`
// and `unix_signal_handler.rs`, #143):
//   - Hooks can be added and removed before shutdown starts.
//   - Removing a hook prevents it from running at shutdown.
//   - The first trigger (SIGTERM/SIGINT/atexit) moves `Open` to `Running`,
//     starts each currently registered hook once, and clears the registry;
//     `completeHooks` moves `Running` to `Completed` once every hook finished
//     (directly to `Completed` when no hook was registered). Removed hooks stay
//     recorded in `cancelled` so the invariant can reject running one of them.
//   - A later trigger from outside the hooks waits while `Running` and returns
//     when the hooks complete; in `Completed` it returns at once and runs
//     nothing. A trigger from inside a running hook returns at once.
//   - Any `addHook` or `removeHook` after the first trigger returns
//     `ShutdownInProgress` (`lastRejected = true`).
//
// Broken modes (negative controls):
//   AllowLateAdd            : accepts `addHook` after shutdown began
//   RunCancelledHook        : executes a hook that was removed before shutdown
//   RunTwiceOnSecondTrigger : executes hooks again on a second shutdown trigger
//                             (with two hooks and with one)
//   ReturnWithoutWaiting    : a second trigger returns while hooks still run
//   ReentrantWaits          : a trigger from inside a hook waits on itself
module std_shutdown_hooks {
  type Mode =
    | Fixed
    | AllowLateAdd
    | RunCancelledHook
    | RunTwiceOnSecondTrigger
    | ReturnWithoutWaiting
    | ReentrantWaits

  type Phase = Open | Running | Completed

  type State = {
    mode: Mode,
    phase: Phase,
    registered: Set[int],
    cancelled: Set[int],
    executedCount: int,
    executedSlots: Set[int],
    liveAtTrigger: Set[int],
    lastRejected: bool,
    lastTriggered: Set[int],
    secondWaiting: bool,
    secondReturned: bool,
    reentrantReturned: bool,
    reentrantBlocked: bool,
  }

  var s: State

  action initWith(mode: Mode): bool =
    s' = {
      mode: mode,
      phase: Open,
      registered: Set(),
      cancelled: Set(),
      executedCount: 0,
      executedSlots: Set(),
      liveAtTrigger: Set(),
      lastRejected: false,
      lastTriggered: Set(),
      secondWaiting: false,
      secondReturned: false,
      reentrantReturned: false,
      reentrantBlocked: false,
    }

  action init = initWith(Fixed)

  // A slot is one registration: it is added again only after its removal.
  action addHook(slot: int): bool = all {
    slot >= 1 and slot <= 2,
    s.phase != Open or not(s.registered.contains(slot)),
    if (s.phase != Open and s.mode != AllowLateAdd) {
      s' = { ...s, lastRejected: true }
    } else {
      s' = {
        ...s,
        registered: s.registered.union(Set(slot)),
        cancelled: s.cancelled.exclude(Set(slot)),
        lastRejected: false,
      }
    },
  }

  action removeHook(slot: int): bool = all {
    slot >= 1 and slot <= 2,
    if (s.phase != Open) {
      s' = { ...s, lastRejected: true }
    } else {
      s' = {
        ...s,
        registered: s.registered.exclude(Set(slot)),
        cancelled: if (s.registered.contains(slot)) s.cancelled.union(Set(slot)) else s.cancelled,
        lastRejected: false,
      }
    },
  }

  // An external shutdown entry: SIGTERM/SIGINT watcher, atexit, or console handler.
  action triggerShutdown: bool = all {
    not(s.secondWaiting),
    if (s.phase == Open) {
      val toRun = if (s.mode == RunCancelledHook) s.registered.union(s.cancelled) else s.registered
      s' = {
        ...s,
        phase: if (toRun.size() == 0) Completed else Running,
        registered: Set(),
        executedCount: s.executedCount + toRun.size(),
        executedSlots: s.executedSlots.union(toRun),
        liveAtTrigger: s.registered,
        lastRejected: false,
        lastTriggered: toRun,
      }
    } else if (s.mode == RunTwiceOnSecondTrigger) {
      s' = { ...s, executedCount: s.executedCount + s.lastTriggered.size(), lastRejected: false }
    } else if (s.phase == Running and s.mode != ReturnWithoutWaiting) {
      s' = { ...s, secondWaiting: true, lastRejected: false }
    } else {
      s' = { ...s, secondReturned: true, lastRejected: false }
    },
  }

  // Every started hook finishes; callers waiting for the run return with it.
  action completeHooks: bool = all {
    s.phase == Running,
    not(s.reentrantBlocked),
    s' = {
      ...s,
      phase: Completed,
      secondWaiting: false,
      secondReturned: s.secondReturned or s.secondWaiting,
    },
  }

  // A running hook triggers shutdown again.
  action reentrantTrigger: bool = all {
    s.phase == Running,
    not(s.reentrantBlocked),
    if (s.mode == ReentrantWaits) {
      s' = { ...s, reentrantBlocked: true }
    } else {
      s' = { ...s, reentrantReturned: true }
    },
  }

  action idle = s' = s

  action step = any {
    addHook(1),
    addHook(2),
    removeHook(1),
    removeHook(2),
    triggerShutdown,
    completeHooks,
    reentrantTrigger,
    idle,
  }

  // Once shutdown has begun, no hooks remain registered.
  val emptyAfterShutdown = s.phase != Open implies s.registered.size() == 0
  // Each hook runs at most once.
  val executedAtMostOnce = s.executedCount == s.executedSlots.size()
  // Only hooks registered when shutdown began run.
  val executedOnlyLiveHooks = s.executedSlots.subseteq(s.liveAtTrigger)
  // A hook removed before shutdown, and not added again, never runs.
  val cancelledNeverRun = s.executedSlots.intersect(s.cancelled) == Set()
  // A second external entry does not return before the hooks complete.
  val secondEntryWaitsForCompletion = s.secondReturned implies s.phase == Completed
  // A trigger from inside a running hook returns at once.
  val reentrantReturnsImmediately = not(s.reentrantBlocked)
  val invariant = all {
    emptyAfterShutdown,
    executedAtMostOnce,
    executedOnlyLiveHooks,
    cancelledNeverRun,
    secondEntryWaitsForCompletion,
    reentrantReturnsImmediately,
  }

  run addRemoveAndTriggerTest =
    initWith(Fixed)
      .then(addHook(1))
      .then(addHook(2))
      .then(removeHook(1))
      .then(triggerShutdown)
      .expect(s.phase == Running and s.executedCount == 1 and invariant)
      .then(completeHooks)
      .then(triggerShutdown)
      .expect(s.phase == Completed and s.executedCount == 1 and s.secondReturned and invariant)

  run lateAddAndRemoveRejectedTest =
    initWith(Fixed)
      .then(addHook(1))
      .then(triggerShutdown)
      .expect(s.phase == Running and s.executedCount == 1 and not(s.lastRejected))
      .then(addHook(2))
      .expect(s.lastRejected and s.registered.size() == 0 and invariant)
      .then(removeHook(1))
      .expect(s.lastRejected and invariant)
      .then(completeHooks)

  run secondEntryWaitsTest =
    initWith(Fixed)
      .then(addHook(1))
      .then(triggerShutdown)
      .then(triggerShutdown)
      .expect(s.secondWaiting and not(s.secondReturned) and invariant)
      .then(completeHooks)
      .expect(s.phase == Completed and not(s.secondWaiting) and s.secondReturned and invariant)

  run reentrantTriggerReturnsTest =
    initWith(Fixed)
      .then(addHook(1))
      .then(triggerShutdown)
      .then(reentrantTrigger)
      .expect(s.reentrantReturned and s.phase == Running and invariant)
      .then(completeHooks)
      .expect(s.phase == Completed and invariant)

  // Negative controls
  run allowLateAddViolatesInvariantTest =
    initWith(AllowLateAdd)
      .then(addHook(1))
      .then(triggerShutdown)
      .then(addHook(2))
      .expect(not(s.lastRejected) and not(emptyAfterShutdown) and not(invariant))

  run runCancelledHookDivergesTest =
    initWith(RunCancelledHook)
      .then(addHook(1))
      .then(addHook(2))
      .then(removeHook(1))
      .then(triggerShutdown)
      .expect(s.executedCount == 2 and not(cancelledNeverRun) and not(executedOnlyLiveHooks) and not(invariant))

  run runTwiceOnSecondTriggerDivergesTest =
    initWith(RunTwiceOnSecondTrigger)
      .then(addHook(1))
      .then(addHook(2))
      .then(triggerShutdown)
      .then(completeHooks)
      .then(triggerShutdown)
      .expect(s.executedCount == 4 and not(executedAtMostOnce) and not(invariant))

  run runTwiceOneHookDivergesTest =
    initWith(RunTwiceOnSecondTrigger)
      .then(addHook(1))
      .then(triggerShutdown)
      .then(completeHooks)
      .then(triggerShutdown)
      .expect(s.executedCount == 2 and not(executedAtMostOnce) and not(invariant))

  run returnWithoutWaitingDivergesTest =
    initWith(ReturnWithoutWaiting)
      .then(addHook(1))
      .then(triggerShutdown)
      .then(triggerShutdown)
      .expect(s.phase == Running and s.secondReturned and not(secondEntryWaitsForCompletion) and not(invariant))

  run reentrantWaitsDivergesTest =
    initWith(ReentrantWaits)
      .then(addHook(1))
      .then(triggerShutdown)
      .then(reentrantTrigger)
      .expect(not(s.reentrantReturned) and not(reentrantReturnsImmediately) and not(invariant))
}
