// SPDX-License-Identifier: Apache-2.0
// spec-kind: impl
// Replacing the failure catcher of a scheduler while the drop of the catcher
// it replaces calls back into the scheduler (#1433;
// crates/fraktor-actor-kernel/src/kernel/scheduler/light_array_revolver_scheduler.rs,
// `SchedulerInner::set_failure_catcher`).
//
// The scheduler keeps the installed catcher in a slot behind a spin lock. The
// `Arc` row of AGENTS.md forbids dropping a foreign object while a lock is
// held, so `set_failure_catcher` takes the replaced catcher out of the slot
// under the lock and drops it after the lock is released. A catcher whose
// `Drop` reads the scheduler's catcher takes that lock again on the same
// thread. Were the lock still held, the read would spin forever: `blocked`
// below is the state the fix rules out.
//
// Catchers are installed in the order 1, 2, 3, each one once. Catcher 1 reads
// the scheduler's catcher when it is dropped. `log` is what an observer sees,
// in order: each install, the drop of the catcher it replaced, what that drop
// read, and the return of the install.
module failure_catcher_replacement {
  pure val NONE = 0
  pure val maxCatchers = 3
  pure val reentering = Set(1)

  var slot: int
  var held: bool
  var retired: int
  var phase: str
  var log: List[str]

  // Quint has no string concatenation, so each entry of `log` is spelled out.
  pure val INSTALL = Map(1 -> "install:1", 2 -> "install:2", 3 -> "install:3")
  pure val DROP = Map(1 -> "drop:1", 2 -> "drop:2", 3 -> "drop:3")
  pure val READS = Map(0 -> "reads:none", 1 -> "reads:1", 2 -> "reads:2", 3 -> "reads:3")

  action init = all {
    slot' = NONE, held' = false, retired' = NONE, phase' = "idle", log' = [],
  }

  // The swap is one step under the lock; the lock is released before the
  // replaced catcher is dropped.
  action install = all {
    phase == "idle", slot < maxCatchers,
    slot' = slot + 1, retired' = slot, held' = false,
    phase' = if (slot == NONE) "returning" else "dropping",
    log' = log.append(INSTALL.get(slot + 1)),
  }

  action dropRetired = all {
    phase == "dropping",
    phase' = if (reentering.contains(retired)) "reading" else "returning",
    log' = log.append(DROP.get(retired)),
    slot' = slot, held' = held, retired' = retired,
  }

  // The dropped catcher reads the scheduler's catcher on the thread that
  // installs.
  action reenter = all {
    phase == "reading",
    phase' = "returning",
    log' = log.append(if (held) "blocked" else READS.get(slot)),
    slot' = slot, held' = held, retired' = retired,
  }

  action finish = all {
    phase == "returning",
    phase' = "idle", held' = false, retired' = NONE,
    log' = log.append("return"),
    slot' = slot,
  }

  // Broken transitions for negative control runs only; never wired into `step`.
  // Before #1433: replaces the slot while keeping the lock held during drop.
  action installBugKeepsLockHeld = all {
    phase == "idle", slot < maxCatchers,
    slot' = slot + 1, retired' = slot, held' = true,
    phase' = if (slot == NONE) "returning" else "dropping",
    log' = log.append(INSTALL.get(slot + 1)),
  }

  // Drops the retired catcher after clearing the slot, before storing the new
  // catcher.
  action installBugDropsBeforeUpdatingSlot = all {
    phase == "idle", slot > NONE, slot < maxCatchers,
    held' = false, slot' = NONE, retired' = slot,
    phase' = "dropping",
    log' = log.append(INSTALL.get(slot + 1)),
  }

  action step = any { install, dropRetired, reenter, finish }

  def seen(e: str): bool = log.indices().exists(i => log[i] == e)

  val neverBlocked = not(seen("blocked"))
  val lockReleasedBeforeRead = phase == "reading" implies not(held)
  val slotUpdatedBeforeRead = phase == "reading" implies slot == retired + 1

  val invariant = all {
    neverBlocked,
    lockReleasedBeforeRead,
    slotUpdatedBeforeRead,
  }

  run replaceAReenteringCatcherTest = init.then(install).then(finish).then(install).then(dropRetired).then(reenter)
    .then(finish)
    .expect(log == ["install:1", "return", "install:2", "drop:1", "reads:2", "return"] and invariant)

  run bugDropUnderLockHoldsLockDuringReadTest = init.then(install).then(finish).then(installBugKeepsLockHeld)
    .then(dropRetired)
    .expect(phase == "reading" and held and not(lockReleasedBeforeRead) and not(invariant))

  run bugDropUnderLockBlocksReentryTest = init.then(install).then(finish).then(installBugKeepsLockHeld)
    .then(dropRetired).then(reenter)
    .expect(log == ["install:1", "return", "install:2", "drop:1", "blocked"] and not(neverBlocked) and not(invariant))

  run bugDropBeforeSlotUpdateReadsStaleSlotTest = init.then(install).then(finish).then(installBugDropsBeforeUpdatingSlot)
    .then(dropRetired)
    .expect(phase == "reading" and slot == NONE and not(slotUpdatedBeforeRead) and not(invariant))
}
