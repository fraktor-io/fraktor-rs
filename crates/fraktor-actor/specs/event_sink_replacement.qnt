// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// Replacing the event sink of a system while the drop of the sink it
// replaces calls back into the system (#868;
// crates/fraktor-actor-kernel/src/kernel/executor/executor_value.rs,
// `Executor::set_event_sink`).
//
// The system keeps the installed sink in a slot behind a spin lock. The
// `Arc` row of AGENTS.md forbids dropping a foreign object while a lock is
// held, so `set_event_sink` takes the replaced sink out of the slot under the
// lock and drops it after the lock is released. A sink whose `Drop` reads the
// system's sink (`ActorSystem::event_sink`) takes that lock again on the same
// thread. Were the lock still held, the read would spin forever: `blocked`
// below is the state the fix rules out.
//
// Sinks are installed in the order 1, 2, 3, each one once. Sink 1 reads the
// system's sink when it is dropped. `log` is what an observer sees, in order:
// each install, the drop of the sink it replaced, what that drop read, and
// the return of the install.
module event_sink_replacement {
  pure val NONE = 0
  pure val maxSinks = 3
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
  // replaced sink is dropped.
  action install = all {
    phase == "idle", slot < maxSinks,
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

  // The dropped sink reads the system's sink on the thread that installs.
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

  action step = any { install, dropRetired, reenter, finish }

  def seen(e: str): bool = log.indices().exists(i => log[i] == e)

  val invariant = all {
    not(seen("blocked")),
    phase == "reading" implies not(held),
    phase == "reading" implies slot == retired + 1,
  }

  run replaceAReenteringSinkTest = init.then(install).then(finish).then(install).then(dropRetired).then(reenter)
    .then(finish)
    .expect(log == ["install:1", "return", "install:2", "drop:1", "reads:2", "return"] and invariant)
}
