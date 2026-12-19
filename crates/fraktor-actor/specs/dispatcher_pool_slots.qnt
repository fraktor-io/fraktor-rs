// SPDX-License-Identifier: Apache-2.0
// spec-kind: impl
// The slots of the executors of a system's dispatchers, as pinned actors come
// and go (#1565; crates/fraktor-actor-kernel/src/kernel/dispatch/dispatcher_pool.rs,
// `DispatcherPool::add`, `park` and `remove`).
//
// A pinned actor gets an executor of its own in a new slot when it is made
// (`add`), and the slot leaves when the actor stops (`remove`). A ticket that
// found no runnable task is kept for its slot (`park`) and handed over later.
// Before #1565 a removed slot stayed in the table, with the tickets kept for
// it: the table grew with every pinned actor ever made, and a ticket of a
// stopped actor kept counting. A slot is also never given to a second
// executor, so that a ticket made for a stopped actor never runs another
// actor's work.
//
// The model makes two pinned actors, one after the other. `nextSlot` is the slot
// the next one gets; slot 0 is the default dispatcher's and never leaves.
//
// `remove` takes the slot's tickets out and then its executor. A `park` from
// the stopping actor's thread may come at any time; it keeps a ticket only
// while the slot has an executor. `held` is the lock `remove` keeps between
// its two steps: with one lock over both tables (the fix) a `park` waits for
// the whole `remove`. Before the fix the two steps took two locks, and a
// `park` between them kept a ticket for a slot that was leaving (the mutant
// `two_sections` of scripts/quint_fixtures/dispatcher_pool_slots.py; `quint
// verify` finds the invariant broken). `live1` is whether the slot can still
// be given work; `exec1` whether the table still holds its executor.
module dispatcher_pool_slots {
  var live1: bool
  var live2: bool
  var exec1: bool
  var exec2: bool
  var kept1: int
  var kept2: int
  var nextSlot: int
  var held: bool

  action init = all {
    live1' = false, live2' = false, exec1' = false, exec2' = false, kept1' = 0, kept2' = 0, nextSlot' = 1,
    held' = false,
  }

  action addPinned = all {
    not(held), nextSlot <= 2,
    live1' = (live1 or nextSlot == 1), exec1' = (exec1 or nextSlot == 1),
    live2' = (live2 or nextSlot == 2), exec2' = (exec2 or nextSlot == 2),
    nextSlot' = nextSlot + 1,
    kept1' = kept1, kept2' = kept2, held' = held,
  }

  // A ticket is kept only while its slot has an executor, and waits for a
  // `remove` that holds the lock.
  action parkFirst = all {
    not(held),
    kept1' = if (exec1) kept1 + 1 else kept1,
    live1' = live1, live2' = live2, exec1' = exec1, exec2' = exec2, kept2' = kept2, nextSlot' = nextSlot,
    held' = held,
  }

  action parkSecond = all {
    not(held),
    kept2' = if (exec2) kept2 + 1 else kept2,
    live1' = live1, live2' = live2, exec1' = exec1, exec2' = exec2, kept1' = kept1, nextSlot' = nextSlot,
    held' = held,
  }

  // The first step of `remove`: the slot's tickets leave, under the lock.
  action removeFirst = all {
    not(held), live1,
    live1' = false, kept1' = 0, held' = true,
    exec1' = exec1, live2' = live2, exec2' = exec2, kept2' = kept2, nextSlot' = nextSlot,
  }

  // The second step: the executor leaves and the lock is let go.
  action dropFirstExecutor = all {
    not(live1), exec1,
    exec1' = false, held' = false,
    live1' = live1, kept1' = kept1, live2' = live2, exec2' = exec2, kept2' = kept2, nextSlot' = nextSlot,
  }

  action removeSecond = all {
    not(held), live2,
    live2' = false, kept2' = 0, held' = true,
    exec2' = exec2, live1' = live1, exec1' = exec1, kept1' = kept1, nextSlot' = nextSlot,
  }

  action dropSecondExecutor = all {
    not(live2), exec2,
    exec2' = false, held' = false,
    live2' = live2, kept2' = kept2, live1' = live1, exec1' = exec1, kept1' = kept1, nextSlot' = nextSlot,
  }

  action idle = all {
    live1' = live1, live2' = live2, exec1' = exec1, exec2' = exec2, kept1' = kept1, kept2' = kept2,
    nextSlot' = nextSlot, held' = held,
  }

  action step = any { addPinned, parkFirst, parkSecond, removeFirst, dropFirstExecutor, removeSecond, dropSecondExecutor, idle }

  val invariant = all {
    // A slot that left, or is leaving, keeps no ticket.
    not(live1) implies kept1 == 0,
    not(live2) implies kept2 == 0,
    live1 implies exec1,
    live2 implies exec2,
    // A slot not handed out yet holds no executor: slots are not reused.
    exec1 implies nextSlot > 1,
    exec2 implies nextSlot > 2,
    kept1 >= 0, kept2 >= 0,
  }

  run removedSlotsLeaveTheTableTest = init.then(addPinned).then(parkFirst).then(removeFirst).then(dropFirstExecutor)
    .then(parkFirst).then(addPinned).then(parkSecond)
    .expect(not(live1) and not(exec1) and kept1 == 0 and live2 and kept2 == 1 and nextSlot == 3 and invariant)
}
