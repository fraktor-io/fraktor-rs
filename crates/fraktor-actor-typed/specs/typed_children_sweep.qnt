// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// The typed children a typed actor remembers for its supervisor strategy
// (#2367), modeling the contract of Pekko v2.0.0
// `actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/adapter/ActorAdapter.scala`
// (`supervisorStrategy`: a failing typed child is stopped, a classic child is
// decided by the classic `defaultDecider`, which restarts it after an
// exception).
//
// Written from the contract. Pekko tells a typed child by the class of its
// actor, which the kernel does not expose, so the parent remembers the
// children it started from typed behaviors in a list. Registering a child
// must cost amortized constant time: a registration sweeps the stopped
// children out only once the list has grown to `sweepAt`, then sets
// `sweepAt` to twice what is left, and never less than `SweepMin`.
//
// One typed parent starts its typed children in batches of `Batch`, one
// message each; a child stops itself or fails. Children are named by the
// order they were started in. Each action is one delivery the system is
// driven through to rest, so every state is one the MBT replay observes.
//
// The Rust-specific abnormal transitions:
// - in-flight: a child the same batch started has not run `pre_start` when
//   a later registration of the batch sweeps, and the sweep keeps it, as it
//   keeps every child that has not terminated;
// - an unexecuted `Drop`: the swept references are dropped after the lock
//   is released, which the model does not observe;
// - callback re-entrance: the decider reads the list while the parent runs,
//   and the parent registers and sweeps only from its own run, so a
//   decision never sees a sweep half done.
//
// Scope & check size: bounded by `max_steps` in
// `quint-verify/typed_children_sweep.json`.
module typed_children_sweep {
  pure val Batch = 16
  pure val SweepMin = 32
  pure val MaxChild = 95

  // Observed by the MBT replay.
  var running: int
  var starts: int
  // The contract's bookkeeping.
  var spawned: int
  var stopped: Set[int]
  var listed: int
  var sweepAt: int
  var forgottenBelow: int
  var lastDirective: str

  pure def max(a: int, b: int): int = if (a > b) a else b

  action init = all {
    running' = 0,
    starts' = 0,
    spawned' = 0,
    stopped' = Set(),
    listed' = 0,
    sweepAt' = SweepMin,
    forgottenBelow' = 0,
    lastDirective' = "none",
  }

  // The parent starts `Batch` typed children, registering each as it starts
  // it. A registration that brings the list to `sweepAt` sweeps it: the
  // children that have stopped leave, and every child that has not stays,
  // the ones this batch started before it included. With `SweepMin` at
  // least twice `Batch`, a batch sweeps at most once.
  action spawnBatch = {
    val live = spawned - stopped.size()
    val sweepAfter = max(1, sweepAt - listed)
    val sweeps = sweepAfter <= Batch
    val keptAtSweep = live + sweepAfter
    all {
      spawned + Batch <= MaxChild + 1,
      running' = running + Batch,
      starts' = starts + Batch,
      spawned' = spawned + Batch,
      stopped' = stopped,
      listed' = if (sweeps) keptAtSweep + (Batch - sweepAfter) else listed + Batch,
      sweepAt' = if (sweeps) max(2 * keptAtSweep, SweepMin) else sweepAt,
      forgottenBelow' = forgottenBelow,
      lastDirective' = lastDirective,
    }
  }

  // The child stops itself.
  action stopChild(child: int): bool = all {
    child < spawned,
    not(stopped.contains(child)),
    running' = running - 1,
    starts' = starts,
    spawned' = spawned,
    stopped' = stopped.union(Set(child)),
    listed' = listed,
    sweepAt' = sweepAt,
    forgottenBelow' = forgottenBelow,
    lastDirective' = lastDirective,
  }

  // The child fails. The parent stops a child it remembers as typed; one it
  // has forgotten it takes for a classic child, and restarts it.
  action failChild(child: int): bool = {
    val remembered = child >= forgottenBelow
    all {
      child < spawned,
      not(stopped.contains(child)),
      running' = if (remembered) running - 1 else running,
      starts' = if (remembered) starts else starts + 1,
      spawned' = spawned,
      stopped' = if (remembered) stopped.union(Set(child)) else stopped,
      listed' = listed,
      sweepAt' = sweepAt,
      forgottenBelow' = forgottenBelow,
      lastDirective' = if (remembered) "Stop" else "Restart",
    }
  }

  action step = any {
    spawnBatch,
    nondet child = 0.to(MaxChild).oneOf()
    stopChild(child),
    nondet child = 0.to(MaxChild).oneOf()
    failChild(child),
  }

  val invariant = all {
    running == spawned - stopped.size(),
    // Every child that has not stopped is remembered, so its failure stops it.
    forgottenBelow == 0,
    lastDirective != "Restart",
    // The list holds every running child.
    listed >= running,
    // A registration never leaves the list at the size that sweeps it.
    listed < sweepAt,
    sweepAt >= SweepMin,
    // What the list keeps of the stopped children is bounded by what it held
    // at the last sweep, so the list stays within twice the children the
    // parent has started.
    sweepAt <= max(2 * spawned, SweepMin),
  }

  // A batch fills the list half; the second fills it and sweeps out the
  // children that stopped, and a child the first batch started still fails
  // into a stop.
  run sweepsStoppedChildrenTest =
    init
      .then(spawnBatch)
      .then(stopChild(0))
      .then(stopChild(1))
      .then(spawnBatch)
      .then(failChild(2))
      .then(failChild(31))
      .expect(running == 28 and starts == 32 and listed == 30 and sweepAt == 60)

  // The list grows to twice what the last sweep left before it sweeps
  // again, and every child that survived both sweeps is still a typed child.
  run regrowsAfterSweepTest =
    init
      .then(spawnBatch)
      .then(spawnBatch)
      .then(stopChild(0))
      .then(spawnBatch)
      .then(spawnBatch)
      .then(failChild(1))
      .then(failChild(40))
      .expect(running == 61 and starts == 64 and listed == 63 and sweepAt == 126)
}
