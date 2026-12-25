// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// Public contract of `AffinityPoolExecutor` matching Apache Pekko v2.0.0's
// `org.apache.pekko.dispatch.affinity.AffinityPool`
// (`actor/src/main/scala/org/apache/pekko/dispatch/affinity/AffinityPool.scala`,
// `actor/src/main/scala/org/apache/pekko/dispatch/AbstractDispatcher.scala:423-424`,
// `actor/src/main/resources/reference.conf:402-472`) (#2695).
//
// Upstream behavioral contract:
// - `AffinityPool.scala:147-159`: `start()` starts `parallelism` dedicated
//   workers, each paired with its own bounded MPSC queue of capacity
//   `task-queue-size` (`AffinityPool.scala:102,144`).
// - `AffinityPool.scala:204-208,380-396,423-462`: `execute(command)` routes
//   deterministically via `QueueSelector` (`FairDistributionHashCache`) to one
//   worker's bounded queue; delegates to `RejectionHandler`
//   (`ThrowOnOverflowRejectionHandler`, `AffinityPool.scala:405-410`) when
//   `poolState >= ShuttingDown` or when the selected queue is full.
// - `AffinityPool.scala:244-253,291-293`: `shutdown()` transitions to
//   `ShuttingDown`, rejects new tasks, drains already queued tasks, and
//   transitions to `Terminated` once all workers exit normally.
// - `AffinityPool.scala:188-202`: an abrupt worker exit (panic) during
//   `Running` spawns a replacement worker on the same queue; during
//   `ShuttingDown`, no replacement is spawned and `!abruptTermination` at
//   `:194` keeps the pool in `ShuttingDown` until `shutdownNow()`.
module std_affinity_pool_rules {
  type PoolState =
    | Running
    | ShuttingDown
    | ShutDown
    | Terminated

  pure val NUM_WORKERS: int = 2
  pure val QUEUE_CAP: int = 1

  /// Whether `execute` accepts a task into a worker queue of length `queueLen`
  /// (`AffinityPool.scala:206`).
  pure def acceptsTask(poolState: PoolState, queueLen: int, cap: int): bool =
    poolState == Running and queueLen < cap

  /// Whether a worker in `poolState` continues draining when its queue has
  /// `queueLen` waiting tasks (`AffinityPool.scala:287-294`).
  pure def workerDrains(poolState: PoolState, queueLen: int): bool =
    poolState == Running or (poolState == ShuttingDown and queueLen > 0)

  /// Whether `isShutdown` returns true (`AffinityPool.scala:255`).
  pure def isShutdownState(poolState: PoolState): bool =
    poolState == ShutDown or poolState == Terminated

  /// Next pool state when a worker exits (`AffinityPool.scala:192-197`).
  /// Only a non-abrupt exit of the last worker transitions `ShuttingDown` to
  /// `Terminated`; an abrupt exit during `ShuttingDown` leaves the pool in
  /// `ShuttingDown` until `shutdownNow()`.
  pure def nextPoolStateOnExit(poolState: PoolState, remainingLive: int, abrupt: bool): PoolState =
    if (abrupt)
      poolState
    else if (remainingLive == 0 and poolState != Running)
      Terminated
    else
      poolState

  type Contract = {
    withinQueueCap: bool,
    terminatedDrained: bool,
  }

  pure val fresh: Contract = {
    withinQueueCap: true,
    terminatedDrained: true,
  }

  pure def observe(c: Contract, withinQueueCap: bool, terminatedDrained: bool): Contract = {
    withinQueueCap: c.withinQueueCap and withinQueueCap,
    terminatedDrained: c.terminatedDrained and terminatedDrained,
  }

  pure def contractHolds(c: Contract): bool = and {
    c.withinQueueCap,
    c.terminatedDrained,
  }
}
