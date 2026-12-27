// SPDX-License-Identifier: Apache-2.0
// spec-kind: boundary
// spec-version: 0.2.0
//
// What an island is promised about its timer registry when the traversal hands it over: a registry that no stage can
// use is dropped, one that a stage can still use stays, and every timer on it fires.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:1952-2005
// spec: stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/GraphStageTimersSpec.scala:109-115
// Differences: Pekko keeps the timers in each stage. fraktor keeps those of an island in one registry, which its actor
// drives, and gives the actor none when no stage can use it.
module pending_islands_timer_pruning_rules {
  // fraktor-added: the promises that were broken so far.
  type Contract = { keptUnused: bool, droppedNeeded: bool, lostTimer: bool }

  // fraktor-added: nothing is broken before the hand-over.
  pure val initial: Contract = { keptUnused: false, droppedNeeded: false, lostTimer: false }

  // fraktor-added: the hand-over of an island whose stages do or do not need the registry.
  pure def recordHandOver(c: Contract, isNeeded: bool, isKept: bool): Contract = {
    ...c,
    keptUnused: c.keptUnused or (isKept and not(isNeeded)),
    droppedNeeded: c.droppedNeeded or (isNeeded and not(isKept)),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:1965-1975
  pure def recordElapsed(c: Contract, scheduled: int, delivered: int): Contract =
    { ...c, lostTimer: c.lostTimer or scheduled != delivered }

  // fraktor-added: no promise is broken.
  pure def contractHolds(c: Contract): bool = not(c.keptUnused or c.droppedNeeded or c.lostTimer)
}
