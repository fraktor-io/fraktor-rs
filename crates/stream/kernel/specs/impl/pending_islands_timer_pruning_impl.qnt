// SPDX-License-Identifier: Apache-2.0
// spec-kind: impl
// spec-version: 0.2.0
//
// Which islands get their timer registry when a traversal hands them over (`PendingIslands::into_timers`).
//
// | spec | Rust |
// |---|---|
// | `NoHandle` | no factory reads `CreateContext::env().timers()` |
// | `DroppedHandle` | a factory takes a `StageTimers` and drops it |
// | `TimersHandle` | a stage keeps a `StageTimers`, a weak reference to a registry that is still empty |
// | `RegistryHandle` | a stage keeps a clone of the `StageTimerRegistry`, which is still empty |
// | `ScheduledTimer` | a factory attaches a handler and schedules a timer, and keeps no handle |
// | `materialize` | `StreamMaterializer::materialize_traversal`, up to the spawned island actor |
// | `registryKept` | `StageTimerRegistry::is_unused` was false, and the `GraphInterpreterShell` has the registry |
// | `start` | the island actor runs `preStart`, where a stage with a handle schedules a timer |
// | `elapse` | the delay of the timer passes |
// | `delivered` | timers that the island actor took out of the registry when they were due |
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:1952-2005
// spec: stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/GraphStageTimersSpec.scala:109-115
// Differences: Pekko keeps the timers in each stage. fraktor keeps those of an island in one registry, which its actor
// drives, and gives the actor none when no stage can use it.
module pending_islands_timer_pruning_impl {
  import pending_islands_timer_pruning_rules as contract from "../boundary/pending_islands_timer_pruning_boundary"

  // fraktor-added: what the stage does with the registry while it is created.
  type Usage = NoHandle | DroppedHandle | TimersHandle | RegistryHandle | ScheduledTimer

  // fraktor-added: how far the island is.
  type Progress = Building | HandedOver | Running | Elapsed

  // fraktor-added: one island, and the contract state it has to keep.
  type State = {
    usage: Usage,
    progress: Progress,
    registryKept: bool,
    started: bool,
    delivered: int,
    seen: contract::Contract,
  }

  // fraktor-added: the step that a replay plays.
  type Action = Init({ usage: Usage }) | Materialize | Start | Elapse

  // fraktor-added: the one state variable.
  var state: State

  // fraktor-added: names the step for the replay.
  var lastAction: Action

  // fraktor-added: whether something can still use the registry at the hand-over.
  pure def isNeeded(usage: Usage): bool = match usage {
    | NoHandle => false
    | DroppedHandle => false
    | TimersHandle => true
    | RegistryHandle => true
    | ScheduledTimer => true
  }

  // fraktor-added: the hand-over with the given answer for the registry.
  pure def handOver(s: State, isKept: bool): State = {
    ...s,
    progress: HandedOver,
    registryKept: isKept,
    seen: contract::recordHandOver(s.seen, isNeeded(s.usage), isKept),
  }

  // Every stage that needs the registry has one timer on it: a timer on a dropped registry is lost.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:1965-1975
  pure def afterDelay(s: State): State = {
    val scheduled = if (isNeeded(s.usage)) 1 else 0
    val delivered = if (s.registryKept) scheduled else 0
    { ...s, progress: Elapsed, delivered: delivered, seen: contract::recordElapsed(s.seen, scheduled, delivered) }
  }

  // fraktor-added: an island whose stage uses its timers in the given way.
  action build(usage: Usage): bool = all {
    state' = {
      usage: usage,
      progress: Building,
      registryKept: false,
      started: false,
      delivered: 0,
      seen: contract::initial,
    },
    lastAction' = Init({ usage: usage }),
  }

  // fraktor-added: every way to use the timers.
  action init: bool = any {
    build(NoHandle),
    build(DroppedHandle),
    build(TimersHandle),
    build(RegistryHandle),
    build(ScheduledTimer),
  }

  // fraktor-added: `into_timers` keeps the registry exactly when something can still use it.
  action materialize: bool = all {
    state.progress == Building,
    state' = handOver(state, isNeeded(state.usage)),
    lastAction' = Materialize,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/GraphStageTimersSpec.scala:220
  action start: bool = all {
    state.progress == HandedOver,
    state' = { ...state, progress: Running, started: true },
    lastAction' = Start,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:1965-1975
  action elapse: bool = all {
    state.progress == Running,
    state' = afterDelay(state),
    lastAction' = Elapse,
  }

  // fraktor-added: next-state relation of the model.
  action step: bool = any { materialize, start, elapse }

  // fraktor-added: negative control, the hand-over keeps a registry that nobody can use.
  action mutantKeepUnused: bool = all {
    state.progress == Building,
    not(isNeeded(state.usage)),
    state' = handOver(state, true),
    lastAction' = Materialize,
  }

  // fraktor-added: negative control, the hand-over drops a registry that something can still use.
  action mutantDropNeeded: bool = all {
    state.progress == Building,
    isNeeded(state.usage),
    state' = handOver(state, false),
    lastAction' = Materialize,
  }

  // fraktor-added: the contract holds, and only a kept registry delivers timers.
  val invariant: bool = and {
    contract::contractHolds(state.seen),
    state.progress != Building implies (state.registryKept iff isNeeded(state.usage)),
    state.delivered > 0 implies state.registryKept,
  }

  // fraktor-added: no stage asks for timers.
  run noHandlePrunesTest = build(NoHandle)
    .then(materialize).expect(not(state.registryKept) and invariant)
    .then(start).expect(state.started and invariant)
    .then(elapse).expect(state.delivered == 0 and invariant)

  // fraktor-added: a handle that is gone before the hand-over needs no registry.
  run droppedHandlePrunesTest = build(DroppedHandle)
    .then(materialize).expect(not(state.registryKept) and invariant)
    .then(start).expect(state.started and invariant)
    .then(elapse).expect(state.delivered == 0 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/GraphStageTimersSpec.scala:109-115
  run timersHandleSurvivesUntilPreStartTest = build(TimersHandle)
    .then(materialize).expect(state.registryKept and invariant)
    .then(start).expect(state.started and state.delivered == 0 and invariant)
    .then(elapse).expect(state.delivered == 1 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/GraphStageTimersSpec.scala:109-115
  run registryHandleSurvivesUntilPreStartTest = build(RegistryHandle)
    .then(materialize).expect(state.registryKept and invariant)
    .then(start).expect(state.started and state.delivered == 0 and invariant)
    .then(elapse).expect(state.delivered == 1 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/GraphStageTimersSpec.scala:109-115
  run scheduledTimerIsKeptTest = build(ScheduledTimer)
    .then(materialize).expect(state.registryKept and invariant)
    .then(start).expect(state.started and state.delivered == 0 and invariant)
    .then(elapse).expect(state.delivered == 1 and invariant)

  // fraktor-added: negative control, a registry that nobody can use stays.
  run mutantKeepUnusedTest = build(NoHandle).then(mutantKeepUnused).expect(state.seen.keptUnused and not(invariant))

  // fraktor-added: negative control, the weak handle of a stage does not count.
  run mutantDropTimersHandleTest = build(TimersHandle).then(mutantDropNeeded).expect(state.seen.droppedNeeded and not(invariant))

  // fraktor-added: negative control, the strong handle of a stage does not count.
  run mutantDropRegistryHandleTest = build(RegistryHandle).then(mutantDropNeeded).expect(state.seen.droppedNeeded and not(invariant))

  // fraktor-added: negative control, a timer that waits does not count.
  run mutantDropScheduledTimerTest = build(ScheduledTimer).then(mutantDropNeeded).expect(state.seen.droppedNeeded and not(invariant))
}
