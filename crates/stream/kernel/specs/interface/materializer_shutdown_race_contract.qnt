// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// spec-version: 0.2.0
//
// How a stream ends when its materializer shuts down, before or after the actor of its island has
// started, as the publisher of the stream and the owner of the materialized value see it.
//
// An island that starts behind the shutdown still subscribes, and only its stop fails the stream. A
// stream that is materialized behind the shutdown is refused. The contract does not say whether the
// publisher hears a cancellation: an island of Pekko that stops before it has received its
// subscription does not cancel it (`ActorGraphInterpreter.scala:267-272`).
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: stream/src/main/scala/org/apache/pekko/stream/impl/PhasedFusingActorMaterializer.scala:447-450, stream/src/main/scala/org/apache/pekko/stream/impl/PhasedFusingActorMaterializer.scala:491, stream/src/main/scala/org/apache/pekko/stream/impl/fusing/ActorGraphInterpreter.scala:182, stream/src/main/scala/org/apache/pekko/stream/impl/fusing/ActorGraphInterpreter.scala:1003-1010, stream/src/main/scala/org/apache/pekko/stream/impl/fusing/ActorGraphInterpreter.scala:1063-1081
// spec: stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/HeadSinkSpec.scala:103-112, stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/TakeLastSinkSpec.scala:86-93, stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowWatchTerminationSpec.scala:78-85, stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowMonitorSpec.scala:81-88
// Differences: none.
module materializer_shutdown_race_contract {
  // The operator that gives the materialized value.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/HeadSinkSpec.scala:106
  type Operator = HeadOption | TakeLast | WatchTermination | Monitor

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/ActorGraphInterpreter.scala:1003-1081
  type Island = NoIsland | Created | Running | Stopped

  // The first is `AbruptTerminationException`, the second the `IllegalStateException` of a closed materializer.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/PhasedFusingActorMaterializer.scala:491
  type Reason = AbruptTermination | MaterializerShutDown

  // What the caller of `run` holds: nothing yet, a value that is open, completed or failed, or the
  // exception that `run` threw.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/HeadSinkSpec.scala:106-111
  type Value = NoValue | Open | Completed | Failed(Reason) | Refused(Reason)

  // fraktor-added: one record for the materializer and its stream.
  type State = { shutDown: bool, island: Island, subscribed: bool, value: Value }

  // fraktor-added: the step that a replay plays.
  type Action =
    | Init
    | Materialize({ operator: Operator })
    | IslandRuns
    | PublisherCompletes
    | ShutDown
    | Idle

  // fraktor-added: the one state variable.
  var state: State

  // fraktor-added: names the step for the replay.
  var lastAction: Action

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/PhasedFusingActorMaterializer.scala:447-450
  pure val initial: State = { shutDown: false, island: NoIsland, subscribed: false, value: NoValue }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/PhasedFusingActorMaterializer.scala:491
  pure def materialized(s: State): State =
    if (s.shutDown) { ...s, value: Refused(MaterializerShutDown) }
    else { ...s, island: Created, value: Open }

  // `preStart` does not ask whether the materializer has shut down.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/ActorGraphInterpreter.scala:182
  pure def started(s: State): State =
    if (s.island == Created) { ...s, island: Running, subscribed: true } else s

  // The `PoisonPill` of the supervisor stops the island, whose `postStop` aborts the stream.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/ActorGraphInterpreter.scala:1063-1081
  pure def poisoned(s: State): State =
    if (s.shutDown) { ...s, island: Stopped, value: Failed(AbruptTermination) } else s

  // fraktor-added: nothing has happened yet.
  action init: bool = all { state' = initial, lastAction' = Init }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/PhasedFusingActorMaterializer.scala:491
  action materialize(operator: Operator): bool = all {
    state.value == NoValue,
    state' = materialized(state),
    lastAction' = Materialize({ operator: operator }),
  }

  // The dispatcher runs the actors until they have nothing left to do: the island starts, and it stops
  // when the materializer has shut down.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/ActorGraphInterpreter.scala:1003-1081
  action islandRuns: bool = all {
    state.island == Created or (state.island == Running and state.shutDown),
    state' = poisoned(started(state)),
    lastAction' = IslandRuns,
  }

  // The publisher completes while the materializer is open, and the island ends by itself.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/HeadSinkSpec.scala:99-101
  action publisherCompletes: bool = all {
    state.island == Running,
    not(state.shutDown),
    state' = { ...state, island: Stopped, value: Completed },
    lastAction' = PublisherCompletes,
  }

  // The caller of `shutdown` only sends a message. No stream has ended when it returns.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/PhasedFusingActorMaterializer.scala:447-448
  action shutDown: bool = all {
    not(state.shutDown),
    state' = { ...state, shutDown: true },
    lastAction' = ShutDown,
  }

  // fraktor-added: nothing happens behind the end of the stream, so a run of the model never blocks.
  action idle: bool = all {
    state.shutDown,
    state.value != NoValue,
    state.value != Open,
    state' = state,
    lastAction' = Idle,
  }

  // fraktor-added: next-state relation of the model.
  action step: bool = {
    nondet operator = Set(HeadOption, TakeLast, WatchTermination, Monitor).oneOf()
    any { materialize(operator), islandRuns, publisherCompletes, shutDown, idle }
  }

  // A stream that was materialized never fails with the reason of a closed materializer.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/HeadSinkSpec.scala:109-111
  val shutdownFailsAbruptly: bool = state.value != Failed(MaterializerShutDown)

  // The start of an island subscribes, whatever has happened to the materializer.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/ActorGraphInterpreter.scala:182
  val everyStartedIslandSubscribed: bool =
    state.subscribed iff (state.island == Running or state.island == Stopped)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/PhasedFusingActorMaterializer.scala:491
  val closedMaterializerRefuses: bool = match lastAction {
    | Materialize(_) => state.shutDown iff state.value == Refused(MaterializerShutDown)
    | _ => true
  }

  // A value is open exactly while its island lives.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/ActorGraphInterpreter.scala:1063-1081
  val islandEndsItsValue: bool = and {
    (state.value == Open) iff (state.island == Created or state.island == Running),
    (state.value == Failed(AbruptTermination)) implies state.shutDown,
  }

  // The next turn of an island behind the shutdown is its last one.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/PhasedFusingActorMaterializer.scala:447-448
  val noIslandOutlivesTheShutdown: bool = (state.shutDown and lastAction == IslandRuns) implies state.island == Stopped

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/ActorGraphInterpreter.scala:1003-1081
  val invariant: bool = and {
    shutdownFailsAbruptly,
    everyStartedIslandSubscribed,
    closedMaterializerRefuses,
    islandEndsItsValue,
    noIslandOutlivesTheShutdown,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/HeadSinkSpec.scala:103-112
  run headOptionFailsAbruptlyTest = init
    .then(materialize(HeadOption)).then(shutDown)
    .expect(state.value == Open and state.island == Created and not(state.subscribed) and invariant)
    .then(islandRuns)
    .expect(state.value == Failed(AbruptTermination) and state.subscribed and invariant)
    .then(idle)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/TakeLastSinkSpec.scala:86-93
  run takeLastFailsAbruptlyTest = init
    .then(materialize(TakeLast)).then(shutDown)
    .expect(state.value == Open and state.island == Created and not(state.subscribed) and invariant)
    .then(islandRuns)
    .expect(state.value == Failed(AbruptTermination) and state.subscribed and invariant)
    .then(idle)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowWatchTerminationSpec.scala:78-85
  run watchTerminationFailsAbruptlyTest = init
    .then(materialize(WatchTermination)).then(shutDown)
    .expect(state.value == Open and state.island == Created and not(state.subscribed) and invariant)
    .then(islandRuns)
    .expect(state.value == Failed(AbruptTermination) and state.subscribed and invariant)
    .then(idle)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowMonitorSpec.scala:81-88
  run monitorFailsAbruptlyTest = init
    .then(materialize(Monitor)).then(shutDown)
    .expect(state.value == Open and state.island == Created and not(state.subscribed) and invariant)
    .then(islandRuns)
    .expect(state.value == Failed(AbruptTermination) and state.subscribed and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/ActorGraphInterpreter.scala:1063-1081
  run shutdownOfRunningIslandFailsAbruptlyTest = init
    .then(materialize(HeadOption)).then(islandRuns).then(shutDown)
    .expect(state.value == Open and state.island == Running and state.subscribed and invariant)
    .then(islandRuns).expect(state.value == Failed(AbruptTermination) and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/HeadSinkSpec.scala:99-101
  run shutdownBehindTheEndChangesNothingTest = init
    .then(materialize(TakeLast)).then(islandRuns).then(publisherCompletes).then(shutDown).then(idle)
    .expect(state.value == Completed and state.island == Stopped and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/PhasedFusingActorMaterializer.scala:491
  run closedMaterializerRefusesTheStreamTest = init
    .then(shutDown).then(materialize(WatchTermination))
    .expect(state.value == Refused(MaterializerShutDown) and not(state.subscribed) and invariant)
}
