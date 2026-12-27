// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// spec-version: 0.2.0
//
// Which state an aggregate shows while and after its events are replayed: the signal handler gets the
// state with exactly the events that were applied, also when the next event breaks the event handler,
// and the running aggregate starts with it (#3166).
//
// Every step runs the actor system to quiescence. The journal hands over one event per step.
// persistence_typed_effector_signals_contract.qnt has the order and the errors of the signals.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/internal/ReplayingEvents.scala:122-129, persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/internal/ReplayingEvents.scala:138-223, persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/internal/ReplayingEvents.scala:268-292, persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/internal/ReplayingEvents.scala:294-335
// spec: persistence-typed-tests/src/test/scala/org/apache/pekko/persistence/typed/scaladsl/EventSourcedBehaviorFailureSpec.scala:133-185
// Differences: none.
module persistence_typed_replayed_state_contract {
  // fraktor-added: enough events to tell the last state from the first one and from an empty one.
  pure val MAX_EVENTS = 3

  // fraktor-added: a stopped aggregate has failed its recovery.
  type Phase = Replaying | Running | Stopped

  // fraktor-added: who sees a state: the signal handler, or the behavior that handles the commands.
  type Viewer = OnRecoveryCompleted | OnRecoveryFailed | OnPostStop | OnRecovered

  // fraktor-added: what a replay compares.
  type Observed = { phase: Phase, seen: List[{ viewer: Viewer, events: List[int] }] }

  // fraktor-added: `applied` is the state of the aggregate, as the events in it.
  type State = { hasHandler: bool, applied: List[int], observed: Observed }

  // fraktor-added: the step that a replay plays.
  type Action = Init({ hasHandler: bool }) | ReplayEvent | ReplayBrokenEvent | FailReplay | CompleteReplay

  // fraktor-added: the one state variable.
  var state: State

  // fraktor-added: names the step for the replay.
  var lastAction: Action

  // fraktor-added: the aggregate waits for the first event.
  pure def initial(hasHandler: bool): State = {
    hasHandler: hasHandler, applied: [], observed: { phase: Replaying, seen: [] },
  }

  // fraktor-added: adds a view of `events`. Without a signal handler nobody sees a signal.
  pure def show(s: State, viewer: Viewer, events: List[int]): State =
    if (viewer != OnRecovered and not(s.hasHandler)) s
    else { ...s, observed: { ...s.observed, seen: s.observed.seen.append({ viewer: viewer, events: events }) } }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/internal/ReplayingEvents.scala:268-292
  pure def failed(s: State): State = {
    pure val signalled = s.show(OnRecoveryFailed, s.applied).show(OnPostStop, s.applied)
    { ...signalled, observed: { ...signalled.observed, phase: Stopped } }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/internal/ReplayingEvents.scala:294-335
  pure def completed(s: State): State = {
    pure val signalled = s.show(OnRecoveryCompleted, s.applied).show(OnRecovered, s.applied)
    { ...signalled, observed: { ...signalled.observed, phase: Running } }
  }

  // fraktor-added: starts one aggregate for a replay.
  action initWith(hasHandler: bool): bool = all {
    state' = initial(hasHandler),
    lastAction' = Init({ hasHandler: hasHandler }),
  }

  // fraktor-added: with and without a signal handler.
  action init: bool = {
    nondet hasHandler = Bool.oneOf()
    initWith(hasHandler)
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/internal/ReplayingEvents.scala:144-184
  action replayEvent: bool = all {
    state.observed.phase == Replaying,
    state.applied.length() < MAX_EVENTS,
    state' = { ...state, applied: state.applied.append(state.applied.length() + 1) },
    lastAction' = ReplayEvent,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/internal/ReplayingEvents.scala:195-199
  action replayBrokenEvent: bool = all {
    state.observed.phase == Replaying,
    state.applied.length() < MAX_EVENTS,
    state' = failed(state),
    lastAction' = ReplayBrokenEvent,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/internal/ReplayingEvents.scala:212-213
  action failReplay: bool = all {
    state.observed.phase == Replaying,
    state' = failed(state),
    lastAction' = FailReplay,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/internal/ReplayingEvents.scala:206-210
  action completeReplay: bool = all {
    state.observed.phase == Replaying,
    state' = completed(state),
    lastAction' = CompleteReplay,
  }

  // fraktor-added: one answer of the journal.
  action step: bool = any { replayEvent, replayBrokenEvent, failReplay, completeReplay }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/internal/ReplayingEvents.scala:163-184
  val everyViewHasTheAppliedEvents: bool =
    state.observed.seen.indices().forall(i => state.observed.seen[i].events == state.applied)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/internal/ReplayingEvents.scala:195-199
  val aBrokenEventStopsTheAggregate: bool =
    lastAction == ReplayBrokenEvent implies state.observed.phase == Stopped

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/internal/ReplayingEvents.scala:268-292
  val aFailureIsShownToTheHandler: bool =
    (state.hasHandler and state.observed.phase == Stopped) implies
      state.observed.seen.indices().exists(i => state.observed.seen[i].viewer == OnRecoveryFailed)

  // fraktor-added: all rules.
  val invariant: bool = and { everyViewHasTheAppliedEvents, aBrokenEventStopsTheAggregate, aFailureIsShownToTheHandler }

  // fraktor-added: the running aggregate and its handler see all events.
  run completeWithHandlerTest = initWith(true).then(replayEvent).then(replayEvent).then(replayEvent)
    .then(completeReplay)
    .expect(invariant and state.observed.seen.length() == 2 and state.applied == [1, 2, 3])

  // fraktor-added: without a handler only the running aggregate sees the state.
  run completeWithoutHandlerTest = initWith(false).then(replayEvent).then(replayEvent).then(replayEvent)
    .then(completeReplay)
    .expect(invariant and state.observed.seen == [{ viewer: OnRecovered, events: [1, 2, 3] }])

  // fraktor-added: the handler sees the state before the broken event.
  run brokenEventWithHandlerTest = initWith(true).then(replayEvent).then(replayEvent).then(replayBrokenEvent)
    .expect(invariant and state.observed.seen.length() == 2 and state.observed.seen[0].events == [1, 2])

  // fraktor-added: the aggregate stops in the same way when nobody can see its state.
  run brokenEventWithoutHandlerTest = initWith(false).then(replayEvent).then(replayBrokenEvent)
    .expect(invariant and state.observed.seen == [] and state.observed.phase == Stopped)

  // fraktor-added: the journal fails between two events.
  run failedReplayWithHandlerTest = initWith(true).then(replayEvent).then(failReplay)
    .expect(invariant and state.observed.seen.length() == 2 and state.observed.seen[1].events == [1])
}
