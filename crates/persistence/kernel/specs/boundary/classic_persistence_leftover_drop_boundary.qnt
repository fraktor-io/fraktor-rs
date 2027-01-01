// SPDX-License-Identifier: Apache-2.0
// spec-kind: boundary
// spec-version: 0.2.0
//
// Boundary between the end of an incarnation of a Classic persistent actor and the drops of what
// waits in it: handlers, events, deferred messages, stashed commands and unconfirmed deliveries. The
// same holds for events that a journal lets go: in its replay filter, in memory, and behind the
// response to an earlier write. And it holds for values that one call lets go: a `persist` that comes
// too early, a write that an event adapter or the serializer fails, a replay that an adapter or the
// filter fails, and the messages of at-least-once deliveries (#3947).
//
// Pekko leaves such values to the garbage collector. Rust drops them on the thread that ends their
// owner, and a `Drop` of the user may panic. Every value of this model does. A queue that dropped its
// values in one go would end the process with the second panic. The first one alone would keep the hook
// for a failed write, the stop behind it and `postStop` from running, or a restart from its end.
//
// So each value is dropped by itself, and its panic stays inside. The actor and the journal go on as
// if no drop had failed, and a call still gives its answer.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: persistence/src/main/scala/org/apache/pekko/persistence/Eventsourced.scala:280-313, persistence/src/main/scala/org/apache/pekko/persistence/Eventsourced.scala:400-521, persistence/src/main/scala/org/apache/pekko/persistence/Eventsourced.scala:847-857, persistence/src/main/scala/org/apache/pekko/persistence/Eventsourced.scala:893-908, persistence/src/main/scala/org/apache/pekko/persistence/AtLeastOnceDelivery.scala:271-392, persistence/src/main/scala/org/apache/pekko/persistence/Persistent.scala:44-68, persistence/src/main/scala/org/apache/pekko/persistence/journal/WriteJournalBase.scala:27-59, persistence/src/main/scala/org/apache/pekko/persistence/journal/AsyncWriteJournal.scala:247-263, persistence/src/main/scala/org/apache/pekko/persistence/journal/AsyncWriteJournal.scala:474-484, persistence/src/main/scala/org/apache/pekko/persistence/journal/EventAdapters.scala:137-144, persistence/src/main/scala/org/apache/pekko/persistence/journal/ReplayFilter.scala:101-188, persistence/src/main/scala/org/apache/pekko/persistence/journal/AsyncWriteJournal.scala:576-600, persistence/src/main/scala/org/apache/pekko/persistence/journal/inmem/InmemJournal.scala:166-204, actor/src/main/scala/org/apache/pekko/actor/dungeon/FaultHandling.scala:247-276
// spec: persistence/src/test/scala/org/apache/pekko/persistence/EventSourcedActorFailureSpec.scala:212, persistence/src/test/scala/org/apache/pekko/persistence/EventSourcedActorFailureSpec.scala:220, persistence/src/test/scala/org/apache/pekko/persistence/EventSourcedActorFailureSpec.scala:232, persistence/src/test/scala/org/apache/pekko/persistence/EventSourcedActorFailureSpec.scala:265
// Differences: a value may fail as it is dropped, which the garbage collector never does.
module classic_persistence_leftover_drop_rules {
  // fraktor-added: where two values wait, because the second panic ends the process. The first seven places belong
  // to the persistent actor and the next three to a journal. `LateMessages` are messages that the hook for a
  // failed write defers, and that nobody handles any more. The others are calls that let their values go
  // at once: three that come before the end of the recovery, three writes that are rejected, three replays
  // that end early, what is left of a request, a tick, a warning, a snapshot or a delivery, and an in-memory
  // journal that ends.
  type Place =
    | Handlers
    | Events
    | AtomicEvents
    | Deferred
    | LateMessages
    | Commands
    | Deliveries
    | Filtered
    | Stored
    | Delayed
    | RefusedPersist
    | RefusedPersistAll
    | RefusedDefer
    | RejectedWrite
    | FailedWriteAdapter
    | FailedSerializer
    | FailedReadAdapter
    | FailedFilter
    | RepairedFilter
    | DeferredRequest
    | MixedAtomicWrite
    | Redeliveries
    | TickWarnings
    | WarningMessage
    | Snapshot
    | ReplacedDeliveries
    | RepeatedDeliveryId
    | ConfirmedDelivery
    | ReusedDeliveryId
    | EndedStore

  // fraktor-added: what the actor and its journals show outside, and what the history of the walk asks of them.
  // Of a place in `gone` every value was dropped once, and of one in `cutShort` only some.
  type Contract = {
    used: Set[Place],
    held: Set[Place],
    gone: Set[Place],
    cutShort: Set[Place],
    served: Set[Place],
    wantsLateMessages: bool,
    hasEnded: bool,
    hasFailed: bool,
    restarts: int,
    recoveries: int,
    failureHooks: int,
    postStops: int,
    handled: int,
    parentTold: int,
    watcherTold: int,
    errors: int,
    othersRun: bool,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/journal/ReplayFilter.scala:101-155
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/journal/AsyncWriteJournal.scala:576-600
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/journal/inmem/InmemJournal.scala:166-204
  pure val JOURNAL_PLACES: Set[Place] = Set(Filtered, Stored, Delayed)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/Eventsourced.scala:400-521
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/Eventsourced.scala:893-900
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/journal/AsyncWriteJournal.scala:247-263
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/journal/AsyncWriteJournal.scala:474-484
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/journal/EventAdapters.scala:137-144
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/journal/ReplayFilter.scala:101-188
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/Persistent.scala:44-68
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/AtLeastOnceDelivery.scala:271-392
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/journal/inmem/InmemJournal.scala:166-204
  // fraktor-added: the calls that let their values go at once.
  pure val CALLS: Set[Place] = Set(
    RefusedPersist,
    RefusedPersistAll,
    RefusedDefer,
    RejectedWrite,
    FailedWriteAdapter,
    FailedSerializer,
    FailedReadAdapter,
    FailedFilter,
    RepairedFilter,
    DeferredRequest,
    MixedAtomicWrite,
    Redeliveries,
    TickWarnings,
    WarningMessage,
    Snapshot,
    ReplacedDeliveries,
    RepeatedDeliveryId,
    ConfirmedDelivery,
    ReusedDeliveryId,
    EndedStore,
  )

  // fraktor-added: every value of a place waits, or every one has gone.
  pure def everyValueGoesOnce(c: Contract): bool = and {
    c.used == c.held.union(c.gone),
    c.held.intersect(c.gone) == Set(),
    c.cutShort == Set(),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/Eventsourced.scala:280-313
  pure def nothingOutlivesTheActor(c: Contract): bool = c.hasEnded implies c.held.subseteq(JOURNAL_PLACES)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/Eventsourced.scala:901-908
  // fraktor-added: the hook runs once, and what it persists goes with the actor.
  pure def failureHookRuns(c: Contract): bool = and {
    c.failureHooks == (if (c.hasFailed) 1 else 0),
    LateMessages.in(c.gone) iff (c.wantsLateMessages and c.hasFailed),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/Eventsourced.scala:302-306
  pure def everyRestartRecovers(c: Contract): bool = c.recoveries == c.restarts + 1

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/Eventsourced.scala:309-313
  // fraktor-added: the default `preRestart` of an actor runs `postStop`, too.
  pure def postStopRunsOnce(c: Contract): bool = c.postStops == c.restarts + (if (c.hasEnded) 1 else 0)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/Eventsourced.scala:901-908
  // fraktor-added: only the response to a successful write runs a handler.
  pure def noHandlerRuns(c: Contract): bool = c.handled == 0

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/FaultHandling.scala:247-276
  pure def endIsTold(c: Contract): bool = and {
    c.parentTold == (if (c.hasEnded) 1 else 0),
    c.watcherTold == (if (c.hasEnded) 1 else 0),
  }

  // fraktor-added: a journal whose values have gone serves the next request, and a call whose values have gone
  // gives its answer.
  pure def journalsGoOn(c: Contract): bool = c.served == c.gone.intersect(JOURNAL_PLACES.union(CALLS))

  // fraktor-added: the panic of a drop reaches no log.
  pure def noPanicIsAnError(c: Contract): bool = c.errors == 0

  // fraktor-added: the end of one actor never ends the process.
  pure def systemGoesOn(c: Contract): bool = c.othersRun

  // fraktor-added: all ten rules together.
  pure def contractHolds(c: Contract): bool = and {
    everyValueGoesOnce(c),
    nothingOutlivesTheActor(c),
    failureHookRuns(c),
    everyRestartRecovers(c),
    postStopRunsOnce(c),
    noHandlerRuns(c),
    endIsTold(c),
    journalsGoOn(c),
    noPanicIsAnError(c),
    systemGoesOn(c),
  }
}

module classic_persistence_leftover_drop_boundary {
  import classic_persistence_leftover_drop_rules.*

  // fraktor-added: bound of the restarts in one walk.
  pure val MAX_RESTARTS: int = 2

  // fraktor-added: the actor after its recovery, and how it ended. A failed write ends it from inside.
  type Phase = Running | Stopped | Failed

  // fraktor-added: the input that a replay gives to the actor, its parent or a journal.
  type Action = Init | Hold({ place: Place }) | WantLateMessages | Restart | FailWrite | Stop | Release({ place: Place }) | Attempt({ place: Place }) | Rest

  // fraktor-added: the actor, its journals, and what they have shown so far. `used` holds each place that has ever
  // got its values. `isWriting` tells that a journal has an open write.
  type State = {
    phase: Phase,
    isWriting: bool,
    wantsLateMessages: bool,
    used: Set[Place],
    held: Set[Place],
    gone: Set[Place],
    cutShort: Set[Place],
    served: Set[Place],
    restarts: int,
    recoveries: int,
    failureHooks: int,
    postStops: int,
    handled: int,
    parentTold: int,
    watcherTold: int,
    errors: int,
    othersRun: bool,
  }

  // fraktor-added: the single state variable.
  var state: State

  // fraktor-added: names the step for the replay.
  var lastAction: Action

  // fraktor-added: an actor that has recovered, and nothing waits.
  pure val initial: State = {
    phase: Running,
    isWriting: false,
    wantsLateMessages: false,
    used: Set(),
    held: Set(),
    gone: Set(),
    cutShort: Set(),
    served: Set(),
    restarts: 0,
    recoveries: 1,
    failureHooks: 0,
    postStops: 0,
    handled: 0,
    parentTold: 0,
    watcherTold: 0,
    errors: 0,
    othersRun: true,
  }

  // fraktor-added: projects the state into the boundary contract.
  pure def view(s: State): Contract = {
    used: s.used,
    held: s.held,
    gone: s.gone,
    cutShort: s.cutShort,
    served: s.served,
    wantsLateMessages: s.wantsLateMessages,
    hasEnded: s.phase != Running,
    hasFailed: s.phase == Failed,
    restarts: s.restarts,
    recoveries: s.recoveries,
    failureHooks: s.failureHooks,
    postStops: s.postStops,
    handled: s.handled,
    parentTold: s.parentTold,
    watcherTold: s.watcherTold,
    errors: s.errors,
    othersRun: s.othersRun,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/Eventsourced.scala:494-521
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/Eventsourced.scala:847-857
  // fraktor-added: what the first incarnation may still keep. The internal stash also takes the inputs of the test,
  // so commands come last. A journal that holds values for another actor gets no write meanwhile.
  pure def keepsNow(s: State, place: Place): bool = and {
    s.phase == Running,
    s.held.intersect(JOURNAL_PLACES) == Set(),
    not(Delayed.in(s.used)),
    not(Commands.in(s.held)),
    s.restarts == 0 or place.in(Set(Handlers, Deliveries)),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/journal/ReplayFilter.scala:101-155
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/journal/AsyncWriteJournal.scala:576-600
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/journal/inmem/InmemJournal.scala:166-204
  // fraktor-added: the response to an earlier write holds back every later one, so a journal gets its values before
  // the actor writes. The values behind that response come alone.
  pure def journalKeepsNow(s: State, place: Place): bool = and {
    s.phase == Running,
    s.restarts == 0,
    not(s.isWriting),
    not(Delayed.in(s.used)),
    place == Delayed implies s.held == Set(),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/AtLeastOnceDelivery.scala:371-392
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/Eventsourced.scala:847-857
  // fraktor-added: only deliveries need no write, and the journal keeps the other actors apart from this one.
  pure def filled(s: State, place: Place): State = {
    ...s,
    used: s.used.union(Set(place)),
    held: s.held.union(Set(place)),
    isWriting: s.isWriting or not(place.in(Set(Deliveries, Filtered, Stored))),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/Eventsourced.scala:280-313
  // fraktor-added: an incarnation that ends drops what waits in it, and leaves the journals alone.
  pure def emptied(s: State): State = {
    val left = s.held.exclude(JOURNAL_PLACES)
    { ...s, held: s.held.exclude(left), gone: s.gone.union(left), postStops: s.postStops + 1 }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/Eventsourced.scala:280-306
  // fraktor-added: the journal still has the write of the last incarnation, which nobody waits for.
  pure def restarted(s: State): State = { ...emptied(s), restarts: s.restarts + 1, recoveries: s.recoveries + 1 }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/FaultHandling.scala:247-276
  pure def ended(s: State, phase: Phase): State = {
    val left = emptied(s)
    { ...left, phase: phase, parentTold: s.parentTold + 1, watcherTold: s.watcherTold + 1 }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/Eventsourced.scala:901-908
  pure def writeFailed(s: State): State = {
    val late: Set[Place] = if (s.wantsLateMessages) Set(LateMessages) else Set()
    val hooked = { ...s, used: s.used.union(late), held: s.held.union(late), failureHooks: s.failureHooks + 1 }
    ended(hooked, Failed)
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/journal/ReplayFilter.scala:101-155
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/journal/AsyncWriteJournal.scala:576-600
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/journal/inmem/InmemJournal.scala:166-204
  pure def released(s: State, place: Place): State = {
    ...s,
    held: s.held.exclude(Set(place)),
    gone: s.gone.union(Set(place)),
    served: s.served.union(Set(place)),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/Eventsourced.scala:400-521
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/journal/AsyncWriteJournal.scala:247-263
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/journal/AsyncWriteJournal.scala:474-484
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/journal/EventAdapters.scala:137-144
  // fraktor-added: the call lets every value go, and then it answers.
  pure def attempted(s: State, place: Place): State = {
    ...s,
    used: s.used.union(Set(place)),
    gone: s.gone.union(Set(place)),
    served: s.served.union(Set(place)),
  }

  // fraktor-added: sets the state and the label of a replay.
  action take(a: Action, s: State): bool = all { state' = s, lastAction' = a }

  // fraktor-added: the actor has recovered, and the journal has written nothing.
  action init: bool = take(Init, initial)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/Eventsourced.scala:494-521
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/Eventsourced.scala:847-857
  // fraktor-added: each place gets its two values once in a walk.
  action hold(place: Place): bool = all {
    not(place.in(state.used)),
    if (place.in(JOURNAL_PLACES)) journalKeepsNow(state, place) else keepsNow(state, place),
    take(Hold({ place: place }), filled(state, place)),
  }

  // fraktor-added: any place gets its values. The hook alone makes the late messages.
  action holdAny: bool = {
    nondet place = Set(Handlers, Events, AtomicEvents, Deferred, Commands, Deliveries, Filtered, Stored, Delayed).oneOf()
    hold(place)
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/Eventsourced.scala:901-908
  // fraktor-added: the hook for the open write will defer two messages behind one more event.
  action wantLateMessages: bool = all {
    not(state.wantsLateMessages),
    keepsNow(state, LateMessages),
    take(WantLateMessages, { ...state, wantsLateMessages: true, isWriting: true }),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/Eventsourced.scala:280-306
  // fraktor-added: a command fails, unless the internal stash takes it.
  action restart: bool = all {
    state.phase == Running,
    state.restarts < MAX_RESTARTS,
    not(Commands.in(state.held)),
    take(Restart, restarted(state)),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/Eventsourced.scala:901-908
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/test/scala/org/apache/pekko/persistence/EventSourcedActorFailureSpec.scala:212
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/test/scala/org/apache/pekko/persistence/EventSourcedActorFailureSpec.scala:220
  // fraktor-added: the journal answers the write of the first incarnation. The answer would also let the delayed
  // responses go, so there are none.
  action failWrite: bool = all {
    state.phase == Running,
    state.isWriting,
    state.restarts == 0,
    not(Delayed.in(state.used)),
    take(FailWrite, writeFailed(state)),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/FaultHandling.scala:247-276
  // fraktor-added: the parent stops the actor.
  action stop: bool = all { state.phase == Running, take(Stop, ended(state, Stopped)) }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/journal/ReplayFilter.scala:101-155
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/journal/AsyncWriteJournal.scala:576-600
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/journal/inmem/InmemJournal.scala:166-204
  // fraktor-added: the replay is stopped, the stored events are deleted, or the journal restarts.
  action release(place: Place): bool = all {
    place.in(state.held.intersect(JOURNAL_PLACES)),
    take(Release({ place: place }), released(state, place)),
  }

  // fraktor-added: any journal lets its values go.
  action releaseAny: bool = {
    nondet place = JOURNAL_PLACES.oneOf()
    release(place)
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/Eventsourced.scala:400-521
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/journal/AsyncWriteJournal.scala:247-263
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/journal/AsyncWriteJournal.scala:474-484
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/journal/EventAdapters.scala:137-144
  // fraktor-added: another actor makes the call, once in a walk. The response to an open write would hold its
  // answer back.
  action attempt(place: Place): bool = all {
    not(place.in(state.used)),
    not(state.isWriting),
    not(Delayed.in(state.used)),
    take(Attempt({ place: place }), attempted(state, place)),
  }

  // fraktor-added: any call lets its values go.
  action attemptAny: bool = {
    nondet place = CALLS.oneOf()
    attempt(place)
  }

  // fraktor-added: stutters once the actor has ended.
  action rest: bool = all { state.phase != Running, take(Rest, state) }

  // fraktor-added: next-state relation of the model.
  action step: bool = any { holdAny, wantLateMessages, restart, failWrite, stop, releaseAny, attemptAny, rest }

  // fraktor-added: `everyValueGoesOnce` of the contract in the current state.
  val everyValueGoesOnceNow: bool = everyValueGoesOnce(view(state))

  // fraktor-added: `nothingOutlivesTheActor` of the contract in the current state.
  val nothingOutlivesTheActorNow: bool = nothingOutlivesTheActor(view(state))

  // fraktor-added: `failureHookRuns` of the contract in the current state.
  val failureHookRunsNow: bool = failureHookRuns(view(state))

  // fraktor-added: `everyRestartRecovers` of the contract in the current state.
  val everyRestartRecoversNow: bool = everyRestartRecovers(view(state))

  // fraktor-added: `postStopRunsOnce` of the contract in the current state.
  val postStopRunsOnceNow: bool = postStopRunsOnce(view(state))

  // fraktor-added: `noHandlerRuns` of the contract in the current state.
  val noHandlerRunsNow: bool = noHandlerRuns(view(state))

  // fraktor-added: `endIsTold` of the contract in the current state.
  val endIsToldNow: bool = endIsTold(view(state))

  // fraktor-added: `journalsGoOn` of the contract in the current state.
  val journalsGoOnNow: bool = journalsGoOn(view(state))

  // fraktor-added: `noPanicIsAnError` of the contract in the current state.
  val noPanicIsAnErrorNow: bool = noPanicIsAnError(view(state))

  // fraktor-added: `systemGoesOn` of the contract in the current state.
  val systemGoesOnNow: bool = systemGoesOn(view(state))

  // fraktor-added: invariant checked by `quint verify`.
  val invariant: bool = contractHolds(view(state))

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/Eventsourced.scala:309-313
  // fraktor-added: values wait in every place of the actor when its parent stops it.
  run stopsWithValuesInEveryPlaceTest = init
    .then(hold(Deliveries))
    .then(hold(Handlers))
    .then(hold(Events))
    .then(hold(AtomicEvents))
    .then(hold(Deferred))
    .then(hold(Commands))
    .then(stop)
    .expect(state.gone == Set(Deliveries, Handlers, Events, AtomicEvents, Deferred, Commands) and state.postStops == 1)
    .expect(state.parentTold == 1 and state.watcherTold == 1 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/Eventsourced.scala:280-306
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/test/scala/org/apache/pekko/persistence/EventSourcedActorFailureSpec.scala:265
  // fraktor-added: the next incarnation keeps values again.
  run restartsAndStopsTest = init
    .then(hold(Events))
    .then(hold(AtomicEvents))
    .then(hold(Deferred))
    .then(hold(Deliveries))
    .then(restart)
    .then(hold(Handlers))
    .then(restart)
    .then(stop)
    .expect(state.gone == Set(Events, AtomicEvents, Deferred, Deliveries, Handlers) and state.recoveries == 3)
    .expect(state.postStops == 3 and state.parentTold == 1 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/Eventsourced.scala:901-908
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/test/scala/org/apache/pekko/persistence/EventSourcedActorFailureSpec.scala:220
  // fraktor-added: values wait in every place of the actor, and the hook adds two more.
  run writeFailsWithValuesInEveryPlaceTest = init
    .then(hold(Handlers))
    .then(hold(Events))
    .then(hold(AtomicEvents))
    .then(hold(Deferred))
    .then(hold(Deliveries))
    .then(wantLateMessages)
    .then(hold(Commands))
    .then(failWrite)
    .expect(state.gone == Set(Handlers, Events, AtomicEvents, Deferred, Deliveries, LateMessages, Commands))
    .expect(state.failureHooks == 1 and state.postStops == 1 and state.parentTold == 1 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/Eventsourced.scala:901-908
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/test/scala/org/apache/pekko/persistence/EventSourcedActorFailureSpec.scala:212
  // fraktor-added: the handlers alone wait. The first one that is dropped comes before the hook.
  run writeFailsBeforeItsHandlersTest = init
    .then(hold(Handlers))
    .then(failWrite)
    .expect(state.gone == Set(Handlers) and state.failureHooks == 1 and state.watcherTold == 1 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/journal/ReplayFilter.scala:101-155
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/journal/AsyncWriteJournal.scala:576-600
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/journal/inmem/InmemJournal.scala:166-204
  run journalsServeOnTest = init
    .then(hold(Filtered))
    .then(release(Filtered))
    .then(hold(Stored))
    .then(release(Stored))
    .then(hold(Delayed))
    .then(release(Delayed))
    .then(stop)
    .expect(state.served == JOURNAL_PLACES and state.gone == JOURNAL_PLACES and state.parentTold == 1 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/journal/ReplayFilter.scala:101-155
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/journal/inmem/InmemJournal.scala:166-204
  // fraktor-added: the actor ends first, and the journals keep their values.
  run journalsOutliveTheActorTest = init
    .then(hold(Filtered))
    .then(hold(Stored))
    .then(stop)
    .expect(state.gone == Set() and state.parentTold == 1)
    .then(release(Stored))
    .then(release(Filtered))
    .expect(state.served == Set(Filtered, Stored) and state.gone == Set(Filtered, Stored) and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/Eventsourced.scala:400-521
  // fraktor-added: the refused events and handlers go with the call, and the actor that keeps values goes on.
  run refusedCallsAnswerTest = init
    .then(attempt(RefusedPersist))
    .then(attempt(RefusedPersistAll))
    .then(attempt(RefusedDefer))
    .then(hold(Handlers))
    .then(stop)
    .expect(state.served == Set(RefusedPersist, RefusedPersistAll, RefusedDefer) and state.gone == state.used)
    .expect(state.parentTold == 1 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/Eventsourced.scala:893-900
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/journal/AsyncWriteJournal.scala:247-263
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/journal/AsyncWriteJournal.scala:474-484
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/test/scala/org/apache/pekko/persistence/EventSourcedActorFailureSpec.scala:232
  // fraktor-added: each rejected write calls its hook, whoever failed it.
  run rejectedWritesAnswerTest = init
    .then(attempt(FailedWriteAdapter))
    .then(attempt(FailedSerializer))
    .then(attempt(RejectedWrite))
    .then(hold(Events))
    .then(restart)
    .expect(state.served == Set(FailedWriteAdapter, FailedSerializer, RejectedWrite) and state.gone == state.used)
    .expect(state.recoveries == 2 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/journal/EventAdapters.scala:137-144
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/journal/ReplayFilter.scala:101-188
  // fraktor-added: each replay ends in a failure or in the end of the recovery.
  run replaysThatEndEarlyAnswerTest = init
    .then(attempt(FailedReadAdapter))
    .then(attempt(FailedFilter))
    .then(attempt(RepairedFilter))
    .expect(state.served == Set(FailedReadAdapter, FailedFilter, RepairedFilter) and state.gone == state.used)
    .expect(invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/Persistent.scala:44-68
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/AtLeastOnceDelivery.scala:271-392
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/journal/inmem/InmemJournal.scala:166-204
  // fraktor-added: what holds deliveries, deferred messages or stored events lets them go.
  run deliveriesAndRequestsLetGoTest = init
    .then(attempt(DeferredRequest))
    .then(attempt(MixedAtomicWrite))
    .then(attempt(Redeliveries))
    .then(attempt(TickWarnings))
    .then(attempt(WarningMessage))
    .then(attempt(Snapshot))
    .then(attempt(ReplacedDeliveries))
    .then(attempt(RepeatedDeliveryId))
    .then(attempt(ConfirmedDelivery))
    .then(attempt(ReusedDeliveryId))
    .then(attempt(EndedStore))
    .expect(state.gone == state.used and state.served == state.used and state.used.size() == 11 and invariant)
}
