// SPDX-License-Identifier: Apache-2.0
// spec-kind: boundary
// spec-version: 0.2.0
//
// Boundary between the last owner of the description of a persistent aggregate and the drops of the
// functions and adapters in it (#3949).
//
// The user describes an aggregate by functions and adapters: the initial state, the event handler,
// the adapters, the tagger, the snapshot predicate, the signal handler, the clock and the command
// handler. The test and every actor that runs the description share it. Pekko leaves it to the
// garbage collector. Rust drops it with its last owner, and each function may own a value of the user
// whose `Drop` panics. Every one of this model does. Dropped in one go, the second panic would end the
// process, and the first one alone would come out where the last owner goes.
//
// So each function and each adapter is dropped by itself, and its panic stays inside. The actor ends
// or restarts as if no drop had failed.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/internal/EventSourcedBehaviorImpl.scala:104-124, persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/state/internal/DurableStateBehaviorImpl.scala:71-82, actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/Supervision.scala:336-353, actor/src/main/scala/org/apache/pekko/actor/dungeon/FaultHandling.scala:247-276
// spec: persistence-typed-tests/src/test/scala/org/apache/pekko/persistence/typed/scaladsl/EventSourcedBehaviorFailureSpec.scala:279-291
// Differences: a value may fail as it is dropped, which the garbage collector never does.
module effector_closure_drop_rules {
  // fraktor-added: how the user describes the aggregate. An effector is the core that a behavior uses.
  type Kind = EventEffector | StateEffector | EventBehavior | StateBehavior

  // fraktor-added: what the aggregate shows outside, and what the history of the walk asks of it. `owners`
  // counts the test and the actors that share the description, and `left` the values that did not go.
  type Contract = {
    kind: Kind,
    isDescribed: bool,
    owners: int,
    failures: int,
    stops: int,
    dropped: int,
    left: int,
    preRestarts: int,
    postStops: int,
    parentTold: int,
    watcherTold: int,
    errors: int,
    othersRun: bool,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/internal/EventSourcedBehaviorImpl.scala:104-124
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/state/internal/DurableStateBehaviorImpl.scala:71-82
  // fraktor-added: each function and each adapter owns one value. An event-sourced aggregate has the initial
  // state, the event handler, two adapters, the tagger, the snapshot predicate, the signal handler, the
  // clock and the command handler. A state-sourced one has the initial state, an adapter, the factory of
  // the store, the signal handler, the clock and the command handler.
  pure def valuesOf(kind: Kind): int = if (kind.in(Set(EventEffector, EventBehavior))) 9 else 6

  // fraktor-added: a value waits or was dropped once.
  pure def noValueGoesTwice(c: Contract): bool = c.dropped + c.left == (if (c.isDescribed) valuesOf(c.kind) else 0)

  // fraktor-added: a restart, or the end of one of several owners, drops nothing.
  pure def noValueGoesEarly(c: Contract): bool = c.owners > 0 implies c.dropped == 0

  // fraktor-added: the last owner takes all values with it.
  pure def noValueStays(c: Contract): bool = c.owners == 0 implies c.left == 0

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/Supervision.scala:336-353
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed-tests/src/test/scala/org/apache/pekko/persistence/typed/scaladsl/EventSourcedBehaviorFailureSpec.scala:279-291
  pure def everyFailureIsSeen(c: Contract): bool = c.preRestarts == c.failures

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/FaultHandling.scala:247-276
  pure def postStopRunsOnce(c: Contract): bool = c.postStops == c.stops

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/FaultHandling.scala:247-276
  pure def endIsTold(c: Contract): bool = and {
    c.parentTold == c.stops,
    c.watcherTold == c.stops,
  }

  // fraktor-added: the panic of a drop reaches no log.
  pure def noPanicIsAnError(c: Contract): bool = c.errors == 0

  // fraktor-added: the end of one owner never ends the process.
  pure def systemGoesOn(c: Contract): bool = c.othersRun

  // fraktor-added: all eight rules together.
  pure def contractHolds(c: Contract): bool = and {
    noValueGoesTwice(c),
    noValueGoesEarly(c),
    noValueStays(c),
    everyFailureIsSeen(c),
    postStopRunsOnce(c),
    endIsTold(c),
    noPanicIsAnError(c),
    systemGoesOn(c),
  }
}

module effector_closure_drop_boundary {
  import effector_closure_drop_rules.*

  // fraktor-added: two actors share one description.
  pure val MAX_STARTS: int = 2

  // fraktor-added: bound of the failures in one walk.
  pure val MAX_FAILURES: int = 2

  // fraktor-added: whether the test has a description, and still holds it.
  type Handle = Undescribed | Held | Released

  // fraktor-added: the input that a replay gives to the test, to an actor or to its parent.
  type Action = Init | Describe({ kind: Kind }) | Start | Crash | Release | Stop | Rest

  // fraktor-added: the description, its owners and what the system has shown of them. The actor that started last
  // fails and stops first.
  type State = {
    kind: Kind,
    handle: Handle,
    starts: int,
    running: int,
    failures: int,
    stops: int,
    dropped: int,
    left: int,
    preRestarts: int,
    postStops: int,
    parentTold: int,
    watcherTold: int,
    errors: int,
    othersRun: bool,
  }

  // fraktor-added: the single state variable.
  var state: State

  // fraktor-added: names the step for the replay.
  var lastAction: Action

  // fraktor-added: no description yet.
  pure val initial: State = {
    kind: EventEffector,
    handle: Undescribed,
    starts: 0,
    running: 0,
    failures: 0,
    stops: 0,
    dropped: 0,
    left: 0,
    preRestarts: 0,
    postStops: 0,
    parentTold: 0,
    watcherTold: 0,
    errors: 0,
    othersRun: true,
  }

  // fraktor-added: the test and the running actors own the description.
  pure def ownersOf(s: State): int = s.running + (if (s.handle == Held) 1 else 0)

  // fraktor-added: projects the state into the boundary contract.
  pure def view(s: State): Contract = {
    kind: s.kind,
    isDescribed: s.handle != Undescribed,
    owners: ownersOf(s),
    failures: s.failures,
    stops: s.stops,
    dropped: s.dropped,
    left: s.left,
    preRestarts: s.preRestarts,
    postStops: s.postStops,
    parentTold: s.parentTold,
    watcherTold: s.watcherTold,
    errors: s.errors,
    othersRun: s.othersRun,
  }

  // fraktor-added: the values go once nobody owns the description, one after the other.
  pure def settled(s: State): State =
    if (ownersOf(s) > 0) s else { ...s, dropped: s.dropped + s.left, left: 0 }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/Supervision.scala:336-353
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed-tests/src/test/scala/org/apache/pekko/persistence/typed/scaladsl/EventSourcedBehaviorFailureSpec.scala:279-291
  // fraktor-added: `PreRestart` reaches the signal handler, and the new incarnation uses the same description.
  pure def restarted(s: State): State = { ...s, failures: s.failures + 1, preRestarts: s.preRestarts + 1 }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/FaultHandling.scala:247-276
  // fraktor-added: the actor gives its share of the description back.
  pure def stopped(s: State): State = settled({
    ...s,
    running: s.running - 1,
    stops: s.stops + 1,
    postStops: s.postStops + 1,
    parentTold: s.parentTold + 1,
    watcherTold: s.watcherTold + 1,
  })

  // fraktor-added: sets the state and the label of a replay.
  action take(a: Action, s: State): bool = all { state' = s, lastAction' = a }

  // fraktor-added: no description yet.
  action init: bool = take(Init, initial)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/internal/EventSourcedBehaviorImpl.scala:104-124
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/state/internal/DurableStateBehaviorImpl.scala:71-82
  action describe(kind: Kind): bool = all {
    state.handle == Undescribed,
    take(Describe({ kind: kind }), { ...state, kind: kind, handle: Held, left: valuesOf(kind) }),
  }

  // fraktor-added: the user describes an aggregate of any kind.
  action describeAny: bool = {
    nondet kind = Set(EventEffector, StateEffector, EventBehavior, StateBehavior).oneOf()
    describe(kind)
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/internal/EventSourcedBehaviorImpl.scala:104-124
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/state/internal/DurableStateBehaviorImpl.scala:71-82
  // fraktor-added: an actor starts with the description that the test holds, recovers and waits for a command.
  action start: bool = all {
    state.handle == Held,
    state.starts < MAX_STARTS,
    take(Start, { ...state, starts: state.starts + 1, running: state.running + 1 }),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed-tests/src/test/scala/org/apache/pekko/persistence/typed/scaladsl/EventSourcedBehaviorFailureSpec.scala:279-291
  // fraktor-added: the command handler of the last actor fails.
  action crash: bool = all {
    state.running > 0,
    state.failures < MAX_FAILURES,
    take(Crash, restarted(state)),
  }

  // fraktor-added: the test drops its share of the description.
  action release: bool = all {
    state.handle == Held,
    take(Release, settled({ ...state, handle: Released })),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/FaultHandling.scala:247-276
  // fraktor-added: the parent stops the last actor.
  action stop: bool = all {
    state.running > 0,
    take(Stop, stopped(state)),
  }

  // fraktor-added: stutters once nobody owns the description.
  action rest: bool = all { state.handle == Released, state.running == 0, take(Rest, state) }

  // fraktor-added: next-state relation of the model.
  action step: bool = any { describeAny, start, crash, release, stop, rest }

  // fraktor-added: `noValueGoesTwice` of the contract in the current state.
  val noValueGoesTwiceNow: bool = noValueGoesTwice(view(state))

  // fraktor-added: `noValueGoesEarly` of the contract in the current state.
  val noValueGoesEarlyNow: bool = noValueGoesEarly(view(state))

  // fraktor-added: `noValueStays` of the contract in the current state.
  val noValueStaysNow: bool = noValueStays(view(state))

  // fraktor-added: `everyFailureIsSeen` of the contract in the current state.
  val everyFailureIsSeenNow: bool = everyFailureIsSeen(view(state))

  // fraktor-added: `postStopRunsOnce` of the contract in the current state.
  val postStopRunsOnceNow: bool = postStopRunsOnce(view(state))

  // fraktor-added: `endIsTold` of the contract in the current state.
  val endIsToldNow: bool = endIsTold(view(state))

  // fraktor-added: `noPanicIsAnError` of the contract in the current state.
  val noPanicIsAnErrorNow: bool = noPanicIsAnError(view(state))

  // fraktor-added: `systemGoesOn` of the contract in the current state.
  val systemGoesOnNow: bool = systemGoesOn(view(state))

  // fraktor-added: invariant checked by `quint verify`.
  val invariant: bool = and {
    contractHolds(view(state)),
    state.running == state.starts - state.stops,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/FaultHandling.scala:247-276
  // fraktor-added: the actor is the last owner.
  run eventEffectorStopsTest = init
    .then(describe(EventEffector))
    .then(start)
    .then(release)
    .then(stop)
    .expect(state.dropped == 9 and state.postStops == 1 and state.parentTold == 1 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/FaultHandling.scala:247-276
  // fraktor-added: the actor is the last owner.
  run stateEffectorStopsTest = init
    .then(describe(StateEffector))
    .then(start)
    .then(release)
    .then(stop)
    .expect(state.dropped == 6 and state.postStops == 1 and state.watcherTold == 1 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed-tests/src/test/scala/org/apache/pekko/persistence/typed/scaladsl/EventSourcedBehaviorFailureSpec.scala:279-291
  // fraktor-added: each restart keeps the values.
  run eventBehaviorRestartsTest = init
    .then(describe(EventBehavior))
    .then(start)
    .then(release)
    .then(crash)
    .then(crash)
    .expect(state.dropped == 0 and state.preRestarts == 2)
    .then(stop)
    .expect(state.dropped == 9 and state.postStops == 1 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed-tests/src/test/scala/org/apache/pekko/persistence/typed/scaladsl/EventSourcedBehaviorFailureSpec.scala:279-291
  // fraktor-added: the restart keeps the values.
  run stateBehaviorRestartsTest = init
    .then(describe(StateBehavior))
    .then(start)
    .then(release)
    .then(crash)
    .expect(state.dropped == 0 and state.preRestarts == 1)
    .then(stop)
    .expect(state.dropped == 6 and state.postStops == 1 and invariant)

  // fraktor-added: one of two actors restarts, and the second one that stops takes the values with it.
  run eventEffectorIsSharedTest = init
    .then(describe(EventEffector))
    .then(start)
    .then(start)
    .then(release)
    .then(crash)
    .then(stop)
    .expect(state.dropped == 0 and state.parentTold == 1)
    .then(stop)
    .expect(state.dropped == 9 and state.parentTold == 2 and invariant)

  // fraktor-added: the test owns the description longer than two actors.
  run stateEffectorOutlivesActorsTest = init
    .then(describe(StateEffector))
    .then(start)
    .then(crash)
    .then(stop)
    .then(start)
    .then(stop)
    .expect(state.dropped == 0 and state.watcherTold == 2)
    .then(release)
    .expect(state.dropped == 6 and invariant)

  // fraktor-added: nobody starts an actor.
  run eventEffectorIsUnusedTest = init
    .then(describe(EventEffector))
    .then(release)
    .expect(state.dropped == 9 and state.parentTold == 0 and invariant)

  // fraktor-added: nobody starts an actor.
  run stateBehaviorIsUnusedTest = init
    .then(describe(StateBehavior))
    .then(release)
    .expect(state.dropped == 6 and state.parentTold == 0 and invariant)
}
