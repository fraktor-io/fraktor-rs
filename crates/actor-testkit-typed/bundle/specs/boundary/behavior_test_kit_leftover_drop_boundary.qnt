// SPDX-License-Identifier: Apache-2.0
// spec-kind: boundary
// spec-version: 0.2.0
//
// Boundary between a `BehaviorTestKit` and the drops of what it still keeps when a test clears it
// or lets go of it: effects that nobody took, messages in an inbox, unhandled messages, functions
// of message adapters, messages of timers, behaviors that are kept for a failure, children, causes
// of log entries, and tasks that never ran (#3948).
//
// Pekko leaves such values to the garbage collector. Rust drops them on the thread of the test,
// and a `Drop` of the user may panic. Every value of this model does. A container that dropped its
// values in one go would end the test process with the second panic.
//
// Each container drops its values one by one and keeps the panics inside, so the test goes on. The
// same holds for an owner that keeps two values side by side: a timer and a recorded timer with a key
// and a message, and a kit and a child with two behaviors. A task may hand over another one as it is
// dropped, and the end of the kit drops that one too. The kit may also go while a failed test unwinds.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: actor-testkit-typed/src/main/scala/org/apache/pekko/actor/testkit/typed/internal/EffectfulActorContext.scala:44, actor-testkit-typed/src/main/scala/org/apache/pekko/actor/testkit/typed/internal/EffectfulActorContext.scala:164, actor-testkit-typed/src/main/scala/org/apache/pekko/actor/testkit/typed/internal/EffectfulActorContext.scala:189, actor-testkit-typed/src/main/scala/org/apache/pekko/actor/testkit/typed/internal/TestInboxImpl.scala:35, actor-testkit-typed/src/main/scala/org/apache/pekko/actor/testkit/typed/internal/ControlledExecutor.scala:28-34, actor-testkit-typed/src/main/scala/org/apache/pekko/actor/testkit/typed/internal/StubbedActorContext.scala:94-98, actor-testkit-typed/src/main/scala/org/apache/pekko/actor/testkit/typed/internal/StubbedActorContext.scala:265-279, actor-testkit-typed/src/main/scala/org/apache/pekko/actor/testkit/typed/internal/BehaviorTestKitImpl.scala:54-63, actor-testkit-typed/src/main/scala/org/apache/pekko/actor/testkit/typed/internal/BehaviorTestKitImpl.scala:163-183, actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/ActorContextImpl.scala:108
// spec: actor-testkit-typed/src/test/scala/org/apache/pekko/actor/testkit/typed/scaladsl/BehaviorTestKitSpec.scala:284
// Differences: a value may fail as it is dropped, which the garbage collector never does.
module behavior_test_kit_leftover_drop_rules {
  // fraktor-added: the containers of a kit. Each one gets two values, because the second panic ends
  // the process.
  // - `ErasedUnhandled`: unhandled messages of a transformed behavior, whose type is another one.
  // - `Layers`: the behaviors of nested unstashes that a supervisor may ask for after a failure.
  // - `TimerParts` and `EffectParts`: the key and the message of one timer, and of one recorded timer.
  // - `ChildBehaviors` and `KitBehaviors`: the behavior that a child or the kit started from, and the
  //   one that it runs.
  type Place =
    | Effects
    | Inbox
    | Unhandled
    | ErasedUnhandled
    | Adapters
    | Timers
    | Layers
    | Children
    | LogEntries
    | TimerParts
    | EffectParts
    | ChildBehaviors
    | KitBehaviors
    | Tasks

  // fraktor-added: what the test sees of the kit. Of a container in `gone` both values were
  // dropped, and of one in `cutShort` only the first. `lateTasks` counts the dropped tasks that came
  // while another one was dropped, and `escaped` the panics that reached the test.
  type Contract = {
    hasClosed: bool,
    given: Set[Place],
    held: Set[Place],
    gone: Set[Place],
    cutShort: Set[Place],
    lateTasks: int,
    escaped: int,
    testGoesOn: bool,
  }

  // fraktor-added: every value is either kept or dropped, and a closed kit keeps none.
  pure def nothingStaysBehind(c: Contract): bool = and {
    c.cutShort == Set(),
    c.given == c.held.union(c.gone),
    c.held.intersect(c.gone) == Set(),
    c.hasClosed implies c.held == Set(),
  }

  // fraktor-added: the end of the kit also drops the task that the first task hands over.
  pure def lateTaskGoes(c: Contract): bool = c.lateTasks == (if (c.gone.contains(Tasks)) 1 else 0)

  // fraktor-added: no call of the kit fails the test because of a drop.
  pure def noPanicEscapes(c: Contract): bool = c.escaped == 0

  // fraktor-added: the test process never ends early.
  pure def processGoesOn(c: Contract): bool = c.testGoesOn

  // fraktor-added: all four rules together.
  pure def contractHolds(c: Contract): bool = and {
    nothingStaysBehind(c),
    lateTaskGoes(c),
    noPanicEscapes(c),
    processGoesOn(c),
  }
}

module behavior_test_kit_leftover_drop_boundary {
  import behavior_test_kit_leftover_drop_rules.*

  // fraktor-added: every container.
  pure val PLACES: Set[Place] = Set(
    Effects,
    Inbox,
    Unhandled,
    ErasedUnhandled,
    Adapters,
    Timers,
    Layers,
    Children,
    LogEntries,
    TimerParts,
    EffectParts,
    ChildBehaviors,
    KitBehaviors,
    Tasks,
  )

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-testkit-typed/src/main/scala/org/apache/pekko/actor/testkit/typed/internal/StubbedActorContext.scala:279
  // One call forgets both, because Pekko keeps them in one list.
  pure val UNHANDLED: Set[Place] = Set(Unhandled, ErasedUnhandled)

  // fraktor-added: the containers that a call empties while the kit is open: `clearUnhandled`
  // (`StubbedActorContext.scala:279`), `cancelAll` (`EffectfulActorContext.scala:189`), `clearLog`
  // (`StubbedActorContext.scala:265-266`), and the end of an unstash that did not fail.
  pure val CLEARABLE: Set[Place] = UNHANDLED.union(Set(Timers, LogEntries, Layers))

  // fraktor-added: the test has the kit from the start of the model.
  type Progress = Open | Closed

  // fraktor-added: the kit, and what the test has seen of it.
  type State = {
    progress: Progress,
    given: Set[Place],
    held: Set[Place],
    gone: Set[Place],
    cutShort: Set[Place],
    lateTasks: int,
    escaped: int,
    testGoesOn: bool,
  }

  // fraktor-added: the single state variable.
  var state: State

  // fraktor-added: an open kit that keeps nothing.
  pure val initial: State = {
    progress: Open,
    given: Set(),
    held: Set(),
    gone: Set(),
    cutShort: Set(),
    lateTasks: 0,
    escaped: 0,
    testGoesOn: true,
  }

  // fraktor-added: projects the state into the boundary contract.
  pure def view(s: State): Contract = {
    hasClosed: s.progress == Closed,
    given: s.given,
    held: s.held,
    gone: s.gone,
    cutShort: s.cutShort,
    lateTasks: s.lateTasks,
    escaped: s.escaped,
    testGoesOn: s.testGoesOn,
  }

  // fraktor-added: the containers that the call for `place` empties.
  pure def emptiedWith(place: Place): Set[Place] =
    if (UNHANDLED.contains(place)) UNHANDLED else Set(place)

  // fraktor-added: the kit forgets what it keeps in `places`.
  pure def forgotten(s: State, places: Set[Place]): State = {
    ...s,
    held: s.held.exclude(places),
    gone: s.gone.union(s.held.intersect(places)),
  }

  // fraktor-added: the test lets go of the kit.
  pure def closed(s: State): State = {
    ...forgotten(s, PLACES),
    progress: Closed,
    lateTasks: if (s.held.contains(Tasks)) 1 else 0,
  }

  // fraktor-added: an open kit that keeps nothing.
  action init: bool = state' = initial

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-testkit-typed/src/main/scala/org/apache/pekko/actor/testkit/typed/internal/BehaviorTestKitImpl.scala:163-183
  // The kit gets two values to keep in `place`, once in its life. It would run the tasks after its
  // next message, so they come last. A kit has two behaviors from its start until its first message.
  action holdIn(place: Place): bool = all {
    state.progress == Open,
    not(state.held.contains(Tasks)),
    not(state.given.contains(place)),
    place == KitBehaviors implies state.given == Set(),
    state.held.contains(KitBehaviors) implies place == Tasks,
    state' = { ...state, given: state.given.union(Set(place)), held: state.held.union(Set(place)) },
  }

  // fraktor-added: the kit gets values to keep in any container.
  action hold: bool = {
    nondet place = PLACES.oneOf()
    holdIn(place)
  }

  // fraktor-added: a call empties `place`. Timers go with a message, which would run the tasks. The
  // effect of a cancelled timer keeps its key, so `TimerParts` stays out of such a call.
  action forgetIn(place: Place): bool = all {
    state.progress == Open,
    not(state.held.contains(Tasks)),
    place == Timers implies not(state.held.contains(TimerParts)),
    state.held.contains(place),
    state' = forgotten(state, emptiedWith(place)),
  }

  // fraktor-added: a call empties any container that has one.
  action forget: bool = {
    nondet place = CLEARABLE.oneOf()
    forgetIn(place)
  }

  // fraktor-added: the test lets go of the kit.
  action close: bool = all {
    state.progress == Open,
    state' = closed(state),
  }

  // fraktor-added: the test fails, and the kit goes while that panic unwinds. One more panic would end
  // the process.
  action unwind: bool = all {
    state.progress == Open,
    state' = closed(state),
  }

  // fraktor-added: stutters once the kit is closed or has dropped all that it got.
  action rest: bool = all {
    state.progress == Closed or (state.given != Set() and state.held == Set()),
    state' = state,
  }

  // fraktor-added: next-state relation of the model.
  action step: bool = any { hold, forget, close, unwind, rest }

  // fraktor-added: the kit gets values for one of `places` as the first step of a walk.
  action holdFirst(places: Set[Place]): bool = {
    nondet place = places.oneOf()
    all {
      state == initial,
      holdIn(place),
    }
  }

  // fraktor-added: negative control, the second panic at the end of the kit ends the process (#3948).
  action mutantCloseAborts: bool = all {
    state.held != Set(),
    state' = { ...closed(state), testGoesOn: false },
  }

  // fraktor-added: negative control, the end of the kit leaves the values behind the first panic.
  action mutantCloseLeavesRest: bool = all {
    state.held != Set(),
    state' = { ...closed(state), gone: Set(), cutShort: state.held },
  }

  // fraktor-added: negative control, the first panic at the end of the kit reaches the test.
  action mutantClosePanics: bool = all {
    state.held != Set(),
    state' = { ...closed(state), escaped: 1 },
  }

  // fraktor-added: negative control, the first panic ends the process while a failed test unwinds.
  action mutantUnwindAborts: bool = all {
    state.held != Set(),
    state' = { ...closed(state), testGoesOn: false },
  }

  // fraktor-added: negative control, a task that comes as another one goes stays behind.
  action mutantLateTaskStays: bool = all {
    state.held.contains(Tasks),
    state' = { ...closed(state), lateTasks: 0 },
  }

  // fraktor-added: negative control, the second panic of a call that empties a container ends the
  // process (#3948).
  action mutantForgetAborts: bool = all {
    state.held != Set(),
    state' = { ...forgotten(state, CLEARABLE), testGoesOn: false },
  }

  // fraktor-added: negative control, such a call leaves the values behind the first panic.
  action mutantForgetLeavesRest: bool = all {
    state.held != Set(),
    state' = { ...forgotten(state, CLEARABLE), gone: Set(), cutShort: state.held },
  }

  // fraktor-added: negative control, the first panic of such a call reaches the test.
  action mutantForgetPanics: bool = all {
    state.held != Set(),
    state' = { ...forgotten(state, CLEARABLE), escaped: 1 },
  }

  // fraktor-added: walks of any container that may take `mutantCloseAborts`.
  action mutantStepCloseAborts: bool = any { holdFirst(PLACES), mutantCloseAborts, rest }

  // fraktor-added: walks of any container that may take `mutantCloseLeavesRest`.
  action mutantStepCloseLeavesRest: bool = any { holdFirst(PLACES), mutantCloseLeavesRest, rest }

  // fraktor-added: walks of any container that may take `mutantClosePanics`.
  action mutantStepClosePanics: bool = any { holdFirst(PLACES), mutantClosePanics, rest }

  // fraktor-added: walks of any container that may take `mutantUnwindAborts`.
  action mutantStepUnwindAborts: bool = any { holdFirst(PLACES), mutantUnwindAborts, rest }

  // fraktor-added: walks of tasks that may take `mutantLateTaskStays`.
  action mutantStepLateTaskStays: bool = any { holdFirst(Set(Tasks)), mutantLateTaskStays, rest }

  // fraktor-added: walks of a clearable container that may take `mutantForgetAborts`.
  action mutantStepForgetAborts: bool = any { holdFirst(CLEARABLE), mutantForgetAborts, rest }

  // fraktor-added: walks of a clearable container that may take `mutantForgetLeavesRest`.
  action mutantStepForgetLeavesRest: bool = any { holdFirst(CLEARABLE), mutantForgetLeavesRest, rest }

  // fraktor-added: walks of a clearable container that may take `mutantForgetPanics`.
  action mutantStepForgetPanics: bool = any { holdFirst(CLEARABLE), mutantForgetPanics, rest }

  // fraktor-added: invariant checked by `quint verify`.
  val invariant: bool = contractHolds(view(state))

  // fraktor-added: the end of the kit drops what is in all of its containers, and the late task. The
  // two behaviors of a kit that has got no message are apart, in `bothBehaviorsOfAKitGoTest`.
  run closeDropsEveryContainerTest = init
    .then(holdIn(Effects))
    .then(holdIn(Inbox))
    .then(holdIn(Unhandled))
    .then(holdIn(ErasedUnhandled))
    .then(holdIn(Adapters))
    .then(holdIn(Timers))
    .then(holdIn(Layers))
    .then(holdIn(Children))
    .then(holdIn(LogEntries))
    .then(holdIn(TimerParts))
    .then(holdIn(EffectParts))
    .then(holdIn(ChildBehaviors))
    .then(holdIn(Tasks))
    .expect(state.held == PLACES.exclude(Set(KitBehaviors)) and state.gone == Set() and invariant)
    .then(close)
    .expect(state.gone == PLACES.exclude(Set(KitBehaviors)) and state.lateTasks == 1 and state.escaped == 0 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-testkit-typed/src/main/scala/org/apache/pekko/actor/testkit/typed/internal/BehaviorTestKitImpl.scala:54-63
  run bothBehaviorsOfAKitGoTest = init
    .then(holdIn(KitBehaviors))
    .then(holdIn(Tasks))
    .then(close)
    .expect(state.gone == Set(KitBehaviors, Tasks) and state.lateTasks == 1 and invariant)

  // fraktor-added: the first message would replace one of the two behaviors.
  run bothBehaviorsOfAKitTakeNoMessageTest = init
    .then(holdIn(KitBehaviors))
    .then(holdIn(Effects))
    .fail()

  // fraktor-added: a failed test leaves as little behind as one that lets go of the kit.
  run failedTestDropsEverythingTest = init
    .then(holdIn(Children))
    .then(holdIn(Tasks))
    .then(unwind)
    .expect(state.gone == Set(Children, Tasks) and state.lateTasks == 1 and state.testGoesOn and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-testkit-typed/src/main/scala/org/apache/pekko/actor/testkit/typed/internal/StubbedActorContext.scala:279
  run oneCallForgetsAllUnhandledMessagesTest = init
    .then(holdIn(Unhandled))
    .then(holdIn(ErasedUnhandled))
    .then(holdIn(Inbox))
    .then(forgetIn(Unhandled))
    .expect(state.gone == UNHANDLED and state.held == Set(Inbox) and state.progress == Open and invariant)
    .then(close)
    .expect(state.gone == UNHANDLED.union(Set(Inbox)) and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-testkit-typed/src/test/scala/org/apache/pekko/actor/testkit/typed/scaladsl/BehaviorTestKitSpec.scala:284
  run clearedLogLeavesTheKitOpenTest = init
    .then(holdIn(LogEntries))
    .then(forgetIn(LogEntries))
    .expect(state.gone == Set(LogEntries) and state.progress == Open and invariant)
    .then(holdIn(Effects))
    .then(close)
    .expect(state.gone == Set(LogEntries, Effects) and invariant)

  // fraktor-added: the tasks run after the next message, so nothing is held or emptied by one.
  run tasksComeLastTest = init
    .then(holdIn(Timers))
    .then(holdIn(Tasks))
    .then(forgetIn(Timers))
    .fail()

  // fraktor-added: negative control breaks `processGoesOn`.
  run mutantCloseAbortsTest = init
    .then(holdFirst(PLACES))
    .then(mutantCloseAborts)
    .expect(not(processGoesOn(view(state))) and not(invariant))

  // fraktor-added: negative control breaks `processGoesOn` for a test that fails.
  run mutantUnwindAbortsTest = init
    .then(holdFirst(PLACES))
    .then(mutantUnwindAborts)
    .expect(not(processGoesOn(view(state))) and not(invariant))

  // fraktor-added: negative control breaks `nothingStaysBehind`.
  run mutantCloseLeavesRestTest = init
    .then(holdFirst(PLACES))
    .then(mutantCloseLeavesRest)
    .expect(not(nothingStaysBehind(view(state))) and not(invariant))

  // fraktor-added: negative control breaks `noPanicEscapes`.
  run mutantClosePanicsTest = init
    .then(holdFirst(PLACES))
    .then(mutantClosePanics)
    .expect(not(noPanicEscapes(view(state))) and not(invariant))

  // fraktor-added: negative control breaks `lateTaskGoes`.
  run mutantLateTaskStaysTest = init
    .then(holdIn(Tasks))
    .then(mutantLateTaskStays)
    .expect(not(lateTaskGoes(view(state))) and not(invariant))

  // fraktor-added: negative control breaks `processGoesOn` for a call that empties a container.
  run mutantForgetAbortsTest = init
    .then(holdFirst(CLEARABLE))
    .then(mutantForgetAborts)
    .expect(not(processGoesOn(view(state))) and not(invariant))

  // fraktor-added: negative control breaks `nothingStaysBehind` for such a call.
  run mutantForgetLeavesRestTest = init
    .then(holdFirst(CLEARABLE))
    .then(mutantForgetLeavesRest)
    .expect(not(nothingStaysBehind(view(state))) and not(invariant))

  // fraktor-added: negative control breaks `noPanicEscapes` for such a call.
  run mutantForgetPanicsTest = init
    .then(holdFirst(CLEARABLE))
    .then(mutantForgetPanics)
    .expect(not(noPanicEscapes(view(state))) and not(invariant))
}
