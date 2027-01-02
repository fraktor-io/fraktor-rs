// SPDX-License-Identifier: Apache-2.0
// spec-kind: boundary
// spec-version: 0.2.0
//
// Boundary between the end of a behavior of a typed actor and the drops of the values that the
// behavior owns: its functions, its state, its interceptor, the callback of a stop, the messages
// that a router or a controller of reliable delivery keeps, what waits for the start of a guardian,
// the unstashes that an effector has put off, and the functions that adapt a message for the actor
// (#3915). A behavior that never runs counts as well (#4214).
//
// Pekko forgets a behavior when the actor stops, restarts or moves on to the next one, and leaves
// the values to the garbage collector. Rust drops them on the thread of the actor, and a `Drop` of
// the user may panic. Every value of this model does. A second panic during the unwind of the
// first one ends the process.
//
// Each value is dropped by itself. The adapter publishes each panic of a behavior or a router as an
// `Error` of the actor. The buffers of reliable delivery, a starting guardian, an unstash that waits
// and a function that adapts a message keep the panics inside and tell nobody. In both cases a stop
// runs its callback and tells the parent and the watchers, and the next behavior or incarnation
// handles messages.
//
// A guardian holds the messages back, and the behavior of the user, until its system has started. A
// start that fails stops it. `Fail` lets the behavior of the user panic as it starts, so the messages
// go while that panic unwinds. The parent of a guardian answers its end with the end of the system.
//
// An effector puts off the unstashes of its aggregate. They go with the actor, or, with `Fail`, while
// the panic of a handler that has its turn unwinds.
//
// An answer, a piped result and a message for a spawned adapter travel to the actor with the function
// that adapts them. Behind a stop nobody runs that function, so the two go side by side. So do the two
// functions of a request whose target type has been mapped. With `Fail`, the request of an ask cannot
// be made, or the inner function of a piped result panics, and the functions go while that panic
// unwinds. The functions of the spawned adapters go with the actor, and those of the registered ones
// also when the actor registers others for the same types.
//
// The deferred behavior that a handler returns goes while the panic of its own factory unwinds, and a
// child whose name is taken or illegal goes while the refusal of the spawn unwinds. Nobody else owns
// them, so one value is enough for a second panic. It stays inside, and the first panic fails the
// actor: a supervisor restarts it, or it stops. An actor that catches the refusals goes on.
//
// Tests in child processes cover the values that no running behavior owns: a behavior whose last
// handle goes, an unused interception, an unused pool, and the state of a durable queue.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/adapter/ActorAdapter.scala:168-185, actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/adapter/ActorAdapter.scala:303-339, actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/adapter/ActorAdapter.scala:344-366, actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/adapter/GuardianStartupBehavior.scala:24-55, persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/internal/StashManagement.scala:77-105, actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/Supervision.scala:335-355, actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/InterceptorImpl.scala:51-54, actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/ActorContextImpl.scala:230-234, actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/ActorContextImpl.scala:281-283, actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/ActorContextImpl.scala:316-333, actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/adapter/ActorContextAdapter.scala:142-148, actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/adapter/ActorAdapter.scala:202-222, actor/src/main/scala/org/apache/pekko/actor/dungeon/Children.scala:115-120, actor/src/main/scala/org/apache/pekko/actor/dungeon/FaultHandling.scala:247-276, actor-typed/src/main/scala/org/apache/pekko/actor/typed/Behavior.scala:208-221, actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/adapter/ActorRefFactoryAdapter.scala:58-70, actor/src/main/scala/org/apache/pekko/actor/dungeon/Children.scala:269-277, actor/src/main/scala/org/apache/pekko/actor/dungeon/ChildrenContainer.scala:142-146
// spec: actor-typed-tests/src/test/scala/org/apache/pekko/actor/typed/scaladsl/StopSpec.scala:43-74, actor-typed-tests/src/test/scala/org/apache/pekko/actor/typed/scaladsl/MessageAdapterSpec.scala:119-166, actor-typed-tests/src/test/scala/org/apache/pekko/actor/typed/DeferredSpec.scala:63-82
// Differences: a value may fail as it is dropped, which the garbage collector never does.
module typed_behavior_drop_rules {
  // fraktor-added: where a behavior keeps its values. The seven from `LoadedMessages` to `LoadedWork` are places of reliable delivery, those from `LateAnswer` to `RegisteredAdapters` hold functions that adapt a message, and the last two are behaviors that never run.
  type Surface =
    | Handlers
    | MutableState
    | Interceptor
    | StopCallback
    | WaitingMessages
    | PoolFunctions
    | LoadedMessages
    | UnconfirmedMessages
    | StashedDeliveries
    | WorkerMessages
    | WaitingWork
    | StoringWork
    | LoadedWork
    | StartingGuardian
    | WaitingUnstash
    | LateAnswer
    | RefusedRequest
    | PipedResult
    | AdaptedMessage
    | SpawnedAdapters
    | RegisteredAdapters
    | ReturnedFactory
    | RefusedChildren

  // fraktor-added: how the behavior goes. `Restart` comes from the parent, `SupervisedRestart` from the supervisor of the behavior, and `Replace` from the behavior itself. `Fail` is a stop, because the user's code panics while the values wait.
  type Ending = Stop | Restart | SupervisedRestart | Replace | Fail

  // fraktor-added: a behavior, and the way it goes.
  type Case = { surface: Surface, ending: Ending }

  // fraktor-added: what the end of a behavior shows outside.
  type Contract = {
    gone: Case,
    hasEnded: bool,
    dropped: int,
    errors: int,
    callbackRan: bool,
    parentTold: bool,
    watcherTold: bool,
    nextRuns: bool,
    othersRun: bool,
  }

  // fraktor-added: the places of reliable delivery.
  pure val DELIVERIES: Set[Surface] =
    Set(LoadedMessages, UnconfirmedMessages, StashedDeliveries, WorkerMessages, WaitingWork, StoringWork, LoadedWork)

  // fraktor-added: the places of a function that adapts a message, with the message if there is one.
  pure val ADAPTATIONS: Set[Surface] =
    Set(LateAnswer, RefusedRequest, PipedResult, AdaptedMessage, SpawnedAdapters, RegisteredAdapters)

  // fraktor-added: the behaviors that never run, because their own factory panics or their spawn is refused.
  pure val NEVER_RUN: Set[Surface] = Set(ReturnedFactory, RefusedChildren)

  // fraktor-added: the places that keep the panics inside. The values of a behavior that never runs go while another panic unwinds.
  pure val SILENT: Set[Surface] =
    DELIVERIES.union(ADAPTATIONS).union(NEVER_RUN).union(Set(StartingGuardian, WaitingUnstash))

  // fraktor-added: the ways that end the actor.
  pure val STOPS: Set[Ending] = Set(Stop, Fail)

  // fraktor-added: at least two values each, because a second panic during an unwind ends the process. A returned factory owns one, because the panic of its own is the first.
  pure def valuesIn(surface: Surface): int =
    if (surface == StartingGuardian) 5
    else if (surface == ReturnedFactory) 1
    else if (Set(WorkerMessages, WaitingUnstash).contains(surface)) 4
    else if (Set(MutableState, Interceptor, WaitingMessages, UnconfirmedMessages, StashedDeliveries).contains(surface)) 3
    else if (Set(LateAnswer, PipedResult).contains(surface)) 3
    else 2

  // fraktor-added: the interceptor stays around the next behavior, and a function that panics as it adapts a result has taken that result.
  pure val KEEP_ONE: Set[Case] =
    Set({ surface: Interceptor, ending: Replace }, { surface: PipedResult, ending: Fail })

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/InterceptorImpl.scala:87-120
  pure def valuesThatGo(gone: Case): int =
    if (KEEP_ONE.contains(gone)) valuesIn(gone.surface) - 1 else valuesIn(gone.surface)

  // fraktor-added: the message that a consumer controller has in flight is in no buffer.
  pure def panicsToPublish(gone: Case): int =
    if (gone.surface == StashedDeliveries) 1
    else if (SILENT.contains(gone.surface)) 0
    else valuesThatGo(gone)

  // fraktor-added: an ended behavior keeps nothing, and no value goes twice.
  pure def nothingStaysBehind(c: Contract): bool = c.dropped == (if (c.hasEnded) valuesThatGo(c.gone) else 0)

  // fraktor-added: each panic is told once, except those of a silent place.
  pure def everyPanicIsPublished(c: Contract): bool = c.errors == (if (c.hasEnded) panicsToPublish(c.gone) else 0)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/adapter/ActorAdapter.scala:344-366
  pure def callbackRunsAtItsStop(c: Contract): bool =
    c.callbackRan == (c.hasEnded and c.gone.surface == StopCallback)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/FaultHandling.scala:258-266
  pure def stopIsTold(c: Contract): bool = and {
    c.parentTold == (c.hasEnded and STOPS.contains(c.gone.ending)),
    c.watcherTold == c.parentTold,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/adapter/ActorAdapter.scala:168-185
  pure def nextBehaviorRuns(c: Contract): bool = c.nextRuns == (c.hasEnded and not(STOPS.contains(c.gone.ending)))

  // fraktor-added: the end of one behavior never ends the process.
  pure def systemGoesOn(c: Contract): bool = c.othersRun

  // fraktor-added: all six rules together.
  pure def contractHolds(c: Contract): bool = and {
    nothingStaysBehind(c),
    everyPanicIsPublished(c),
    callbackRunsAtItsStop(c),
    stopIsTold(c),
    nextBehaviorRuns(c),
    systemGoesOn(c),
  }
}

module typed_behavior_drop_boundary {
  import typed_behavior_drop_rules.*

  // fraktor-added: the behaviors that can go in every way.
  pure val FREE: Set[Surface] = Set(Handlers, MutableState, Interceptor)

  // fraktor-added: every behavior with every way that it can go. A router and a controller take no message that ends them, so the parent does.
  pure val CASES: Set[Case] =
    tuples(FREE, Set(Stop, Restart, SupervisedRestart, Replace))
      .union(tuples(Set(WaitingMessages, PoolFunctions), Set(Stop, Restart)))
      .union(tuples(DELIVERIES.union(Set(StopCallback)), Set(Stop)))
      .union(tuples(Set(StartingGuardian, WaitingUnstash), STOPS))
      .union(tuples(Set(WaitingUnstash), Set(Restart)))
      .union(tuples(ADAPTATIONS.exclude(Set(RefusedRequest)), Set(Stop)))
      .union(tuples(Set(RefusedRequest, PipedResult), Set(Fail)))
      .union(tuples(Set(RegisteredAdapters), Set(Restart, Replace)))
      .union(tuples(Set(ReturnedFactory), Set(SupervisedRestart, Fail)))
      .union(tuples(Set(RefusedChildren), Set(Replace, Fail)))
      .map(((surface, ending)) => { surface: surface, ending: ending })

  // fraktor-added: the behaviors that publish more than one panic.
  pure val LOUD: Set[Case] = CASES.filter(c => panicsToPublish(c) > 1)

  // fraktor-added: the behaviors with a value behind the first one.
  pure val SEVERAL: Set[Case] = CASES.filter(c => valuesThatGo(c) > 1)

  // fraktor-added: the only behavior with a callback.
  pure val WITH_CALLBACK: Set[Case] = CASES.filter(c => c.surface == StopCallback)

  // fraktor-added: a behavior inside an interceptor that returns another one.
  pure val INSIDE_INTERCEPTOR: Set[Case] = Set({ surface: Interceptor, ending: Replace })

  // fraktor-added: the behaviors in a place that keeps the panics inside.
  pure val QUIET: Set[Case] = CASES.filter(c => SILENT.contains(c.surface))

  // fraktor-added: a guardian whose system is starting.
  pure val GUARDIANS: Set[Case] = CASES.filter(c => c.surface == StartingGuardian)

  // fraktor-added: an actor whose effector has put off two unstashes.
  pure val EFFECTORS: Set[Case] = CASES.filter(c => c.surface == WaitingUnstash)

  // fraktor-added: an actor that ends in front of the answer of an ask.
  pure val ANSWERS: Set[Case] = CASES.filter(c => c.surface == LateAnswer)

  // fraktor-added: an actor whose ask cannot make its request.
  pure val REFUSALS: Set[Case] = CASES.filter(c => c.surface == RefusedRequest)

  // fraktor-added: an actor with a piped result that no function adapts to the end.
  pure val RESULTS: Set[Case] = CASES.filter(c => c.surface == PipedResult)

  // fraktor-added: an actor that ends in front of a message for its spawned adapter.
  pure val ADAPTED: Set[Case] = CASES.filter(c => c.surface == AdaptedMessage)

  // fraktor-added: an actor with two spawned adapters.
  pure val SPAWNED: Set[Case] = CASES.filter(c => c.surface == SpawnedAdapters)

  // fraktor-added: an actor that registers its message adapters again.
  pure val REPLACED: Set[Case] = Set({ surface: RegisteredAdapters, ending: Replace })

  // fraktor-added: an actor that returns a deferred behavior whose factory panics.
  pure val FACTORIES: Set[Case] = CASES.filter(c => c.surface == ReturnedFactory)

  // fraktor-added: an actor that spawns one child under a taken name and one under an illegal name.
  pure val CHILDREN: Set[Case] = CASES.filter(c => c.surface == RefusedChildren)

  // fraktor-added: a message, an answer or a result that waits for its adaptation behind a stop.
  pure val LETTERS: Set[Case] = Set(LateAnswer, PipedResult, AdaptedMessage).map(s => { surface: s, ending: Stop })

  // fraktor-added: how far the behavior is.
  type Progress = Unstarted | Running | Ended

  // fraktor-added: the behavior, and what the system has shown of its end.
  type State = {
    progress: Progress,
    surface: Surface,
    ending: Ending,
    dropped: int,
    errors: int,
    callbackRan: bool,
    parentTold: bool,
    watcherTold: bool,
    nextRuns: bool,
    othersRun: bool,
  }

  // fraktor-added: the single state variable.
  var state: State

  // fraktor-added: no actor yet.
  pure val initial: State = {
    progress: Unstarted,
    surface: Handlers,
    ending: Stop,
    dropped: 0,
    errors: 0,
    callbackRan: false,
    parentTold: false,
    watcherTold: false,
    nextRuns: false,
    othersRun: true,
  }

  // fraktor-added: the behavior of the state, and the way it goes.
  pure def caseOf(s: State): Case = { surface: s.surface, ending: s.ending }

  // fraktor-added: projects the state into the boundary contract.
  pure def view(s: State): Contract = {
    gone: caseOf(s),
    hasEnded: s.progress == Ended,
    dropped: s.dropped,
    errors: s.errors,
    callbackRan: s.callbackRan,
    parentTold: s.parentTold,
    watcherTold: s.watcherTold,
    nextRuns: s.nextRuns,
    othersRun: s.othersRun,
  }

  // fraktor-added: drops each value of the behavior by itself, and publishes the panics that no buffer keeps.
  pure def released(s: State): State = {
    ...s,
    dropped: valuesThatGo(caseOf(s)),
    errors: panicsToPublish(caseOf(s)),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/adapter/ActorAdapter.scala:344-366
  pure def signalDone(s: State): State = { ...s, callbackRan: s.surface == StopCallback }

  // fraktor-added: everybody who has to hear of a stop does, or the next behavior runs.
  pure def finished(s: State): State = {
    ...s,
    progress: Ended,
    parentTold: STOPS.contains(s.ending),
    watcherTold: STOPS.contains(s.ending),
    nextRuns: not(STOPS.contains(s.ending)),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/adapter/ActorAdapter.scala:303-339
  pure def ended(s: State): State = finished(released(signalDone(s)))

  // fraktor-added: the values go together, and the second panic ends the process. The first value of a behavior that never runs is already the second panic.
  pure def aborted(s: State): State = {
    ...signalDone(s),
    progress: Ended,
    dropped: if (NEVER_RUN.contains(s.surface)) 1 else 2,
    othersRun: false,
  }

  // fraktor-added: no actor yet.
  action init: bool = state' = initial

  // fraktor-added: starts an actor with one of the behaviors in `cases`.
  action startWith(cases: Set[Case]): bool = {
    nondet chosen = cases.oneOf()
    all {
      state.progress == Unstarted,
      state' = { ...initial, progress: Running, surface: chosen.surface, ending: chosen.ending },
    }
  }

  // fraktor-added: starts an actor with any behavior.
  action start: bool = startWith(CASES)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/adapter/ActorAdapter.scala:168-185
  action end: bool = all {
    state.progress == Running,
    state' = ended(state),
  }

  // fraktor-added: stutters behind the end.
  action rest: bool = all {
    state.progress == Ended,
    state' = state,
  }

  // fraktor-added: next-state relation of the model.
  action step: bool = any { start, end, rest }

  // fraktor-added: negative control, the values go together, and the second panic ends the process (#3915).
  action mutantSecondPanicAborts: bool = all {
    state.progress == Running,
    state' = aborted(state),
  }

  // fraktor-added: negative control, one run of the catcher drops all values and tells of one panic.
  action mutantOneErrorForAll: bool = all {
    state.progress == Running,
    LOUD.contains(caseOf(state)),
    state' = { ...ended(state), errors: 1 },
  }

  // fraktor-added: negative control, the values behind the first panic stay.
  action mutantPanicLeavesRest: bool = all {
    state.progress == Running,
    SEVERAL.contains(caseOf(state)),
    state' = { ...ended(state), dropped: 1 },
  }

  // fraktor-added: negative control, a panic escapes, so nobody hears of a stop and no other behavior runs.
  action mutantPanicEscapes: bool = all {
    state.progress == Running,
    state' = { ...ended(state), parentTold: false, watcherTold: false, nextRuns: false },
  }

  // fraktor-added: negative control, the last behavior goes in front of the callback, and its panic takes the place of that.
  action mutantPanicSkipsCallback: bool = all {
    state.progress == Running,
    state.surface == StopCallback,
    state' = { ...ended(state), callbackRan: false },
  }

  // fraktor-added: negative control, the interceptor goes with the behavior that was inside it.
  action mutantInterceptorGoesEarly: bool = all {
    state.progress == Running,
    INSIDE_INTERCEPTOR.contains(caseOf(state)),
    state' = { ...ended(state), dropped: valuesIn(Interceptor), errors: valuesIn(Interceptor) },
  }

  // fraktor-added: negative control, a place that keeps the panics inside tells of each one.
  action mutantBufferTellsOfPanics: bool = all {
    state.progress == Running,
    SILENT.contains(state.surface),
    state' = { ...ended(state), errors: valuesThatGo(caseOf(state)) },
  }

  // fraktor-added: negative control, the two messages that a starting guardian holds back never go.
  action mutantGuardianKeepsEarlyMessages: bool = all {
    state.progress == Running,
    state.surface == StartingGuardian,
    state' = { ...ended(state), dropped: valuesIn(StartingGuardian) - 2 },
  }

  // fraktor-added: negative control, the function of the second unstash stays behind the panic of the first one.
  action mutantUnstashKeepsItsFunction: bool = all {
    state.progress == Running,
    state.surface == WaitingUnstash,
    state' = { ...ended(state), dropped: valuesIn(WaitingUnstash) - 1 },
  }

  // fraktor-added: negative control, an answer behind a stop, the function that maps it and the one around that go together.
  action mutantAnswerTakesItsMapper: bool = all {
    state.progress == Running,
    state.surface == LateAnswer,
    state' = aborted(state),
  }

  // fraktor-added: negative control, both functions of an ask go together when its request cannot be made.
  action mutantRefusalTakesItsMapper: bool = all {
    state.progress == Running,
    state.surface == RefusedRequest,
    state' = aborted(state),
  }

  // fraktor-added: negative control, a piped result and its functions go together. With `Fail` the first panic is that of the function that adapts it.
  action mutantResultTakesItsMapper: bool = all {
    state.progress == Running,
    state.surface == PipedResult,
    state' = { ...aborted(state), dropped: if (state.ending == Fail) 1 else 2 },
  }

  // fraktor-added: negative control, a message for a spawned adapter and the function of that adapter go together.
  action mutantMessageTakesItsAdapter: bool = all {
    state.progress == Running,
    state.surface == AdaptedMessage,
    state' = aborted(state),
  }

  // fraktor-added: negative control, the panic of a replaced function leaves the registration, and takes the function of the next adapter along.
  action mutantReplacedAdapterTakesTheNext: bool = all {
    state.progress == Running,
    REPLACED.contains(caseOf(state)),
    state' = aborted(state),
  }

  // fraktor-added: negative control, the panic of the function of a spawned adapter leaves the end of its actor, which ends the system.
  action mutantSpawnedAdapterEndsTheSystem: bool = all {
    state.progress == Running,
    state.surface == SpawnedAdapters,
    state' = { ...ended(state), othersRun: false },
  }

  // fraktor-added: negative control, the panic of a message that nobody adapts leaves its envelope, which ends the system.
  action mutantDeadLetterEndsTheSystem: bool = all {
    state.progress == Running,
    LETTERS.contains(caseOf(state)),
    state' = { ...ended(state), othersRun: false },
  }

  // fraktor-added: negative control, a behavior goes with the panic of its own factory (#4214).
  action mutantFactoryTakesItsBehavior: bool = all {
    state.progress == Running,
    state.surface == ReturnedFactory,
    state' = aborted(state),
  }

  // fraktor-added: negative control, a child goes with the refusal of its name (#4214).
  action mutantRefusalTakesTheChild: bool = all {
    state.progress == Running,
    state.surface == RefusedChildren,
    state' = aborted(state),
  }

  // fraktor-added: the walk that takes `mutantSecondPanicAborts`.
  action mutantStepSecondPanicAborts: bool = any { start, mutantSecondPanicAborts }

  // fraktor-added: the walk that takes `mutantOneErrorForAll`.
  action mutantStepOneErrorForAll: bool = any { startWith(LOUD), mutantOneErrorForAll }

  // fraktor-added: the walk that takes `mutantPanicLeavesRest`.
  action mutantStepPanicLeavesRest: bool = any { startWith(SEVERAL), mutantPanicLeavesRest }

  // fraktor-added: the walk that takes `mutantPanicEscapes`.
  action mutantStepPanicEscapes: bool = any { start, mutantPanicEscapes }

  // fraktor-added: the walk that takes `mutantPanicSkipsCallback`.
  action mutantStepPanicSkipsCallback: bool = any { startWith(WITH_CALLBACK), mutantPanicSkipsCallback }

  // fraktor-added: the walk that takes `mutantInterceptorGoesEarly`.
  action mutantStepInterceptorGoesEarly: bool = any { startWith(INSIDE_INTERCEPTOR), mutantInterceptorGoesEarly }

  // fraktor-added: the walk that takes `mutantBufferTellsOfPanics`.
  action mutantStepBufferTellsOfPanics: bool = any { startWith(QUIET), mutantBufferTellsOfPanics }

  // fraktor-added: the walk that takes `mutantGuardianKeepsEarlyMessages`.
  action mutantStepGuardianKeepsEarlyMessages: bool = any { startWith(GUARDIANS), mutantGuardianKeepsEarlyMessages }

  // fraktor-added: the walk that takes `mutantUnstashKeepsItsFunction`.
  action mutantStepUnstashKeepsItsFunction: bool = any { startWith(EFFECTORS), mutantUnstashKeepsItsFunction }

  // fraktor-added: the walk that takes `mutantAnswerTakesItsMapper`.
  action mutantStepAnswerTakesItsMapper: bool = any { startWith(ANSWERS), mutantAnswerTakesItsMapper }

  // fraktor-added: the walk that takes `mutantRefusalTakesItsMapper`.
  action mutantStepRefusalTakesItsMapper: bool = any { startWith(REFUSALS), mutantRefusalTakesItsMapper }

  // fraktor-added: the walk that takes `mutantResultTakesItsMapper`.
  action mutantStepResultTakesItsMapper: bool = any { startWith(RESULTS), mutantResultTakesItsMapper }

  // fraktor-added: the walk that takes `mutantMessageTakesItsAdapter`.
  action mutantStepMessageTakesItsAdapter: bool = any { startWith(ADAPTED), mutantMessageTakesItsAdapter }

  // fraktor-added: the walk that takes `mutantReplacedAdapterTakesTheNext`.
  action mutantStepReplacedAdapterTakesTheNext: bool = any { startWith(REPLACED), mutantReplacedAdapterTakesTheNext }

  // fraktor-added: the walk that takes `mutantSpawnedAdapterEndsTheSystem`.
  action mutantStepSpawnedAdapterEndsTheSystem: bool = any { startWith(SPAWNED), mutantSpawnedAdapterEndsTheSystem }

  // fraktor-added: the walk that takes `mutantDeadLetterEndsTheSystem`.
  action mutantStepDeadLetterEndsTheSystem: bool = any { startWith(LETTERS), mutantDeadLetterEndsTheSystem }

  // fraktor-added: the walk that takes `mutantFactoryTakesItsBehavior`.
  action mutantStepFactoryTakesItsBehavior: bool = any { startWith(FACTORIES), mutantFactoryTakesItsBehavior }

  // fraktor-added: the walk that takes `mutantRefusalTakesTheChild`.
  action mutantStepRefusalTakesTheChild: bool = any { startWith(CHILDREN), mutantRefusalTakesTheChild }

  // fraktor-added: all rules of the contract hold in every reachable state.
  val contractKept: bool = contractHolds(view(state))

  // fraktor-added: invariant checked by `quint verify`.
  val invariant: bool = and {
    contractKept,
    CASES.contains(caseOf(state)),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/FaultHandling.scala:247-276
  run stopDropsEachValueByItselfTest = init
    .then(startWith(Set({ surface: Handlers, ending: Stop })))
    .then(end)
    .expect(state.dropped == 2 and state.errors == 2 and invariant)
    .expect(state.parentTold and state.watcherTold and state.othersRun)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/adapter/ActorAdapter.scala:303-339
  run restartDropsEachValueByItselfTest = init
    .then(startWith(Set({ surface: MutableState, ending: Restart })))
    .then(end)
    .expect(state.dropped == 3 and state.errors == 3 and invariant)
    .expect(state.nextRuns and not(state.parentTold))

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/Supervision.scala:335-355
  run supervisedRestartDropsEachValueByItselfTest = init
    .then(startWith(Set({ surface: Interceptor, ending: SupervisedRestart })))
    .then(end)
    .expect(state.dropped == 3 and state.errors == 3 and state.nextRuns and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/InterceptorImpl.scala:87-120
  run replacementKeepsTheInterceptorTest = init
    .then(startWith(Set({ surface: Interceptor, ending: Replace })))
    .then(end)
    .expect(state.dropped == 2 and state.errors == 2 and state.nextRuns and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed-tests/src/test/scala/org/apache/pekko/actor/typed/scaladsl/StopSpec.scala:43-74
  run stopRunsItsCallbackTest = init
    .then(startWith(Set({ surface: StopCallback, ending: Stop })))
    .then(end)
    .expect(state.callbackRan and state.dropped == 2 and state.errors == 2 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/routing/GroupRouterImpl.scala:66-97
  run routerDropsEachWaitingMessageByItselfTest = init
    .then(startWith(Set({ surface: WaitingMessages, ending: Restart })))
    .then(end)
    .expect(state.dropped == 3 and state.errors == 3 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/delivery/internal/ProducerControllerImpl.scala:130-137
  run controllerDropsEachMessageByItselfTest = init
    .then(startWith(Set({ surface: UnconfirmedMessages, ending: Stop })))
    .then(end)
    .expect(state.dropped == 3 and state.errors == 0 and state.parentTold and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/delivery/internal/ConsumerControllerImpl.scala:94-153
  run messageInFlightIsInNoBufferTest = init
    .then(startWith(Set({ surface: StashedDeliveries, ending: Stop })))
    .then(end)
    .expect(state.dropped == 3 and state.errors == 1 and state.parentTold and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/adapter/GuardianStartupBehavior.scala:24-55
  run failedStartDropsTheEarlyMessagesTest = init
    .then(startWith(Set({ surface: StartingGuardian, ending: Stop })))
    .then(end)
    .expect(state.dropped == 5 and state.errors == 0 and state.parentTold and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/adapter/GuardianStartupBehavior.scala:37-46
  run guardianThatPanicsDropsTheEarlyMessagesTest = init
    .then(startWith(Set({ surface: StartingGuardian, ending: Fail })))
    .then(end)
    .expect(state.dropped == 5 and state.watcherTold and state.othersRun and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/internal/StashManagement.scala:77-105
  run restartDropsEachWaitingUnstashTest = init
    .then(startWith(Set({ surface: WaitingUnstash, ending: Restart })))
    .then(end)
    .expect(state.dropped == 4 and state.errors == 0 and state.nextRuns and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/internal/StashManagement.scala:77-105
  run turnThatPanicsDropsEachWaitingUnstashTest = init
    .then(startWith(Set({ surface: WaitingUnstash, ending: Fail })))
    .then(end)
    .expect(state.dropped == 4 and state.parentTold and state.othersRun and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/ActorContextImpl.scala:230-234
  run stopDropsALateAnswerApartFromItsMapperTest = init
    .then(startWith(Set({ surface: LateAnswer, ending: Stop })))
    .then(end)
    .expect(state.dropped == 3 and state.errors == 0 and state.parentTold and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/scaladsl/AskPattern.scala:178-183
  run requestThatCannotBeMadeDropsEachMapperByItselfTest = init
    .then(startWith(Set({ surface: RefusedRequest, ending: Fail })))
    .then(end)
    .expect(state.dropped == 2 and state.watcherTold and state.othersRun and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/ActorContextImpl.scala:281-283
  run stopDropsAPipedResultApartFromItsMapperTest = init
    .then(startWith(Set({ surface: PipedResult, ending: Stop })))
    .then(end)
    .expect(state.dropped == 3 and state.errors == 0 and state.parentTold and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/adapter/ActorAdapter.scala:202-222
  run mapperThatPanicsDropsEachFunctionAroundItTest = init
    .then(startWith(Set({ surface: PipedResult, ending: Fail })))
    .then(end)
    .expect(state.dropped == 2 and state.parentTold and state.othersRun and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/adapter/ActorContextAdapter.scala:142-148
  run stopDropsAMessageApartFromItsAdapterTest = init
    .then(startWith(Set({ surface: AdaptedMessage, ending: Stop })))
    .then(end)
    .expect(state.dropped == 2 and state.errors == 0 and state.parentTold and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/Children.scala:115-120
  run stopDropsEachSpawnedAdapterByItselfTest = init
    .then(startWith(Set({ surface: SpawnedAdapters, ending: Stop })))
    .then(end)
    .expect(state.dropped == 2 and state.errors == 0 and state.parentTold and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/ActorContextImpl.scala:316-333
  run replacedAdaptersFailNobodyTest = init
    .then(startWith(Set({ surface: RegisteredAdapters, ending: Replace })))
    .then(end)
    .expect(state.dropped == 2 and state.errors == 0 and state.nextRuns and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/Behavior.scala:208-221
  run factoryThatPanicsFailsItsActorTest = init
    .then(startWith(Set({ surface: ReturnedFactory, ending: Fail })))
    .then(end)
    .expect(state.dropped == 1 and state.errors == 0 and state.parentTold and state.othersRun and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/Supervision.scala:335-355
  run supervisorRestartsBehindAFactoryThatPanicsTest = init
    .then(startWith(Set({ surface: ReturnedFactory, ending: SupervisedRestart })))
    .then(end)
    .expect(state.dropped == 1 and state.nextRuns and not(state.parentTold) and state.othersRun and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/Children.scala:269-277
  run refusedChildFailsItsParentTest = init
    .then(startWith(Set({ surface: RefusedChildren, ending: Fail })))
    .then(end)
    .expect(state.dropped == 2 and state.errors == 0 and state.watcherTold and state.othersRun and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-testkit-typed/src/main/scala/org/apache/pekko/actor/testkit/typed/internal/TestKitUtils.scala:62-70
  run parentThatCatchesARefusalGoesOnTest = init
    .then(startWith(Set({ surface: RefusedChildren, ending: Replace })))
    .then(end)
    .expect(state.dropped == 2 and state.errors == 0 and state.nextRuns and state.othersRun and invariant)

  // fraktor-added: negative control breaks `stopIsTold` and `systemGoesOn`.
  run mutantSecondPanicAbortsTest = init
    .then(startWith(Set({ surface: Handlers, ending: Stop })))
    .then(mutantSecondPanicAborts)
    .expect(not(stopIsTold(view(state))) and not(systemGoesOn(view(state))) and not(invariant))

  // fraktor-added: negative control breaks `everyPanicIsPublished`.
  run mutantOneErrorForAllTest = init
    .then(startWith(LOUD))
    .then(mutantOneErrorForAll)
    .expect(not(everyPanicIsPublished(view(state))) and not(invariant))

  // fraktor-added: negative control breaks `nothingStaysBehind`.
  run mutantPanicLeavesRestTest = init
    .then(startWith(SEVERAL))
    .then(mutantPanicLeavesRest)
    .expect(not(nothingStaysBehind(view(state))) and not(invariant))

  // fraktor-added: negative control breaks `nextBehaviorRuns`.
  run mutantPanicEscapesTest = init
    .then(startWith(Set({ surface: Handlers, ending: Replace })))
    .then(mutantPanicEscapes)
    .expect(not(nextBehaviorRuns(view(state))) and not(invariant))

  // fraktor-added: negative control breaks `callbackRunsAtItsStop`.
  run mutantPanicSkipsCallbackTest = init
    .then(startWith(WITH_CALLBACK))
    .then(mutantPanicSkipsCallback)
    .expect(not(callbackRunsAtItsStop(view(state))) and not(invariant))

  // fraktor-added: negative control breaks `nothingStaysBehind`.
  run mutantInterceptorGoesEarlyTest = init
    .then(startWith(INSIDE_INTERCEPTOR))
    .then(mutantInterceptorGoesEarly)
    .expect(not(nothingStaysBehind(view(state))) and not(invariant))

  // fraktor-added: negative control breaks `everyPanicIsPublished`.
  run mutantBufferTellsOfPanicsTest = init
    .then(startWith(QUIET))
    .then(mutantBufferTellsOfPanics)
    .expect(not(everyPanicIsPublished(view(state))) and not(invariant))

  // fraktor-added: negative control breaks `nothingStaysBehind`.
  run mutantGuardianKeepsEarlyMessagesTest = init
    .then(startWith(GUARDIANS))
    .then(mutantGuardianKeepsEarlyMessages)
    .expect(not(nothingStaysBehind(view(state))) and not(invariant))

  // fraktor-added: negative control breaks `nothingStaysBehind`.
  run mutantUnstashKeepsItsFunctionTest = init
    .then(startWith(EFFECTORS))
    .then(mutantUnstashKeepsItsFunction)
    .expect(not(nothingStaysBehind(view(state))) and not(invariant))

  // fraktor-added: negative control breaks `systemGoesOn`, and the notices or the next behavior.
  run mutantAnswerTakesItsMapperTest = init
    .then(startWith(ANSWERS))
    .then(mutantAnswerTakesItsMapper)
    .expect(not(systemGoesOn(view(state))) and not(stopIsTold(view(state)) and nextBehaviorRuns(view(state))))
    .expect(not(invariant))

  // fraktor-added: negative control breaks `systemGoesOn`, and the notices or the next behavior.
  run mutantRefusalTakesItsMapperTest = init
    .then(startWith(REFUSALS))
    .then(mutantRefusalTakesItsMapper)
    .expect(not(systemGoesOn(view(state))) and not(stopIsTold(view(state)) and nextBehaviorRuns(view(state))))
    .expect(not(invariant))

  // fraktor-added: negative control breaks `systemGoesOn`, and the notices or the next behavior.
  run mutantResultTakesItsMapperTest = init
    .then(startWith(RESULTS))
    .then(mutantResultTakesItsMapper)
    .expect(not(systemGoesOn(view(state))) and not(stopIsTold(view(state)) and nextBehaviorRuns(view(state))))
    .expect(not(invariant))

  // fraktor-added: negative control breaks `systemGoesOn`, and the notices or the next behavior.
  run mutantMessageTakesItsAdapterTest = init
    .then(startWith(ADAPTED))
    .then(mutantMessageTakesItsAdapter)
    .expect(not(systemGoesOn(view(state))) and not(stopIsTold(view(state)) and nextBehaviorRuns(view(state))))
    .expect(not(invariant))

  // fraktor-added: negative control breaks `systemGoesOn`, and the notices or the next behavior.
  run mutantReplacedAdapterTakesTheNextTest = init
    .then(startWith(REPLACED))
    .then(mutantReplacedAdapterTakesTheNext)
    .expect(not(systemGoesOn(view(state))) and not(stopIsTold(view(state)) and nextBehaviorRuns(view(state))))
    .expect(not(invariant))

  // fraktor-added: negative control breaks `systemGoesOn` alone.
  run mutantSpawnedAdapterEndsTheSystemTest = init
    .then(startWith(SPAWNED))
    .then(mutantSpawnedAdapterEndsTheSystem)
    .expect(not(systemGoesOn(view(state))) and stopIsTold(view(state)) and nextBehaviorRuns(view(state)))
    .expect(not(invariant))

  // fraktor-added: negative control breaks `systemGoesOn` alone.
  run mutantDeadLetterEndsTheSystemTest = init
    .then(startWith(LETTERS))
    .then(mutantDeadLetterEndsTheSystem)
    .expect(not(systemGoesOn(view(state))) and stopIsTold(view(state)) and nextBehaviorRuns(view(state)))
    .expect(not(invariant))

  // fraktor-added: negative control breaks `systemGoesOn`, and the notices or the next behavior.
  run mutantFactoryTakesItsBehaviorTest = init
    .then(startWith(FACTORIES))
    .then(mutantFactoryTakesItsBehavior)
    .expect(not(systemGoesOn(view(state))) and not(stopIsTold(view(state)) and nextBehaviorRuns(view(state))))
    .expect(not(invariant))

  // fraktor-added: negative control breaks `systemGoesOn`, and the notices or the next behavior.
  run mutantRefusalTakesTheChildTest = init
    .then(startWith(CHILDREN))
    .then(mutantRefusalTakesTheChild)
    .expect(not(systemGoesOn(view(state))) and not(stopIsTold(view(state)) and nextBehaviorRuns(view(state))))
    .expect(not(invariant))
}
