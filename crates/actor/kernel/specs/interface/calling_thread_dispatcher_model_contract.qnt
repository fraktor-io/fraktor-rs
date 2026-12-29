// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// spec-version: 0.2.0
//
// The life of a calling-thread dispatcher, as `MessageDispatcherInterceptor` counts it.
//
// The dispatcher has no thread to end, and its `shutdown` does nothing. It still counts its
// actors and tasks, and shuts down one second after the last of them has left, as every
// `MessageDispatcher` does. A task and a message run before the call that hands them over
// returns, so no step starts while one runs. Once the system has closed its scheduler, the
// dispatcher shuts down as soon as a task has ended.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: testkit/src/main/scala/org/apache/pekko/testkit/CallingThreadDispatcher.scala:134-248, actor/src/main/scala/org/apache/pekko/dispatch/AbstractDispatcher.scala:196-305
// spec: actor-tests/src/test/scala/org/apache/pekko/actor/dispatch/ActorModelSpec.scala:127-174, actor-tests/src/test/scala/org/apache/pekko/actor/dispatch/ActorModelSpec.scala:284-330, actor-tests/src/test/scala/org/apache/pekko/testkit/CallingThreadDispatcherModelSpec.scala:52-64
// Differences: none.
module calling_thread_dispatcher_model_contract {
  // fraktor-added: bound of the actors that are there at one time.
  pure val MAX_ACTORS = 2

  // fraktor-added: bound of the actors, of the messages and of the tasks in one walk.
  pure val MAX_CALLS = 4

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/dispatch/AbstractDispatcher.scala:108-110
  type Schedule = Unscheduled | Scheduled | Rescheduled

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/actor/dispatch/ActorModelSpec.scala:113-129
  // fraktor-added: `tasks` counts the tasks that came back to their caller. `served` is whether an
  // actor or a task was there since the last shutdown.
  type State = {
    schedulerOpen: bool,
    actors: int,
    schedule: Schedule,
    served: bool,
    registers: int,
    unregisters: int,
    received: int,
    processed: int,
    tasks: int,
    stops: int,
  }

  // fraktor-added: the one state variable.
  var state: State

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/actor/dispatch/ActorModelSpec.scala:286
  pure val initial: State = {
    schedulerOpen: true,
    actors: 0,
    schedule: Unscheduled,
    served: false,
    registers: 0,
    unregisters: 0,
    received: 0,
    processed: 0,
    tasks: 0,
    stops: 0,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/actor/dispatch/ActorModelSpec.scala:170-173
  pure def stopped(s: State): State = { ...s, schedule: Unscheduled, served: false, stops: s.stops + 1 }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/dispatch/AbstractDispatcher.scala:226-260
  pure def afterLastLeft(s: State): State =
    if (s.actors > 0) s
    else if (not(s.schedulerOpen)) stopped(s)
    else if (s.schedule == Unscheduled) { ...s, schedule: Scheduled }
    else { ...s, schedule: Rescheduled }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/dispatch/AbstractDispatcher.scala:287-305
  pure def afterTimeout(s: State): State =
    if (s.schedule == Rescheduled) { ...s, schedule: Scheduled }
    else if (s.actors > 0) { ...s, schedule: Unscheduled }
    else stopped(s)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/dispatch/AbstractDispatcher.scala:208-218
  pure def afterTask(s: State): State = afterLastLeft({ ...s, served: true, tasks: s.tasks + 1 })

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/LightArrayRevolverScheduler.scala:188-210
  pure def closed(s: State): State =
    if (s.schedule == Unscheduled) { ...s, schedulerOpen: false }
    else stopped({ ...s, schedulerOpen: false })

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/actor/dispatch/ActorModelSpec.scala:286
  action init: bool = state' = initial

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f testkit/src/main/scala/org/apache/pekko/testkit/CallingThreadDispatcher.scala:183-191
  action attachActor: bool = all {
    state.schedulerOpen,
    state.actors < MAX_ACTORS,
    state.registers < MAX_CALLS,
    state' = { ...state, actors: state.actors + 1, served: true, registers: state.registers + 1 },
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f testkit/src/main/scala/org/apache/pekko/testkit/CallingThreadDispatcher.scala:231-246
  action tellActor: bool = all {
    state.actors > 0,
    state.received < MAX_CALLS,
    state' = { ...state, received: state.received + 1, processed: state.processed + 1 },
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/dispatch/AbstractDispatcher.scala:204-206
  action stopActor: bool = all {
    state.actors > 0,
    state' = afterLastLeft({ ...state, actors: state.actors - 1, unregisters: state.unregisters + 1 }),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f testkit/src/main/scala/org/apache/pekko/testkit/CallingThreadDispatcher.scala:248
  action runTask: bool = all { state.tasks < MAX_CALLS, state' = afterTask(state) }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/dispatch/AbstractDispatcher.scala:58-64
  action panicInTask: bool = all { state.tasks < MAX_CALLS, state' = afterTask(state) }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f testkit/src/main/scala/org/apache/pekko/testkit/CallingThreadDispatcher.scala:181
  action timeoutPasses: bool = all { state.schedule != Unscheduled, state' = afterTimeout(state) }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorSystem.scala:1093
  action terminateSystem: bool = all {
    state.schedulerOpen,
    state' = {
      val left = { ...state, actors: 0, unregisters: state.registers }
      closed(if (state.actors > 0) afterLastLeft(left) else left)
    },
  }

  // fraktor-added: next-state relation of the model.
  action step: bool = any { attachActor, tellActor, stopActor, runTask, panicInTask, timeoutPasses, terminateSystem }

  // fraktor-added: negative control, a dispatcher that runs tasks without counting them.
  action mutantTaskIsNoInhabitant: bool = all {
    state.tasks == 0,
    state.registers == 0,
    state.schedulerOpen,
    state' = { ...state, tasks: state.tasks + 1, served: true },
  }

  // fraktor-added: negative control, a timeout that nobody hears of.
  action mutantTimeoutTellsNobody: bool = all {
    state.schedule == Scheduled,
    state.actors == 0,
    state.stops == 0,
    state' = { ...state, schedule: Unscheduled },
  }

  // fraktor-added: negative control, a timeout that does not look for actors.
  action mutantTimeoutIgnoresActors: bool = all {
    state.schedule == Scheduled,
    state.actors > 0,
    state.stops == 0,
    state' = stopped(state),
  }

  // fraktor-added: negative control, a closed scheduler that drops the shutdown it holds.
  action mutantCloseDropsShutdown: bool = all {
    state.schedulerOpen,
    state.actors == 0,
    state.schedule != Unscheduled,
    state.stops == 0,
    state' = { ...state, schedulerOpen: false, schedule: Unscheduled },
  }

  // fraktor-added: negative control, a dispatcher that stays up after a task when nothing can be scheduled.
  action mutantTaskAfterCloseStays: bool = all {
    not(state.schedulerOpen),
    state.tasks == 0,
    state.registers == 0,
    state' = { ...state, tasks: state.tasks + 1, served: true },
  }

  // fraktor-added: the walks with one broken action each.
  action mutantStepTaskIsNoInhabitant: bool = any { step, mutantTaskIsNoInhabitant }

  // fraktor-added: the walks with one broken action each.
  action mutantStepTimeoutTellsNobody: bool = any { step, mutantTimeoutTellsNobody }

  // fraktor-added: the walks with one broken action each.
  action mutantStepTimeoutIgnoresActors: bool = any { step, mutantTimeoutIgnoresActors }

  // fraktor-added: the walks with one broken action each.
  action mutantStepCloseDropsShutdown: bool = any { step, mutantCloseDropsShutdown }

  // fraktor-added: the walks with one broken action each.
  action mutantStepTaskAfterCloseStays: bool = any { step, mutantTaskAfterCloseStays }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/actor/dispatch/ActorModelSpec.scala:154-162
  val actorsAreCounted: bool = state.registers - state.unregisters == state.actors

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/actor/dispatch/ActorModelSpec.scala:328-329
  val messagesRunOnTheirSender: bool = state.received == state.processed

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/dispatch/AbstractDispatcher.scala:293
  val noShutdownWithActors: bool = state.actors > 0 implies state.served

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/dispatch/AbstractDispatcher.scala:226-243
  val idleIsOnItsWayDown: bool = state.served and state.actors == 0 implies state.schedule != Unscheduled

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/dispatch/AbstractDispatcher.scala:252-258
  val closedSchedulesNothing: bool = not(state.schedulerOpen) implies state.schedule == Unscheduled and state.actors == 0

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/actor/dispatch/ActorModelSpec.scala:284-330
  val invariant: bool = and {
    actorsAreCounted,
    messagesRunOnTheirSender,
    noShutdownWithActors,
    idleIsOnItsWayDown,
    closedSchedulesNothing,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/actor/dispatch/ActorModelSpec.scala:284-310
  run ownLifeCycleTest = init
    .then(attachActor).then(stopActor).then(timeoutPasses)
    .expect(state.stops == 1 and state.registers == 1 and state.unregisters == 1 and invariant)
    .then(runTask).then(runTask).then(timeoutPasses).then(timeoutPasses).expect(state.stops == 2 and invariant)
    .then(attachActor).then(runTask).expect(state.stops == 2 and state.schedule == Unscheduled and invariant)
    .then(stopActor).then(timeoutPasses).expect(state.stops == 3 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/actor/dispatch/ActorModelSpec.scala:312-330
  run oneAtATimeTest = init
    .then(attachActor).then(tellActor).then(tellActor).then(tellActor).then(stopActor)
    .expect(state.received == 3 and state.processed == 3 and state.unregisters == 1 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/dispatch/AbstractDispatcher.scala:293
  run newActorBeforeTheTimeoutTest = init
    .then(attachActor).then(stopActor).then(attachActor).then(timeoutPasses)
    .expect(state.stops == 0 and state.schedule == Unscheduled and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/dispatch/AbstractDispatcher.scala:252-258
  run taskAfterTheEndTest = init
    .then(attachActor).then(terminateSystem).expect(state.stops == 1 and state.unregisters == 1 and invariant)
    .then(runTask).then(panicInTask).expect(state.stops == 3 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/dispatch/AbstractDispatcher.scala:297-299
  run closeOfARescheduledShutdownTest = init
    .then(runTask).then(runTask).expect(state.schedule == Rescheduled)
    .then(terminateSystem).expect(state.stops == 1 and invariant)

  // fraktor-added: the negative control breaks the invariant.
  run mutantTaskIsNoInhabitantTest = init.then(mutantTaskIsNoInhabitant).expect(not(idleIsOnItsWayDown))

  // fraktor-added: the negative control breaks the invariant.
  run mutantTimeoutTellsNobodyTest = init.then(runTask).then(mutantTimeoutTellsNobody).expect(not(idleIsOnItsWayDown))

  // fraktor-added: the negative control breaks the invariant.
  run mutantTimeoutIgnoresActorsTest = init
    .then(runTask).then(attachActor).then(mutantTimeoutIgnoresActors).expect(not(noShutdownWithActors))

  // fraktor-added: the negative control breaks the invariant.
  run mutantCloseDropsShutdownTest = init.then(runTask).then(mutantCloseDropsShutdown).expect(not(idleIsOnItsWayDown))

  // fraktor-added: the negative control breaks the invariant.
  run mutantTaskAfterCloseStaysTest = init
    .then(terminateSystem).then(mutantTaskAfterCloseStays).expect(not(idleIsOnItsWayDown))
}
