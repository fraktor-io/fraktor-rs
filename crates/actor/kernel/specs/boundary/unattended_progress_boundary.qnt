// SPDX-License-Identifier: Apache-2.0
// spec-kind: boundary
// spec-version: 0.2.0
//
// What a system does that nobody drives.
//
// Pekko hands each mailbox to the executor of its dispatcher, and one thread of the scheduler fires the
// timeouts. So whoever sends a message, asks, or ends the system only waits for the result. This model
// says the same of a system on a runtime with one worker that no caller polls, with one worker of its
// own, and with four. An action gives the system work, and a later one looks at what has come of it.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: actor/src/main/scala/org/apache/pekko/dispatch/Dispatcher.scala:80-98, actor/src/main/scala/org/apache/pekko/dispatch/Dispatcher.scala:146-166, actor/src/main/scala/org/apache/pekko/actor/LightArrayRevolverScheduler.scala:267-290, actor/src/main/scala/org/apache/pekko/actor/dungeon/ReceiveTimeout.scala:74-78, actor/src/main/scala/org/apache/pekko/pattern/AskSupport.scala:728-741, actor/src/main/scala/org/apache/pekko/actor/ActorSystem.scala:1120-1148, actor/src/main/scala/org/apache/pekko/actor/ActorSystem.scala:1335-1363
// spec: actor-tests/src/test/scala/org/apache/pekko/actor/ReceiveTimeoutSpec.scala:90-103, actor-tests/src/test/scala/org/apache/pekko/pattern/AskSpec.scala:94-101, actor-tests/src/test/scala/org/apache/pekko/actor/ActorSystemSpec.scala:215-251
// Differences: none.
module unattended_progress_rules {
  // fraktor-added: what the actors and the asks of a system do, each counted from its start.
  type Work = { started: int, handled: int, receiveTimeouts: int, askTimeouts: int }

  // fraktor-added: the work that a system was given, what was seen of it, and how the system ends.
  type Contract = {
    given: Work,
    seen: Work,
    waited: bool,
    ended: bool,
    completed: bool,
    stopped: int,
    registered: List[int],
    ran: List[int],
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/dispatch/Dispatcher.scala:146-154
  pure def nothingIsStranded(c: Contract): bool = c.waited implies c.seen == c.given

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorSystem.scala:1120-1135
  pure def endNeedsNoCaller(c: Contract): bool = c.ended implies c.completed

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorSystem.scala:1335-1363
  pure def callbacksRunBeforeTheEnd(c: Contract): bool = c.completed implies c.ran == c.registered

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorRefProvider.scala:455-491
  pure def actorsStopBeforeTheEnd(c: Contract): bool = c.completed implies c.stopped == c.given.started

  // fraktor-added: the promises together.
  pure def contractHolds(c: Contract): bool = and {
    nothingIsStranded(c),
    endNeedsNoCaller(c),
    callbacksRunBeforeTheEnd(c),
    actorsStopBeforeTheEnd(c),
  }
}

module unattended_progress_boundary {
  import unattended_progress_rules.*

  // fraktor-added: bound of the works that one system is given.
  pure val MAX_WORKS = 4

  // fraktor-added: nothing has happened.
  pure val NO_WORK: Work = { started: 0, handled: 0, receiveTimeouts: 0, askTimeouts: 0 }

  // fraktor-added: the runtime that runs the system. Nobody polls the one of `CurrentThread`.
  type Workers = CurrentThread | OneWorker | FourWorkers

  // fraktor-added: who ends the system.
  type Ender = Outside | InReceive

  // fraktor-added: where a system is on its way.
  type Phase = Unstarted | Running | Ending | Ended

  // fraktor-added: the work given and seen, and the end. `registered` has the last callback first.
  type State = {
    phase: Phase,
    works: int,
    waited: bool,
    given: Work,
    seen: Work,
    registered: List[int],
    ran: List[int],
    stopped: int,
    completed: bool,
  }

  // fraktor-added: the one state variable.
  var state: State

  // fraktor-added: no system yet.
  pure val initial: State = {
    phase: Unstarted,
    works: 0,
    waited: false,
    given: NO_WORK,
    seen: NO_WORK,
    registered: [],
    ran: [],
    stopped: 0,
    completed: false,
  }

  // fraktor-added: what the rules see of the state.
  pure def view(s: State): Contract = {
    given: s.given,
    seen: s.seen,
    waited: s.waited,
    ended: s.phase == Ended,
    completed: s.completed,
    stopped: s.stopped,
    registered: s.registered,
    ran: s.ran,
  }

  // fraktor-added: a running system takes one more work.
  pure def takesWork(s: State): bool = s.phase == Running and s.works < MAX_WORKS

  // fraktor-added: the system has `work` to do, and nobody has looked at it since.
  pure def gave(s: State, work: Work): State = { ...s, works: s.works + 1, waited: false, given: work }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/dispatch/Dispatcher.scala:146-154
  pure def allSeen(s: State): State = { ...s, waited: true, seen: s.given }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorSystem.scala:1335-1363
  pure def ended(s: State): State =
    { ...allSeen(s), phase: Ended, ran: s.registered, stopped: s.given.started, completed: true }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/actor/ActorSystemSpec.scala:216-219
  action init: bool = state' = initial

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorSystem.scala:277-284
  action startOn(workers: Workers): bool = all {
    state.phase == Unstarted,
    state' = { ...state, phase: Running, given: { ...NO_WORK, started: 1 } },
  }

  // fraktor-added: a message that goes through `hops` more actors, each one a new child of the last.
  action tellThrough(hops: int): bool = all {
    takesWork(state),
    state' = gave(state, {
      ...state.given,
      started: state.given.started + hops,
      handled: state.given.handled + 1 + hops,
    }),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/actor/ReceiveTimeoutSpec.scala:93-99
  action armReceiveTimeout: bool = all {
    takesWork(state),
    state' = gave(state, {
      ...state.given,
      started: state.given.started + 1,
      receiveTimeouts: state.given.receiveTimeouts + 1,
    }),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/pattern/AskSpec.scala:96-97
  action askSilentActor: bool = all {
    takesWork(state),
    state' = gave(state, {
      ...state.given,
      handled: state.given.handled + 1,
      askTimeouts: state.given.askTimeouts + 1,
    }),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/actor/ActorSystemSpec.scala:221-227
  action register: bool = all {
    takesWork(state),
    state' = { ...state, works: state.works + 1, registered: [state.registered.length() + 1].concat(state.registered) },
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/actor/ReceiveTimeoutSpec.scala:101
  action awaitWork: bool = all {
    state.phase == Running,
    not(state.waited),
    state' = allSeen(state),
  }

  // fraktor-added: ends the system. Whatever it had to do is done, because an end overtakes messages.
  action terminateFrom(ender: Ender): bool = all {
    state.phase == Running,
    state.waited,
    state' = {
      ...state,
      phase: Ending,
      waited: false,
      given: { ...state.given, handled: state.given.handled + if (ender == InReceive) 1 else 0 },
    },
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/actor/ActorSystemSpec.scala:249-250
  action awaitEnd: bool = all { state.phase == Ending, state' = ended(state) }

  // fraktor-added: nothing is left to do.
  action rest: bool = all { state.phase == Ended, state' = state }

  // fraktor-added: a system on any runtime.
  action start: bool = {
    nondet workers = Set(CurrentThread, OneWorker, FourWorkers).oneOf()
    startOn(workers)
  }

  // fraktor-added: a message through up to three more actors.
  action tell: bool = {
    nondet hops = Set(0, 1, 2, 3).oneOf()
    tellThrough(hops)
  }

  // fraktor-added: an end from outside or from an actor.
  action terminate: bool = {
    nondet ender = Set(Outside, InReceive).oneOf()
    terminateFrom(ender)
  }

  // fraktor-added: next-state relation of the model.
  action step: bool = any {
    start, tell, armReceiveTimeout, askSilentActor, register, awaitWork, terminate, awaitEnd, rest,
  }

  // fraktor-added: negative control, the boundary does not run the default dispatcher, so messages wait for a caller.
  action mutantMessagesWaitForACaller: bool = all {
    state.phase == Running,
    not(state.waited),
    state.given.handled > state.seen.handled,
    state' = { ...allSeen(state), seen: { ...state.given, handled: state.seen.handled } },
  }

  // fraktor-added: negative control, a caller has to fire the receive timeouts.
  action mutantReceiveTimeoutsWaitForACaller: bool = all {
    state.phase == Running,
    not(state.waited),
    state.given.receiveTimeouts > state.seen.receiveTimeouts,
    state' = { ...allSeen(state), seen: { ...state.given, receiveTimeouts: state.seen.receiveTimeouts } },
  }

  // fraktor-added: negative control, a caller has to fire the timeouts of asks.
  action mutantAskTimeoutsWaitForACaller: bool = all {
    state.phase == Running,
    not(state.waited),
    state.given.askTimeouts > state.seen.askTimeouts,
    state' = { ...allSeen(state), seen: { ...state.given, askTimeouts: state.seen.askTimeouts } },
  }

  // fraktor-added: negative control, a caller has to finish the termination.
  action mutantEndWaitsForACaller: bool = all {
    state.phase == Ending,
    state' = { ...ended(state), completed: false },
  }

  // fraktor-added: negative control, the callbacks run in the order of their registration.
  action mutantCallbacksInOrder: bool = all {
    state.phase == Ending,
    state.registered.length() == 2,
    state' = { ...ended(state), ran: [state.registered[1], state.registered[0]] },
  }

  // fraktor-added: walks that may take the mutant.
  action mutantStepMessagesWaitForACaller: bool = any { step, mutantMessagesWaitForACaller }

  // fraktor-added: walks that may take the mutant.
  action mutantStepReceiveTimeoutsWaitForACaller: bool = any { step, mutantReceiveTimeoutsWaitForACaller }

  // fraktor-added: walks that may take the mutant.
  action mutantStepAskTimeoutsWaitForACaller: bool = any { step, mutantAskTimeoutsWaitForACaller }

  // fraktor-added: walks that may take the mutant.
  action mutantStepEndWaitsForACaller: bool = any { step, mutantEndWaitsForACaller }

  // fraktor-added: walks that may take the mutant.
  action mutantStepCallbacksInOrder: bool = any { step, mutantCallbacksInOrder }

  // fraktor-added: what the rules promise.
  val invariant: bool = contractHolds(view(state))

  // fraktor-added: a message creates three actors in a row, and each one handles its part.
  run hopsTest = init
    .then(startOn(CurrentThread)).then(tellThrough(3)).then(awaitWork)
    .expect(state.seen.handled == 4 and state.seen.started == 4 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/actor/ReceiveTimeoutSpec.scala:90-103
  run receiveTimeoutTest = init
    .then(startOn(OneWorker)).then(armReceiveTimeout).then(awaitWork)
    .expect(state.seen.receiveTimeouts == 1 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/pattern/AskSpec.scala:94-101
  run askTimeoutTest = init
    .then(startOn(FourWorkers)).then(askSilentActor).then(awaitWork)
    .expect(state.seen.askTimeouts == 1 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/actor/ActorSystemSpec.scala:215-235
  run callbacksInReverseTest = init
    .then(startOn(CurrentThread)).then(register).then(register).then(awaitWork).then(terminateFrom(Outside)).then(awaitEnd)
    .expect(state.completed and state.ran == [2, 1] and state.stopped == 1 and invariant)

  // fraktor-added: an actor ends its own system.
  run endFromReceiveTest = init
    .then(startOn(CurrentThread)).then(awaitWork).then(terminateFrom(InReceive)).then(awaitEnd)
    .expect(state.completed and state.seen.handled == 1 and invariant)

  // fraktor-added: the negative control breaks the invariant.
  run mutantMessagesWaitForACallerTest = init
    .then(startOn(CurrentThread)).then(tellThrough(0)).then(mutantMessagesWaitForACaller)
    .expect(not(nothingIsStranded(view(state))) and not(invariant))

  // fraktor-added: the negative control breaks the invariant.
  run mutantReceiveTimeoutsWaitForACallerTest = init
    .then(startOn(CurrentThread)).then(armReceiveTimeout).then(mutantReceiveTimeoutsWaitForACaller)
    .expect(not(nothingIsStranded(view(state))) and not(invariant))

  // fraktor-added: the negative control breaks the invariant.
  run mutantAskTimeoutsWaitForACallerTest = init
    .then(startOn(CurrentThread)).then(askSilentActor).then(mutantAskTimeoutsWaitForACaller)
    .expect(not(nothingIsStranded(view(state))) and not(invariant))

  // fraktor-added: the negative control breaks the invariant.
  run mutantEndWaitsForACallerTest = init
    .then(startOn(CurrentThread)).then(awaitWork).then(terminateFrom(Outside)).then(mutantEndWaitsForACaller)
    .expect(not(endNeedsNoCaller(view(state))) and not(invariant))

  // fraktor-added: the negative control breaks the invariant.
  run mutantCallbacksInOrderTest = init
    .then(startOn(CurrentThread)).then(register).then(register).then(awaitWork).then(terminateFrom(Outside)).then(mutantCallbacksInOrder)
    .expect(not(callbacksRunBeforeTheEnd(view(state))) and not(invariant))
}
