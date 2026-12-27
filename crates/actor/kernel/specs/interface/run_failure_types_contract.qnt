// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// spec-version: 0.2.0
//
// What the decider of a supervisor learns when a call of the actor system throws inside the run of a
// child (#3040): the failure itself, so that it can match the class. The failure never leaves the
// run in another way.
//
// The decider resumes a child whose failure it recognizes, and stops a child that failed in its
// creation or with a failure that it does not recognize. So a failure that lost its class also
// changes what happens to the child. watch_with_registration_contract.qnt has the registrations of a
// watcher, and supervisor_strategy_contract.qnt the directives.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: actor/src/main/scala/org/apache/pekko/actor/ActorCell.scala:561-581, actor/src/main/scala/org/apache/pekko/actor/ActorCell.scala:661-700, actor/src/main/scala/org/apache/pekko/actor/dungeon/FaultHandling.scala:215-234, actor/src/main/scala/org/apache/pekko/actor/dungeon/FaultHandling.scala:305-314, actor/src/main/scala/org/apache/pekko/actor/FaultHandling.scala:365-389
// spec: actor-tests/src/test/scala/org/apache/pekko/actor/SupervisorSpec.scala:548-571
// Differences: none.
module run_failure_types_contract {
  // fraktor-added: bound of the failures of one child.
  pure val MAX_FAILURES = 2

  // fraktor-added: every failure of the model.
  pure val FAILURES = Set(WatchConflict, ForeignFunctionRef, UnregisteredState, RefusedTimeout, RefusedChild, RefusedRoutee)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/DeathWatch.scala:126-132
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/Children.scala:97-98
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/FSM.scala:863-864
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/LightArrayRevolverScheduler.scala:248-253
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/pattern/HandleBackoff.scala:39-43
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/routing/RouterConfig.scala:211-212
  // In this order: a second registration, a function reference of another actor, an event in a state
  // without a state function, a state timeout that the scheduler refuses, the refused child of a
  // backoff supervisor, and the refused routee of a growing pool.
  type Failure = WatchConflict | ForeignFunctionRef | UnregisteredState | RefusedTimeout | RefusedChild | RefusedRoutee

  // fraktor-added: what the decider can tell from the last failure. `TextOnly` has a message but no
  // class, as a caught panic has.
  type Cause = NoCause | TextOnly | Typed(Failure)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/FaultHandling.scala:371-384
  type Child = NotStarted | Running | Stopped

  // fraktor-added: what a replay compares. `unwound` tells that a failure left the run of the actor
  // system, which ends the device on a host without a catcher.
  type Observed = { cause: Cause, decisions: int, child: Child, unwound: bool }

  // fraktor-added: one record. `raised` has the failures of the present child, all of one kind.
  type State = { observed: Observed, raised: List[Failure] }

  // fraktor-added: the one state variable.
  var state: State

  // fraktor-added: no child yet.
  pure val initial: State = {
    observed: { cause: NoCause, decisions: 0, child: NotStarted, unwound: false },
    raised: [],
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/pattern/HandleBackoff.scala:39
  // The backoff supervisor starts its child in `preStart`, so this failure is one of its creation.
  pure def failsInCreation(failure: Failure): bool = failure == RefusedChild

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/FaultHandling.scala:371-384
  pure def decided(failure: Failure): Child = if (failsInCreation(failure)) Stopped else Running

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/FaultHandling.scala:226-234
  pure def reported(s: State, failure: Failure): State = {
    observed: {
      cause: Typed(failure),
      decisions: s.observed.decisions + 1,
      child: decided(failure),
      unwound: false,
    },
    raised: s.raised.append(failure),
  }

  // fraktor-added: no child yet.
  action init: bool = state' = initial

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorCell.scala:579-580
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorCell.scala:682-699
  action failsFirst(failure: Failure): bool = state' = reported(initial, failure)

  // fraktor-added: starts a child in a system of its own, and picks its failure.
  action startAndFail: bool = {
    nondet failure = FAILURES.oneOf()
    failsFirst(failure)
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/FaultHandling.scala:373-376
  // The resumed child takes the next message, which fails in the same way.
  action failAgain: bool = all {
    state.observed.child == Running,
    not(state.observed.unwound),
    state.raised.length() < MAX_FAILURES,
    state' = reported(state, state.raised[0]),
  }

  // fraktor-added: next-state relation of the model.
  action step: bool = any { startAndFail, failAgain }

  // fraktor-added: a child whose failure is a panic. It passes the supervisor and leaves the run.
  action panicsFirst(failure: Failure): bool = state' = {
    observed: { cause: NoCause, decisions: 0, child: Running, unwound: true },
    raised: [failure],
  }

  // fraktor-added: negative control, the failure is a panic.
  action mutantPanics: bool = {
    nondet failure = FAILURES.oneOf()
    panicsFirst(failure)
  }

  // fraktor-added: a child whose failure reaches the decider as a text, so the decider stops it.
  action losesTypeFirst(failure: Failure): bool = state' = {
    observed: { cause: TextOnly, decisions: 1, child: Stopped, unwound: false },
    raised: [failure],
  }

  // fraktor-added: negative control, the failure loses its class on the way.
  action mutantErasesType: bool = {
    nondet failure = FAILURES.oneOf()
    losesTypeFirst(failure)
  }

  // fraktor-added: the walks of `mutantPanics`.
  action mutantStepPanics: bool = any { failAgain, mutantPanics }

  // fraktor-added: the walks of `mutantErasesType`.
  action mutantStepErasesType: bool = any { failAgain, mutantErasesType }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorCell.scala:579-580
  val staysInTheRun: bool = not(state.observed.unwound)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/FaultHandling.scala:231-234
  val eachFailureIsDecided: bool = state.observed.decisions == state.raised.length()

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/FaultHandling.scala:314
  val deciderSeesTheFailure: bool =
    state.raised.length() > 0 implies state.observed.cause == Typed(state.raised[state.raised.length() - 1])

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/FaultHandling.scala:371-384
  val onlyACreationStops: bool =
    state.observed.child == Stopped implies state.raised.length() == 1 and failsInCreation(state.raised[0])

  // fraktor-added: what `quint verify` checks.
  val invariant: bool = and { staysInTheRun, eachFailureIsDecided, deciderSeesTheFailure, onlyACreationStops }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/FaultHandling.scala:373-376
  run resumedChildFailsAgainTest = init
    .then(failsFirst(WatchConflict))
    .expect(state.observed == { cause: Typed(WatchConflict), decisions: 1, child: Running, unwound: false } and invariant)
    .then(failAgain)
    .expect(state.observed == { cause: Typed(WatchConflict), decisions: 2, child: Running, unwound: false } and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/actor/SupervisorSpec.scala:548-571
  run failedCreationStopsTheChildTest = init
    .then(failsFirst(RefusedChild))
    .expect(state.observed == { cause: Typed(RefusedChild), decisions: 1, child: Stopped, unwound: false } and invariant)

  // fraktor-added: the first negative control breaks the invariant.
  run mutantPanicsTest = init
    .then(panicsFirst(WatchConflict))
    .expect(not(staysInTheRun) and not(eachFailureIsDecided) and not(deciderSeesTheFailure))

  // fraktor-added: the second negative control breaks the invariant.
  run mutantErasesTypeTest = init
    .then(losesTypeFirst(ForeignFunctionRef))
    .expect(not(deciderSeesTheFailure) and not(onlyACreationStops))
}
