// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// spec-version: 0.2.0
//
// Which actor takes a function reference (#2773). `addFunctionRef` is a method of `ActorCell`,
// so an actor takes one only when it has its cell.
//
// - An actor that is made from outside its parent has an `UnstartedCell` until the parent handles
//   its `Supervise`. Until then it takes no reference.
// - A parent that stops first never starts the actor. So the actor never owns a reference.
// - An actor that has started owns the references that it takes, and they end with it.
//
// The model leaves out what a cell does that is asked for a reference after it has ended.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: actor/src/main/scala/org/apache/pekko/actor/dungeon/Children.scala:81-120, actor/src/main/scala/org/apache/pekko/actor/RepointableActorRef.scala:94-136, actor/src/main/scala/org/apache/pekko/actor/ActorCell.scala:712-733, stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:315-336
// spec: actor-tests/src/test/scala/org/apache/pekko/actor/FunctionRefSpec.scala:63-90
// Differences: none.
module function_ref_cell_contract {
  // fraktor-added: a bound on the references of one walk.
  pure val MOST: int = 3

  // What the parent handles first: the `Supervise` of the actor, or its own end.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorCell.scala:712-733
  type First = SuperviseFirst | EndFirst

  // `Unstarted` has an `UnstartedCell`, and `Started` an `ActorCell`. `Ended` had one, and
  // `NeverStarted` had none.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/RepointableActorRef.scala:94-136
  type Actor = Unstarted | Started | Ended | NeverStarted

  // What the last call for a reference gave.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:315-336
  type Answer = NotAsked | Refused | Taken

  // fraktor-added: one record for the actor, the references it has ever taken and those that live.
  type State = { first: First, actor: Actor, answer: Answer, taken: int, live: int }

  // fraktor-added: the one state variable.
  var state: State

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/RepointableActorRef.scala:94-104
  pure def created(first: First): State =
    { first: first, actor: Unstarted, answer: NotAsked, taken: 0, live: 0 }

  // Only an `ActorCell` has the method.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/Children.scala:81-95
  pure def asked(s: State): State =
    if (s.actor == Started) { ...s, answer: Taken, taken: s.taken + 1, live: s.live + 1 }
    else { ...s, answer: Refused }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorCell.scala:712-733
  pure def handled(s: State): State =
    { ...s, actor: match s.first { | SuperviseFirst => Started | EndFirst => NeverStarted } }

  // fraktor-added: the start of a named run.
  action initWith(first: First): bool = state' = created(first)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/RepointableActorRef.scala:94-104
  action init: bool = {
    nondet first = Set(SuperviseFirst, EndFirst).oneOf()
    initWith(first)
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/Children.scala:81-95
  action ask: bool = all {
    state.actor != Ended,
    state.taken < MOST,
    state' = asked(state),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorCell.scala:712-733
  action parentRuns: bool = all { state.actor == Unstarted, state' = handled(state) }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/Children.scala:115-120
  action stop: bool = all { state.actor == Started, state' = { ...state, actor: Ended, live: 0 } }

  // fraktor-added: nothing is left to do, and nothing changes.
  action rest: bool = all { state.actor == Ended or state.taken >= MOST, state' = state }

  // fraktor-added: next-state relation of the model.
  action step: bool = any { ask, parentRuns, stop, rest }

  // fraktor-added: negative control, an actor takes a reference before it has its cell.
  action mutantAskBeforeTheCell: bool = all {
    state.actor == Unstarted,
    state.taken < MOST,
    state' = { ...state, answer: Taken, taken: state.taken + 1, live: state.live + 1 },
  }

  // fraktor-added: negative control, the references of an actor outlive it.
  action mutantStopLeavesReferences: bool = all {
    state.actor == Started,
    state.live > 0,
    state' = { ...state, actor: Ended },
  }

  // fraktor-added: the walks that the first negative control is in.
  action mutantStepAskBeforeTheCell: bool = any { step, mutantAskBeforeTheCell }

  // fraktor-added: the walks that the second negative control is in.
  action mutantStepStopLeavesReferences: bool = any { step, mutantStopLeavesReferences }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/Children.scala:81-95
  val onlyACellTakesReferences: bool =
    state.actor.in(Set(Unstarted, NeverStarted)) implies state.taken == 0 and state.answer != Taken

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/Children.scala:115-120
  val referencesEndWithTheirOwner: bool = state.live == if (state.actor == Started) state.taken else 0

  // fraktor-added: every rule of the contract.
  val invariant: bool = and { onlyACellTakesReferences, referencesEndWithTheirOwner }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/RepointableActorRef.scala:94-136
  run takesAReferenceOnlyWithItsCellTest = initWith(SuperviseFirst)
    .then(ask).expect(state.answer == Refused and state.live == 0 and invariant)
    .then(parentRuns)
    .then(ask).expect(state.answer == Taken and state.live == 1 and invariant)
    .then(stop).expect(state.live == 0 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorCell.scala:712-733
  run neverStartedOwnsNoReferenceTest = initWith(EndFirst)
    .then(ask)
    .then(parentRuns).expect(state.actor == NeverStarted and state.live == 0 and invariant)
    .then(ask).expect(state.answer == Refused and invariant)

  // fraktor-added: the first negative control breaks the contract.
  run mutantAskBeforeTheCellTest = initWith(SuperviseFirst)
    .then(mutantAskBeforeTheCell).expect(not(onlyACellTakesReferences))

  // fraktor-added: the second negative control breaks the contract.
  run mutantStopLeavesReferencesTest = initWith(SuperviseFirst)
    .then(parentRuns).then(ask)
    .then(mutantStopLeavesReferences).expect(not(referencesEndWithTheirOwner))
}
