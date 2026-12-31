// SPDX-License-Identifier: Apache-2.0
// spec-kind: boundary
// spec-version: 0.2.0
//
// Whether a context finds itself inside the work of its own system, by who names the contexts: the
// execution host, only the boundary, or nobody (#3952).
//
// The frame of an actor's cell records the context that runs it, and a context that asks compares
// itself with that record. Both sides take the name from the host, or else from the boundary. A
// frame that asked the host alone did not know a context that only the boundary names: an actor
// waited for its own frame, and an actor that dropped its system ran other actors meanwhile.
//
// The runner is the one context that runs an actor. The other context runs none. Where nobody names
// them, they cannot be told apart, and the answer is the one that never waits.
//
// | spec | Rust |
// |---|---|
// | `entersReceive`, `entersHook`, `entersAnswer` | `ActorCell::receive`, `ActorCell::enter_hook_frame` around `post_stop`, and the answer to an `Identify` |
// | `leavesFrame` | the end of that `CellFrame` |
// | `runnerAsks`, `otherAsks` | `SharedTables::is_inside_own_work`, `is_dropped_inside_own_work` and `pool_drain_decision` |
// | `dropsSystem` | the drop of the `ActorSystem` (`end_on_drop`) by the runner |
// | `dropsDriver` | the drop of a `SystemDriver` that was handed the system (`finish_handed_over_termination`) |
//
// Rust-specific transitions (docs/guides/testing-and-verification.md 4.1): the drop of a system by
// one of its own actors is one, and is modelled. An unwind out of a frame ends it as a return does,
// because the frame is a guard.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: actor/src/main/scala/org/apache/pekko/actor/ActorSystem.scala:1137-1141, actor/src/main/scala/org/apache/pekko/actor/ActorCell.scala:568-585
// spec: no counterpart.
// Differences: `close` waits wherever it is called, and a drop inside an actor returns at once (docs/pekko-differences/2778-drop-of-a-system.yaml).
module own_work_context_rules {
  // fraktor-added: who names the execution contexts.
  type Naming = HostNames | BoundaryNames | NobodyNames

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorCell.scala:568-585
  type Place = Outside | InReceive | InHook | InAnswer

  // fraktor-added: names the context that asked last.
  type Asker = Nobody | Runner | Other

  // fraktor-added: what the context learns. It never waits for `OwnWork`, and waits for `WorkOfAnother`.
  type Answer = NotAsked | OwnWork | WorkOfAnother | NoWork

  // fraktor-added: whether the drop ran the `postStop` of another actor before it returned.
  type Ending = NotDropped | RanOthers | LeftOthers

  // fraktor-added: what can be seen of the frames, the last answer and the drop.
  type Contract = { naming: Naming, place: Place, asker: Asker, answer: Answer, ending: Ending }

  // fraktor-added: a context that runs an actor finds that out, whoever names it.
  pure def runnerFindsItself(c: Contract): bool =
    c.asker == Runner implies (c.answer == OwnWork iff c.place != Outside)

  // fraktor-added: a context with a name is not taken for another one.
  pure def otherIsNotTheRunner(c: Contract): bool =
    c.asker == Other and c.naming != NobodyNames implies c.answer != OwnWork

  // fraktor-added: an actor that drops its system runs no other actor meanwhile.
  pure def noOtherActorInAFrame(c: Contract): bool = c.place != Outside implies c.ending != RanOthers

  // fraktor-added: the promises together.
  pure def contractHolds(c: Contract): bool =
    and { runnerFindsItself(c), otherIsNotTheRunner(c), noOtherActorInAFrame(c) }
}

module own_work_context_boundary {
  import own_work_context_rules.*

  // fraktor-added: every way to name the contexts.
  pure val NAMINGS: Set[Naming] = Set(HostNames, BoundaryNames, NobodyNames)

  // fraktor-added: the state of the contract, which the replay compares.
  type State = { naming: Naming, place: Place, asker: Asker, answer: Answer, ending: Ending }

  // fraktor-added: the one state variable.
  var state: State

  // fraktor-added: a new system whose contexts are named by `naming`.
  pure def fresh(naming: Naming): State =
    { naming: naming, place: Outside, asker: Nobody, answer: NotAsked, ending: NotDropped }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorCell.scala:568-585
  pure def movedTo(s: State, place: Place): State = { ...s, place: place, asker: Nobody, answer: NotAsked }

  // fraktor-added: the runner compares itself with the record of its frame.
  pure def answerToRunner(s: State): Answer = if (s.place == Outside) NoWork else OwnWork

  // fraktor-added: a context without a name counts as the one that runs the frame.
  pure def answerToOther(s: State): Answer =
    if (s.place == Outside) NoWork else if (s.naming == NobodyNames) OwnWork else WorkOfAnother

  // fraktor-added: a drop runs what is ready, but not inside an actor.
  pure def dropped(s: State): State =
    { ...s, asker: Nobody, answer: NotAsked, ending: if (s.place == Outside) RanOthers else LeftOthers }

  // fraktor-added: a drop that takes its caller for one outside.
  pure def droppedAsIfOutside(s: State): State =
    { ...s, asker: Nobody, answer: NotAsked, ending: RanOthers }

  // fraktor-added: the system is there, and the runner runs no actor of it.
  pure def isIdle(s: State): bool = s.ending == NotDropped and s.place == Outside

  // fraktor-added: the system is there, the runner runs an actor, and only the boundary names it.
  pure def isNamedByBoundaryAlone(s: State): bool =
    s.ending == NotDropped and s.place != Outside and s.naming == BoundaryNames

  // fraktor-added: a system for each way to name the contexts.
  action init: bool = {
    nondet naming = oneOf(NAMINGS)
    state' = fresh(naming)
  }

  // fraktor-added: one system whose contexts are named by `naming`.
  action startsWith(naming: Naming): bool = state' = fresh(naming)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorCell.scala:576
  action entersReceive: bool = all { isIdle(state), state' = movedTo(state, InReceive) }

  // fraktor-added: `postStop` of an actor that is asked to stop.
  action entersHook: bool = all { isIdle(state), state' = movedTo(state, InHook) }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorCell.scala:574
  action entersAnswer: bool = all { isIdle(state), state' = movedTo(state, InAnswer) }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorCell.scala:578
  action leavesFrame: bool = all {
    state.ending == NotDropped,
    state.place != Outside,
    state' = movedTo(state, Outside),
  }

  // fraktor-added: the context that runs the actors asks.
  action runnerAsks: bool = all {
    state.ending == NotDropped,
    state' = { ...state, asker: Runner, answer: answerToRunner(state) },
  }

  // fraktor-added: a context that runs no actor asks.
  action otherAsks: bool = all {
    state.ending == NotDropped,
    state' = { ...state, asker: Other, answer: answerToOther(state) },
  }

  // fraktor-added: the runner owns the system and drops it.
  action dropsSystem: bool = all { state.ending == NotDropped, state' = dropped(state) }

  // fraktor-added: the runner drops the system while a driver is attached, and then the driver.
  action dropsDriver: bool = all { state.ending == NotDropped, state' = dropped(state) }

  // fraktor-added: the next system.
  action startsAgain: bool = {
    nondet naming = oneOf(NAMINGS)
    all { state.ending != NotDropped, state' = fresh(naming) }
  }

  // fraktor-added: next-state relation of the model.
  action step: bool = any {
    entersReceive,
    entersHook,
    entersAnswer,
    leavesFrame,
    runnerAsks,
    otherAsks,
    dropsSystem,
    dropsDriver,
    startsAgain,
  }

  // fraktor-added: negative control, the frame asks the host alone for the name (before #3952).
  action mutantFrameForgetsRunner: bool = all {
    isNamedByBoundaryAlone(state),
    state' = { ...state, asker: Runner, answer: WorkOfAnother },
  }

  // fraktor-added: negative control, any caller with a name counts as the runner.
  action mutantOtherIsTheRunner: bool = all {
    isNamedByBoundaryAlone(state),
    state' = { ...state, asker: Other, answer: OwnWork },
  }

  // fraktor-added: negative control, the drop of the system runs other actors inside a frame (before #3952).
  action mutantSystemRunsOthers: bool = all {
    isNamedByBoundaryAlone(state),
    state' = droppedAsIfOutside(state),
  }

  // fraktor-added: negative control, the drop of the driver runs other actors inside a frame (before #3952).
  action mutantDriverRunsOthers: bool = all {
    isNamedByBoundaryAlone(state),
    state' = droppedAsIfOutside(state),
  }

  // fraktor-added: the walks of `mutantFrameForgetsRunner`.
  action mutantStepFrameForgetsRunner: bool = any { step, mutantFrameForgetsRunner }

  // fraktor-added: the walks of `mutantOtherIsTheRunner`.
  action mutantStepOtherIsTheRunner: bool = any { step, mutantOtherIsTheRunner }

  // fraktor-added: the walks of `mutantSystemRunsOthers`.
  action mutantStepSystemRunsOthers: bool = any { step, mutantSystemRunsOthers }

  // fraktor-added: the walks of `mutantDriverRunsOthers`.
  action mutantStepDriverRunsOthers: bool = any { step, mutantDriverRunsOthers }

  // fraktor-added: every rule of the contract.
  val contractKept: bool = contractHolds(state)

  // fraktor-added: what `quint-verify/` checks.
  val invariant: bool = and { contractKept }

  // fraktor-added: the runner finds itself in each kind of frame, and no longer after it.
  run runnerFindsItselfByTheBoundaryTest = startsWith(BoundaryNames)
    .then(entersReceive).then(runnerAsks).expect(state.answer == OwnWork and invariant)
    .then(leavesFrame).then(runnerAsks).expect(state.answer == NoWork and invariant)
    .then(entersHook).then(runnerAsks).expect(state.answer == OwnWork and invariant)
    .then(leavesFrame).then(entersAnswer).then(runnerAsks).expect(state.answer == OwnWork and invariant)

  // fraktor-added: the host names the contexts, and tells them apart.
  run hostTellsContextsApartTest = startsWith(HostNames)
    .then(entersReceive).then(otherAsks).expect(state.answer == WorkOfAnother and invariant)
    .then(runnerAsks).expect(state.answer == OwnWork and invariant)

  // fraktor-added: without a name every caller counts as the runner while a frame runs.
  run nobodyWaitsWithoutANameTest = startsWith(NobodyNames)
    .then(entersReceive).then(otherAsks).expect(state.answer == OwnWork and invariant)
    .then(runnerAsks).expect(state.answer == OwnWork and invariant)
    .then(leavesFrame).then(otherAsks).expect(state.answer == NoWork and invariant)

  // fraktor-added: a drop runs the other actors outside a frame alone.
  run dropRunsOthersOnlyOutsideAFrameTest = startsWith(BoundaryNames)
    .then(entersReceive).then(dropsSystem).expect(state.ending == LeftOthers and invariant)
    .then(startsWith(BoundaryNames)).then(entersReceive).then(dropsDriver)
    .expect(state.ending == LeftOthers and invariant)
    .then(startsWith(BoundaryNames)).then(dropsSystem).expect(state.ending == RanOthers and invariant)

  // fraktor-added: the negative control breaks the contract.
  run mutantFrameForgetsRunnerTest = startsWith(BoundaryNames)
    .then(entersReceive).then(mutantFrameForgetsRunner).expect(not(runnerFindsItself(state)))

  // fraktor-added: the negative control breaks the contract.
  run mutantOtherIsTheRunnerTest = startsWith(BoundaryNames)
    .then(entersReceive).then(mutantOtherIsTheRunner).expect(not(otherIsNotTheRunner(state)))

  // fraktor-added: the negative control breaks the contract.
  run mutantSystemRunsOthersTest = startsWith(BoundaryNames)
    .then(entersReceive).then(mutantSystemRunsOthers).expect(not(noOtherActorInAFrame(state)))

  // fraktor-added: the negative control breaks the contract.
  run mutantDriverRunsOthersTest = startsWith(BoundaryNames)
    .then(entersReceive).then(mutantDriverRunsOthers).expect(not(noOtherActorInAFrame(state)))
}
