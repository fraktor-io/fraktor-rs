// SPDX-License-Identifier: Apache-2.0
// spec-kind: impl
// spec-version: 0.2.0
//
// How a stage waits for the cell of its stream supervisor (`StreamSupervisor::await_cell`, #2773).
//
// | spec | Rust |
// |---|---|
// | `call` | the first `drive_until_started`, then `Identify` and the first sleep on the `MaterializerPromise` |
// | `isAnswered` | the promise is completed, which wakes the caller |
// | `wakeByLook` | a sleep of `CELL_POLL` ends without an answer, and the caller finds the cell |
// | `wakeByAnswer` | the caller finds the cell after the answer |
// | `timeOut` | `StageActorError::SupervisorTimedOut` |
//
// A caller that finds the cell returns at once, so nobody can tell from its result which wake came first when both
// are there. `wakeByLook` has a run in which it is alone, while the supervisor cannot answer.
//
// The model leaves out a parent that starts the supervisor close to the limit: either result is right then.
//
// Rust-specific transitions (docs/guides/testing-and-verification.md 4.1): the answer of a question can come after its
// caller has left. It completes a promise that nobody reads, and `timeOut` followed by `parentRuns` takes that way.
// The question to a supervisor that ended without a cell completes the promise as well. That wakes the caller, which
// finds no cell and sleeps on until the limit: `parentRuns` for a parent that is `HeldEnding`, then `timeOut`.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:315-336, actor/src/main/scala/org/apache/pekko/actor/RepointableActorRef.scala:94-136, actor/src/main/scala/org/apache/pekko/actor/RepointableActorRef.scala:259-281, actor/src/main/scala/org/apache/pekko/actor/ActorCell.scala:712-733
// spec: no counterpart.
// Differences: Pekko waits for the answer alone, and every parent has a thread. fraktor also looks at the cell itself,
// and where only the caller can run the parent, it does so. There a supervisor that never starts is refused at once.
// This is a constraint of `no_std` hosts and of systems driven by hand, see the boundary.
module supervisor_cell_wait_impl {
  import supervisor_cell_wait_rules as contract from "../boundary/supervisor_cell_wait_boundary"

  // Who runs the parent of the supervisor: a thread that is held back until `parentRuns`, or the caller itself. A
  // parent that is `HeldEnding` or `Ending` handles its own stop before the start of the supervisor, on its thread or
  // by the caller.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorCell.scala:712-733
  type Parent = Held | HeldEnding | ByCaller | Ending

  // The creation timeout: `Short` passes in a walk, and `Long` outlasts it.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:323-324
  type Limit = Short | Long

  // fraktor-added: one record for the host, the promise of the last question and the contract state.
  type State = { parent: Parent, limit: Limit, isAnswered: bool, seen: contract::Contract }

  // fraktor-added: the step that a replay plays.
  type Action =
    | Init({ parent: Parent, limit: Limit })
    | Call
    | ParentRuns
    | SupervisorAnswers
    | WakeByLook
    | WakeByAnswer
    | TimeOut

  // fraktor-added: the one state variable.
  var state: State

  // fraktor-added: names the step for the replay.
  var lastAction: Action

  // fraktor-added: whether a thread runs the parent.
  pure def hasThread(parent: Parent): bool = Set(Held, HeldEnding).contains(parent)

  // The supervisor after its parent has run.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorCell.scala:712-733
  pure def afterParent(s: State): contract::Contract =
    if (Set(Held, ByCaller).contains(s.parent)) contract::starts(s.seen) else contract::neverStarts(s.seen)

  // The supervisor after the caller has done what it can do for it.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorCell.scala:712-733
  pure def driven(s: State): contract::Contract =
    if (s.seen.supervisor != contract::Unstarted or hasThread(s.parent)) s.seen else afterParent(s)

  // A call without hope does not wait. Every other call without a cell sleeps, also when the supervisor has ended.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:320-324
  pure def called(s: State): State = {
    val seen = driven(s)
    if (seen.supervisor == contract::Started) { ...s, seen: contract::returns(seen, contract::Reference) }
    else if (contract::isHopeless(seen)) { ...s, seen: contract::returns(seen, contract::ShutDown) }
    else { ...s, isAnswered: false, seen: contract::sleeps(seen) }
  }

  // fraktor-added: the start of a named run.
  action initWith(parent: Parent, limit: Limit): bool = all {
    state' = { parent: parent, limit: limit, isAnswered: false, seen: contract::initial(not(hasThread(parent))) },
    lastAction' = Init({ parent: parent, limit: limit }),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/RepointableActorRef.scala:94-136
  action init: bool = {
    nondet parent = Set(Held, HeldEnding, ByCaller, Ending).oneOf()
    nondet limit = Set(Short, Long).oneOf()
    initWith(parent, limit)
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:315-336
  action call: bool = all {
    state.seen.caller != contract::Asleep,
    state' = called(state),
    lastAction' = Call,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorCell.scala:712-733
  action parentRuns: bool = all {
    hasThread(state.parent),
    state.seen.supervisor == contract::Unstarted,
    (state.parent == Held and state.seen.caller == contract::Asleep) implies state.limit == Long,
    state' = { ...state, seen: afterParent(state) },
    lastAction' = ParentRuns,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:324
  action supervisorAnswers: bool = all {
    state.seen.supervisor == contract::Started,
    state.seen.caller == contract::Asleep,
    not(state.isAnswered),
    state' = { ...state, isAnswered: true },
    lastAction' = SupervisorAnswers,
  }

  // fraktor-added: the caller looks at the cell every `CELL_POLL`, whether or not there is an answer.
  action wakeByLook: bool = all {
    state.seen.supervisor == contract::Started,
    state.seen.caller == contract::Asleep,
    not(state.isAnswered),
    state' = { ...state, seen: contract::returns(state.seen, contract::Reference) },
    lastAction' = WakeByLook,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:324-326
  action wakeByAnswer: bool = all {
    state.seen.caller == contract::Asleep,
    state.isAnswered,
    state' = { ...state, seen: contract::returns(state.seen, contract::Reference) },
    lastAction' = WakeByAnswer,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:322-324
  action timeOut: bool = all {
    state.seen.supervisor != contract::Started,
    state.seen.caller == contract::Asleep,
    state.limit == Short,
    state' = { ...state, seen: contract::returns(contract::expires(state.seen), contract::TimedOut) },
    lastAction' = TimeOut,
  }

  // fraktor-added: next-state relation of the model.
  action step: bool = any { call, parentRuns, supervisorAnswers, wakeByLook, wakeByAnswer, timeOut }

  // fraktor-added: negative control, the caller gives up without a sleep.
  action mutantCallDoesNotWait: bool = all {
    state.parent == Held,
    state.seen.supervisor == contract::Unstarted,
    state.seen.caller != contract::Asleep,
    state' = { ...state, seen: contract::returns(contract::sleeps(state.seen), contract::TimedOut) },
    lastAction' = Call,
  }

  // fraktor-added: negative control, the caller of a supervisor that ended on a thread fails without a sleep.
  action mutantCallFailsFast: bool = all {
    state.parent == HeldEnding,
    state.seen.supervisor == contract::NeverStarted,
    state.seen.caller != contract::Asleep,
    state' = { ...state, seen: contract::returns(state.seen, contract::ShutDown) },
    lastAction' = Call,
  }

  // fraktor-added: negative control, the end of the supervisor on a thread ends the sleep of the caller.
  action mutantEndWakesTheCaller: bool = all {
    state.parent == HeldEnding,
    state.seen.supervisor == contract::NeverStarted,
    state.seen.caller == contract::Asleep,
    state' = { ...state, seen: contract::returns(state.seen, contract::ShutDown) },
    lastAction' = TimeOut,
  }

  // fraktor-added: negative control, a caller that nobody can help waits until the limit.
  action mutantCallWaitsWithoutHope: bool = all {
    state.parent == Ending,
    state.seen.caller != contract::Asleep,
    state' = {
      ...state,
      seen: contract::returns(contract::expires(contract::sleeps(driven(state))), contract::TimedOut),
    },
    lastAction' = Call,
  }

  // fraktor-added: negative control, the caller waits for the answer alone and sleeps beside a cell until the limit.
  action mutantLookIsLeftOut: bool = all {
    state.seen.supervisor == contract::Started,
    state.seen.caller == contract::Asleep,
    not(state.isAnswered),
    state' = { ...state, seen: contract::returns(contract::expires(state.seen), contract::TimedOut) },
    lastAction' = WakeByLook,
  }

  // fraktor-added: negative control, the answer does not wake the caller, which sleeps until the limit.
  action mutantAnswerWakesNobody: bool = all {
    state.seen.caller == contract::Asleep,
    state.isAnswered,
    state' = { ...state, seen: contract::returns(contract::expires(state.seen), contract::TimedOut) },
    lastAction' = WakeByAnswer,
  }

  // fraktor-added: negative control, the caller sleeps on after the limit.
  action mutantTimeOutIsIgnored: bool = all {
    state.seen.supervisor == contract::Unstarted,
    state.seen.caller == contract::Asleep,
    state.limit == Short,
    state' = { ...state, seen: contract::expires(state.seen) },
    lastAction' = TimeOut,
  }

  // fraktor-added: only a supervisor that has started answers.
  val answersComeFromTheSupervisor: bool = state.isAnswered implies state.seen.supervisor == contract::Started

  // fraktor-added: only a thread can run the parent while the caller sleeps.
  val onlyAThreadLetsTheCallerSleep: bool = state.seen.caller == contract::Asleep implies hasThread(state.parent)

  // fraktor-added: the promise, and what it rests on.
  val invariant: bool = and {
    contract::contractHolds(state.seen),
    answersComeFromTheSupervisor,
    onlyAThreadLetsTheCallerSleep,
  }

  // fraktor-added: the supervisor has its cell and cannot answer yet.
  run theLookAtTheCellWakesTheCallerTest = initWith(Held, Long)
    .then(call).expect(state.seen.caller == contract::Asleep and invariant)
    .then(parentRuns).expect(not(state.isAnswered) and invariant)
    .then(wakeByLook).expect(state.seen.caller == contract::Reference and invariant)
    .then(call).expect(state.seen.caller == contract::Reference and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:324-326
  run theCallerReturnsAfterTheAnswerTest = initWith(Held, Long)
    .then(call).then(parentRuns)
    .then(supervisorAnswers).expect(state.isAnswered and state.seen.caller == contract::Asleep and invariant)
    .then(wakeByAnswer).expect(state.seen.caller == contract::Reference and invariant)

  // The supervisor starts after the caller has given up, and the next call needs no wait.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:322-324
  run theCallerGivesUpAfterTheLimitTest = initWith(Held, Short)
    .then(call).expect(state.seen.caller == contract::Asleep and invariant)
    .then(timeOut).expect(state.seen.caller == contract::TimedOut and invariant)
    .then(parentRuns)
    .then(call).expect(state.seen.caller == contract::Reference and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:320-321
  run aStartedSupervisorNeedsNoWaitTest = initWith(Held, Long)
    .then(parentRuns)
    .then(call).expect(state.seen.caller == contract::Reference and invariant)

  // fraktor-added: nobody else would run the parent, so a sleep would last until the limit.
  run theCallerRunsTheParentTest = initWith(ByCaller, Long)
    .then(call)
    .expect(state.seen.supervisor == contract::Started and state.seen.caller == contract::Reference and invariant)

  // The parent ends while the caller sleeps, and the question stays in the `UnstartedCell`.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/RepointableActorRef.scala:259-281
  run theCallerSleepsOnWhenTheParentEndsTest = initWith(HeldEnding, Short)
    .then(call).expect(state.seen.caller == contract::Asleep and invariant)
    .then(parentRuns)
    .expect(state.seen.supervisor == contract::NeverStarted and state.seen.caller == contract::Asleep and invariant)
    .then(timeOut).expect(state.seen.caller == contract::TimedOut and invariant)

  // The parent has ended before the call, which waits all the same.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:322-324
  run theCallerWaitsForASupervisorThatEndedOnItsThreadTest = initWith(HeldEnding, Short)
    .then(parentRuns).expect(state.seen.supervisor == contract::NeverStarted and invariant)
    .then(call).expect(state.seen.caller == contract::Asleep and invariant)
    .then(timeOut).expect(state.seen.caller == contract::TimedOut and invariant)

  // fraktor-added: a `no_std` constraint. Nobody can start the supervisor any more, so each call returns at once.
  run aCallerWithoutHopeReturnsAtOnceTest = initWith(Ending, Long)
    .then(call).expect(state.seen.supervisor == contract::NeverStarted and invariant)
    .then(call).expect(state.seen.caller == contract::ShutDown and invariant)

  // fraktor-added: gives up before the limit.
  run mutantCallDoesNotWaitTest = initWith(Held, Long)
    .then(mutantCallDoesNotWait).expect(not(contract::contractHolds(state.seen)))

  // fraktor-added: hears of the end although a thread runs the parent.
  run mutantCallFailsFastTest = initWith(HeldEnding, Short)
    .then(parentRuns)
    .then(mutantCallFailsFast).expect(not(contract::contractHolds(state.seen)))

  // fraktor-added: hears of the end while it sleeps.
  run mutantEndWakesTheCallerTest = initWith(HeldEnding, Short)
    .then(call).then(parentRuns)
    .then(mutantEndWakesTheCaller).expect(not(contract::contractHolds(state.seen)))

  // fraktor-added: gives up at the limit although nobody can start the supervisor.
  run mutantCallWaitsWithoutHopeTest = initWith(Ending, Long)
    .then(mutantCallWaitsWithoutHope).expect(not(contract::contractHolds(state.seen)))

  // fraktor-added: gives up although the supervisor has its cell.
  run mutantLookIsLeftOutTest = initWith(Held, Long)
    .then(call).then(parentRuns)
    .then(mutantLookIsLeftOut).expect(not(contract::contractHolds(state.seen)))

  // fraktor-added: gives up although the supervisor has its cell and has answered.
  run mutantAnswerWakesNobodyTest = initWith(Held, Long)
    .then(call).then(parentRuns).then(supervisorAnswers)
    .then(mutantAnswerWakesNobody).expect(not(contract::contractHolds(state.seen)))

  // fraktor-added: waits beyond the limit.
  run mutantTimeOutIsIgnoredTest = initWith(Held, Short)
    .then(call)
    .then(mutantTimeOutIsIgnored).expect(not(contract::contractHolds(state.seen)))
}
