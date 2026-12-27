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
// are there. Each has a run in which it is alone: `wakeByLook` while the supervisor cannot answer, and the call for a
// supervisor that never starts, which only the answer ends before the limit.
//
// The model leaves out a parent that ends on another thread while the caller sleeps, because `/system`, the parent
// of a supervisor on threads, ends after its children. A parent that starts the supervisor close to the limit is left
// out as well: either result is right then.
//
// Rust-specific transitions (docs/guides/testing-and-verification.md 4.1): the answer of a question can come after its
// caller has left. It completes a promise that nobody reads, and `timeOut` followed by `parentRuns` takes that way.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:315-336, actor/src/main/scala/org/apache/pekko/actor/RepointableActorRef.scala:94-136, actor/src/main/scala/org/apache/pekko/actor/ActorCell.scala:712-733
// spec: no counterpart.
// Differences: Pekko waits for the answer alone, and every parent has a thread. fraktor also looks at the cell itself,
// and where only the caller can run the parent, it does so. For a supervisor that never starts, see the boundary.
module supervisor_cell_wait_impl {
  import supervisor_cell_wait_rules as contract from "../boundary/supervisor_cell_wait_boundary"

  // Who runs the parent of the supervisor: a thread that is held back until `parentRuns`, or the caller itself. The
  // parent that is `Ending` handles its own stop before the start of the supervisor, and the caller runs it, too.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorCell.scala:712-733
  type Parent = Held | ByCaller | Ending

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

  // The supervisor after the caller has done what it can do for it.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorCell.scala:712-733
  pure def driven(s: State): contract::Contract =
    if (s.seen.supervisor != contract::Unstarted or s.parent == Held) s.seen
    else if (s.parent == ByCaller) contract::starts(s.seen)
    else contract::neverStarts(s.seen)

  // The answer for a supervisor that has ended is there before the first sleep, so that call does not wait.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:320-331
  pure def called(s: State): State = {
    val seen = driven(s)
    if (seen.supervisor == contract::Started) { ...s, seen: contract::returns(seen, contract::Reference) }
    else if (seen.supervisor == contract::NeverStarted)
      { ...s, isAnswered: true, seen: contract::returns(contract::sleeps(seen), contract::ShutDown) }
    else { ...s, isAnswered: false, seen: contract::sleeps(seen) }
  }

  // fraktor-added: the start of a named run.
  action initWith(parent: Parent, limit: Limit): bool = all {
    state' = { parent: parent, limit: limit, isAnswered: false, seen: contract::initial },
    lastAction' = Init({ parent: parent, limit: limit }),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/RepointableActorRef.scala:94-136
  action init: bool = {
    nondet parent = Set(Held, ByCaller, Ending).oneOf()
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
    state.parent == Held,
    state.seen.supervisor == contract::Unstarted,
    state.seen.caller == contract::Asleep implies state.limit == Long,
    state' = { ...state, seen: contract::starts(state.seen) },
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
    state.seen.supervisor == contract::Unstarted,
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

  // fraktor-added: negative control, the caller of a supervisor that never starts misses the answer.
  action mutantCallMissesTheAnswer: bool = all {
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

  // fraktor-added: the promise is completed only for a supervisor that has started or never will.
  val answersComeFromTheSupervisor: bool = state.isAnswered implies state.seen.supervisor != contract::Unstarted

  // fraktor-added: only a thread can run the parent while the caller sleeps.
  val onlyAHeldParentLetsTheCallerSleep: bool =
    state.seen.caller == contract::Asleep implies state.parent == Held

  // fraktor-added: the promise, and what it rests on.
  val invariant: bool = and {
    contract::contractHolds(state.seen),
    answersComeFromTheSupervisor,
    onlyAHeldParentLetsTheCallerSleep,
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
    .then(call).expect(state.seen.supervisor == contract::Started and state.seen.caller == contract::Reference and invariant)

  // fraktor-added: the answer comes at once, for each call.
  run aSupervisorThatNeverStartsAnswersAtOnceTest = initWith(Ending, Long)
    .then(call).expect(state.seen.supervisor == contract::NeverStarted and invariant)
    .then(call).expect(state.seen.caller == contract::ShutDown and invariant)

  // fraktor-added: gives up before the limit.
  run mutantCallDoesNotWaitTest = initWith(Held, Long)
    .then(mutantCallDoesNotWait).expect(not(contract::contractHolds(state.seen)))

  // fraktor-added: gives up although the supervisor has ended.
  run mutantCallMissesTheAnswerTest = initWith(Ending, Long)
    .then(mutantCallMissesTheAnswer).expect(not(contract::contractHolds(state.seen)))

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
