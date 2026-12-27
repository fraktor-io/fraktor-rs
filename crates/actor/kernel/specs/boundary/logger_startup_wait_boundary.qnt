// SPDX-License-Identifier: Apache-2.0
// spec-kind: boundary
// spec-version: 0.2.0
//
// How the start of a system waits for a logger to answer when a part of the work that the
// answer needs runs on the thread that waits (#2770, #2871).
//
// The logger runs on a pool. To answer, it may ask a helper on a dispatcher that has no
// thread, so that only the starting thread can run it. The starting thread finds no work,
// sleeps, and looks again until the answer is there or the time is over.
//
// | spec | Rust |
// |---|---|
// | `init` | `ActorSystem::try_with_setup` up to the first sleep after the logger got `InitializeLogger` |
// | `askHelper`, `answer` | the logger on its pool thread |
// | `passTime` | the wait clock of the starting thread moves |
// | `look` | `WaitDeadline::drive` in `EventStream::ask_logger` goes on, up to its next sleep or its end |
//
// The replay is crates/actor/kernel/src/kernel/event/logger_startup_wait_mbt_test.rs.
//
// Not covered: an answer that comes in the same sleep in which the time ends. Pekko's
// `Await.result` and the timer of its ask race there as well.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: actor/src/main/scala/org/apache/pekko/event/Logging.scala:216-242
// spec: no counterpart.
// Differences: Pekko's starting thread only sleeps in `Await.result` (:226), because its
// dispatchers have threads. fraktor has dispatchers that the waiting thread runs.
module logger_startup_wait_rules {
  // fraktor-added: a flag for each broken promise.
  type Contract = { gaveUpEarly: bool, startedUnanswered: bool, leftWork: bool }

  // fraktor-added: the wait has begun.
  pure val initial: Contract = { gaveUpEarly: false, startedUnanswered: false, leftWork: false }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/event/Logging.scala:225-238
  pure def ended(c: Contract, isStarted: bool, isAnswered: bool, isTimeOver: bool): Contract = {
    ...c,
    gaveUpEarly: c.gaveUpEarly or (not(isStarted) and not(isTimeOver)),
    startedUnanswered: c.startedUnanswered or (isStarted and not(isAnswered)),
  }

  // fraktor-added: the wait goes on, and work that only it can do is still there.
  pure def sleptAgain(c: Contract, isWorkLeft: bool): Contract = { ...c, leftWork: c.leftWork or isWorkLeft }

  // fraktor-added: every promise is kept.
  pure def contractHolds(c: Contract): bool = not(c.gaveUpEarly or c.startedUnanswered or c.leftWork)
}

module logger_startup_wait_boundary {
  import logger_startup_wait_rules as contract
  import logger_startup_wait_rules.contractHolds

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/event/Logging.scala:223
  pure val LIMIT = 3

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/event/Logging.scala:225-241
  type Wait = Asleep | Started | TimedOut

  // fraktor-added: how far the answer of the logger is. `Queued`: its helper has the message.
  type Answer = Pending | Queued | Given

  // fraktor-added: one record for the wait and the answer.
  type State = { wait: Wait, answer: Answer, elapsed: int, seen: contract::Contract }

  // fraktor-added: the one state variable.
  var state: State

  // fraktor-added: the starting thread found no work and sleeps, and the logger has not
  // answered.
  pure val initial: State = { wait: Asleep, answer: Pending, elapsed: 0, seen: contract::initial }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/event/Logging.scala:226-227
  pure def isTimeOver(s: State): bool = s.elapsed >= LIMIT

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/event/Logging.scala:225-241
  pure def over(s: State, wait: Wait, answer: Answer): State =
    { ...s, wait: wait, answer: answer, seen: contract::ended(s.seen, wait == Started, answer == Given, isTimeOver(s)) }

  // fraktor-added: the starting thread runs what the helper has to do before it sleeps again.
  pure def looked(s: State): State =
    if (s.answer == Given) over(s, Started, Given)
    else if (isTimeOver(s)) over(s, TimedOut, s.answer)
    else if (s.answer == Queued) over(s, Started, Given)
    else { ...s, seen: contract::sleptAgain(s.seen, false) }

  // fraktor-added: the first state.
  action init: bool = state' = initial

  // fraktor-added: the logger passes the question on to its helper, after the starting
  // thread found no work.
  action askHelper: bool = all {
    state.wait == Asleep,
    state.answer == Pending,
    state' = { ...state, answer: Queued },
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/event/Logging.scala:226
  action answer: bool = all {
    state.wait == Asleep,
    state.answer == Pending,
    not(isTimeOver(state)),
    state' = { ...state, answer: Given },
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/event/Logging.scala:223
  action passTime: bool = all {
    state.wait == Asleep,
    state.answer != Given,
    not(isTimeOver(state)),
    state' = { ...state, elapsed: state.elapsed + 1 },
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/event/Logging.scala:225-238
  action look: bool = all {
    state.wait == Asleep,
    state' = looked(state),
  }

  // fraktor-added: nothing happens after the wait.
  action rest: bool = all { state.wait != Asleep, state' = state }

  // fraktor-added: next-state relation of the model.
  action step: bool = any { askHelper, answer, passTime, look, rest }

  // fraktor-added: negative control, the start gives up at the first look without work.
  action mutantLookStopsAtIdle: bool = all {
    state.wait == Asleep,
    state.answer == Pending,
    not(isTimeOver(state)),
    state' = over(state, TimedOut, Pending),
  }

  // fraktor-added: negative control, the behavior before #2847. The start stops running
  // work once it was idle, and only sleeps until the time is over.
  action mutantLookOnlySleeps: bool = all {
    state.wait == Asleep,
    state.answer == Queued,
    not(isTimeOver(state)),
    state' = { ...state, seen: contract::sleptAgain(state.seen, true) },
  }

  // fraktor-added: negative control, the end of the time counts as an answer.
  action mutantLookStartsWithoutAnAnswer: bool = all {
    state.wait == Asleep,
    state.answer != Given,
    isTimeOver(state),
    state' = over(state, Started, state.answer),
  }

  // fraktor-added: the walks of `mutantLookStopsAtIdle`.
  action mutantStepLookStopsAtIdle: bool = any { step, mutantLookStopsAtIdle }

  // fraktor-added: the walks of `mutantLookOnlySleeps`.
  action mutantStepLookOnlySleeps: bool = any { step, mutantLookOnlySleeps }

  // fraktor-added: the walks of `mutantLookStartsWithoutAnAnswer`.
  action mutantStepLookStartsWithoutAnAnswer: bool = any { step, mutantLookStartsWithoutAnAnswer }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/event/Logging.scala:236-238
  val invariant: bool = and {
    contractHolds(state.seen),
    state.wait == Started implies state.answer == Given,
    state.wait == TimedOut implies isTimeOver(state),
  }

  // fraktor-added: the helper gets its message after the starting thread was idle.
  run aHelperThatComesLateStillAnswersTest = init
    .then(look).then(passTime).then(look).then(askHelper)
    .expect(state.wait == Asleep and state.answer == Queued and invariant)
    .then(look).expect(state.wait == Started and state.answer == Given and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/event/Logging.scala:226
  run anAnswerFromThePoolEndsTheWaitTest = init
    .then(look).then(answer).then(look).then(rest)
    .expect(state.wait == Started and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/event/Logging.scala:228-238
  run theTimeEndsTheWaitTest = init
    .then(passTime).then(passTime).then(look).expect(state.wait == Asleep and invariant)
    .then(passTime).then(look).expect(state.wait == TimedOut and state.answer == Pending and invariant)

  // fraktor-added: the helper gets its message when the time is over, and is not run.
  run aHelperThatComesTooLateIsNotRunTest = init
    .then(passTime).then(passTime).then(passTime).then(askHelper).then(look)
    .expect(state.wait == TimedOut and state.answer == Queued and invariant)

  // fraktor-added: the negative control breaks the first promise.
  run mutantLookStopsAtIdleTest = init
    .then(mutantLookStopsAtIdle).expect(state.seen.gaveUpEarly and not(invariant))

  // fraktor-added: the negative control breaks the third promise.
  run mutantLookOnlySleepsTest = init
    .then(askHelper).then(mutantLookOnlySleeps).expect(state.seen.leftWork and not(invariant))

  // fraktor-added: the negative control breaks the second promise.
  run mutantLookStartsWithoutAnAnswerTest = init
    .then(passTime).then(passTime).then(passTime).then(mutantLookStartsWithoutAnAnswer)
    .expect(state.seen.startedUnanswered and not(invariant))
}
