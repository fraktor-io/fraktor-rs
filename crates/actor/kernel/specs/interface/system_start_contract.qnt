// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// spec-version: 0.2.0
//
// The start of an actor system, as a configured logger and the creator of the system see it. The
// guardians start before the loggers, so a logger can ask `/user` while the start waits for it.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: actor/src/main/scala/org/apache/pekko/actor/ActorSystem.scala:1088-1112, actor/src/main/scala/org/apache/pekko/actor/ActorRefProvider.scala:565-628, actor/src/main/scala/org/apache/pekko/event/Logging.scala:124-242
// spec: actor-tests/src/test/scala/org/apache/pekko/actor/ActorSystemDispatcherSpec.scala:144-164
// Differences: none.
//
// The system has one logger. If it `asks`, it answers the start only after `/user` has answered it, so
// a `/user` that does not run yet lets the start fail. A step lets the system do all that it can do.
//
// Left out: the order in which the actors of a pool run, the library extensions, and a start that
// fails for another reason (`actor_system_creation_contract.qnt`).
module system_start_contract {
  // What there is to see before the start.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorSystem.scala:1088-1112
  pure val NOTHING: Seen = { started: false, answered: false, listens: false, ended: false }

  // `given` is a `/user` that the creator passes as `Props`, `asks` a logger that asks `/user` first,
  // and `logsDeadLetters` is `log-dead-letters`.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorSystem.scala:827-834
  type Settings = { given: bool, asks: bool, logsDeadLetters: bool }

  // Whether the constructor has returned a system, `/user` has answered the logger before that, the
  // system finds `/system/deadLetterListener`, and `whenTerminated` has completed.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorSystem.scala:1088-1112
  type Seen = { started: bool, answered: bool, listens: bool, ended: bool }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorSystem.scala:1088-1112
  type State = { settings: Settings, seen: Seen }

  // fraktor-added: the one state variable.
  var state: State

  // What a start shows whose `/user` runs, or does not run, while the loggers start. The start waits
  // for the answer of each logger, and fails without it.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/event/Logging.scala:222-238
  pure def startedIn(settings: Settings, runs: bool): Seen =
    if (settings.asks and not(runs)) NOTHING
    else { started: true, answered: settings.asks, listens: settings.logsDeadLetters, ended: false }

  // fraktor-added: the start of a named run.
  action initWith(settings: Settings): bool = state' = { settings: settings, seen: NOTHING }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorSystem.scala:827-834
  action init: bool = {
    nondet given = Set(true, false).oneOf()
    nondet asks = Set(true, false).oneOf()
    nondet logsDeadLetters = Set(true, false).oneOf()
    initWith({ given: given, asks: asks, logsDeadLetters: logsDeadLetters })
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorSystem.scala:1088-1112
  action start: bool = all {
    not(state.seen.started),
    state' = { ...state, seen: startedIn(state.settings, true) },
  }

  // A system that has ended may be told so again, which changes nothing.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorSystem.scala:1120-1148
  action terminate: bool = all {
    state.seen.started,
    state' = { ...state, seen: { ...state.seen, listens: false, ended: true } },
  }

  // fraktor-added: next-state relation of the model.
  action step: bool = any { start, terminate }

  // fraktor-added: negative control, a given `/user` that starts after the loggers.
  action mutantGivenUserStartsLast: bool = all {
    not(state.seen.started),
    state.settings.given,
    state.settings.asks,
    state' = { ...state, seen: startedIn(state.settings, false) },
  }

  // fraktor-added: next-state relation with `mutantGivenUserStartsLast`.
  action mutantGivenUserStartsLastStep: bool = any { start, terminate, mutantGivenUserStartsLast }

  // fraktor-added: negative control, a start that does not wait for its logger.
  action mutantStartWaitsForNoLogger: bool = all {
    not(state.seen.started),
    state.settings.asks,
    state' = { ...state, seen: { ...startedIn(state.settings, true), answered: false } },
  }

  // fraktor-added: next-state relation with `mutantStartWaitsForNoLogger`.
  action mutantStartWaitsForNoLoggerStep: bool = any { start, terminate, mutantStartWaitsForNoLogger }

  // fraktor-added: negative control, a listener that starts whatever `log-dead-letters` says.
  action mutantListenerAlwaysStarts: bool = all {
    not(state.seen.started),
    not(state.settings.logsDeadLetters),
    state' = { ...state, seen: { ...startedIn(state.settings, true), listens: true } },
  }

  // fraktor-added: next-state relation with `mutantListenerAlwaysStarts`.
  action mutantListenerAlwaysStartsStep: bool = any { start, terminate, mutantListenerAlwaysStarts }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/event/Logging.scala:222-238
  val startWaitsForTheLogger: bool = state.seen.started implies state.seen.answered == state.settings.asks

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorSystem.scala:1099-1100
  val listenerFollowsTheSetting: bool = state.seen.listens implies state.settings.logsDeadLetters

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorSystem.scala:1120-1148
  val onlyAStartedSystemEnds: bool = state.seen.ended implies state.seen.started

  // fraktor-added: entry point for bounded verification.
  val invariant: bool = and { startWaitsForTheLogger, listenerFollowsTheSetting, onlyAStartedSystemEnds }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorRefProvider.scala:620-628
  run aLoggerIsAnsweredByAGivenUserTest = initWith({ given: true, asks: true, logsDeadLetters: true })
    .then(start).expect(state.seen == { started: true, answered: true, listens: true, ended: false } and invariant)
    .then(terminate).expect(state.seen.ended and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorRefProvider.scala:620-628
  run aLoggerIsAnsweredByTheBuiltInUserTest = initWith({ given: false, asks: true, logsDeadLetters: true })
    .then(start).expect(state.seen.started and state.seen.answered and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorSystem.scala:1099-1100
  run noListenerWithoutDeadLetterLogsTest = initWith({ given: false, asks: false, logsDeadLetters: false })
    .then(start).expect(state.seen.started and not(state.seen.listens) and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorSystem.scala:1120-1148
  run aSecondTerminateChangesNothingTest = initWith({ given: false, asks: true, logsDeadLetters: true })
    .then(start).then(terminate)
    .expect(state.seen == { started: true, answered: true, listens: false, ended: true } and invariant)
    .then(terminate)
    .expect(state.seen == { started: true, answered: true, listens: false, ended: true } and invariant)

  // fraktor-added: each negative control ends elsewhere than the rule that it breaks.
  run mutantsPartFromTheRulesTest = initWith({ given: true, asks: true, logsDeadLetters: false })
    .then(mutantGivenUserStartsLast).expect(not(state.seen.started))
    .then(mutantStartWaitsForNoLogger).expect(not(startWaitsForTheLogger))
    .then(initWith({ given: true, asks: true, logsDeadLetters: false }))
    .then(mutantListenerAlwaysStarts).expect(not(listenerFollowsTheSetting))
}
