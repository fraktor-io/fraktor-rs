// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// spec-version: 0.2.0
//
// In which order a supervised behavior is sent `PreRestart` and its failure is logged (#3961).
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/Supervision.scala:88-121, actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/Supervision.scala:162-182, actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/Supervision.scala:317-361, actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/adapter/ActorAdapter.scala:130-154
// spec: actor-typed-tests/src/test/scala/org/apache/pekko/actor/typed/SupervisionSpec.scala:399-408, actor-typed-tests/src/test/scala/org/apache/pekko/actor/typed/SupervisionSpec.scala:518-532, actor-typed-tests/src/test/scala/org/apache/pekko/actor/typed/SupervisionSpec.scala:534-554, actor-typed-tests/src/test/scala/org/apache/pekko/actor/typed/SupervisionSpec.scala:1448-1457, actor-typed-tests/src/test/scala/org/apache/pekko/actor/typed/SupervisionSpec.scala:1470-1493
// Differences: none
//
// `handleException` sends `PreRestart` first and logs what goes wrong there. `prepareRestart` logs
// the failure after that. So a logger that throws does not cost a behavior its `PreRestart`: its
// exception leaves the supervisor, and the actor stops. A supervisor that does not restart the
// behavior logs without `PreRestart`, or throws the failure again.
//
// Each action is one event, in the order in which a user sees them. The logger breaks at the
// failure of the behavior alone, which a supervisor logs at a level of its own. A failure among
// unstashed messages belongs to restart_stash_contract.qnt.
module restart_signal_log_order_contract {
  // The limit of both strategies that restart.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/Supervision.scala:339
  pure val MAX_RESTARTS: int = 1

  // The count of a log that shows none.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/Supervision.scala:100-101
  pure val NO_COUNT: int = -1

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/Supervision.scala:56-65
  type Strategy = Restarts | BacksOff | Resumes | Stops

  // What the behavior fails at.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/Supervision.scala:317-334
  type Input = AtMessage | AtSignal

  // How the behavior handles `PreRestart`.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/Supervision.scala:348-351
  type Conduct = Returns | Panics

  // What the logger does with the failure of the behavior.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/Supervision.scala:108-119
  type Logger = Writes | Breaks

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/Supervision.scala:348-361
  type Event = Started | Worked | Failed | PreRestarted | PreRestartFailureLogged | FailureLogged | LoggerBroke
    | PostStopped

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/Supervision.scala:336-355
  type Phase = NotStarted | Idle | Failing | PreRestartFailed | Signalled | Restarting | Ending | Stopped

  // fraktor-added: one record for the actor and what has been seen since its last start, message or failure.
  type State = {
    strategy: Strategy, conduct: Conduct, logger: Logger, phase: Phase, restarts: int, restartsNext: bool,
    events: List[Event], errorCount: int,
  }

  // fraktor-added: the one state variable.
  var state: State

  // fraktor-added: the actor that a walk has not started yet.
  pure val initial: State = {
    strategy: Restarts, conduct: Returns, logger: Writes, phase: NotStarted, restarts: 0, restartsNext: false,
    events: [], errorCount: NO_COUNT,
  }

  // Whether the supervisor answers a failure with a restart.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/Supervision.scala:339-355
  pure def willRestart(s: State): bool =
    (s.strategy == Restarts or s.strategy == BacksOff) and s.restarts < MAX_RESTARTS

  // Whether the supervisor throws the failure again, without a log.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/Supervision.scala:339-342
  pure def rethrows(s: State): bool = s.strategy == Restarts and s.restarts >= MAX_RESTARTS

  // fraktor-added: the next event of the actor.
  pure def seen(s: State, event: Event, phase: Phase): State =
    { ...s, events: s.events.append(event), phase: phase }

  // Only the log of a backoff shows how often the behavior has failed.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/Supervision.scala:357-361
  pure def countOf(s: State): int = if (s.strategy == BacksOff) s.restarts + 1 else NO_COUNT

  // What follows the log of the failure.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/Supervision.scala:363-393
  pure def afterLog(s: State): Phase =
    if (s.restartsNext) Restarting else if (s.strategy == Resumes) Idle else Ending

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/Supervision.scala:103-121
  pure def logged(s: State): State =
    match s.logger {
      | Writes => { ...seen(s, FailureLogged, afterLog(s)), errorCount: countOf(s) }
      | Breaks => seen(s, LoggerBroke, Ending)
    }

  // fraktor-added: the walk starts without an actor.
  action init: bool = state' = initial

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/Supervision.scala:46-66
  action startWith(strategy: Strategy, conduct: Conduct, logger: Logger): bool = all {
    state.phase == NotStarted,
    state' = seen({ ...state, strategy: strategy, conduct: conduct, logger: logger }, Started, Idle),
  }

  // fraktor-added: picks the supervisor, the behavior and the logger.
  action start: bool = {
    nondet strategy = Set(Restarts, BacksOff, Resumes, Stops).oneOf()
    nondet conduct = Set(Returns, Panics).oneOf()
    nondet logger = Set(Writes, Breaks).oneOf()
    startWith(strategy, conduct, logger)
  }

  // An actor that goes on handles its next message.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/Supervision.scala:142-146
  action work: bool = all {
    state.phase == Idle,
    state' = { ...state, events: [Worked], errorCount: NO_COUNT },
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/Supervision.scala:317-338
  action failAt(input: Input): bool = all {
    state.phase == Idle,
    state' = { ...state, events: [Failed], errorCount: NO_COUNT, phase: Failing, restartsNext: willRestart(state) },
  }

  // fraktor-added: picks what the behavior fails at.
  action failInput: bool = {
    nondet input = Set(AtMessage, AtSignal).oneOf()
    failAt(input)
  }

  // The first thing that a restart does.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/Supervision.scala:347-348
  action signalPreRestart: bool = all {
    state.phase == Failing, state.restartsNext,
    state' = seen(state, PreRestarted, if (state.conduct == Panics) PreRestartFailed else Signalled),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/Supervision.scala:349-351
  action logPreRestartFailure: bool = all {
    state.phase == PreRestartFailed,
    state' = seen(state, PreRestartFailureLogged, Signalled),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/Supervision.scala:353-361
  action logFailure: bool = all {
    state.phase == Signalled or (state.phase == Failing and not(state.restartsNext) and not(rethrows(state))),
    state' = logged(state),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/Supervision.scala:396-423
  action restart: bool = all {
    state.phase == Restarting,
    state' = { ...seen(state, Started, Idle), restarts: state.restarts + 1 },
  }

  // What leaves the supervisor stops the actor.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/Supervision.scala:341-346
  action postStop: bool = all {
    state.phase == Ending or (state.phase == Failing and rethrows(state)),
    state' = seen(state, PostStopped, Stopped),
  }

  // fraktor-added: a stopped actor ends the walk.
  action rest: bool = all {
    state.phase == Stopped,
    state' = state,
  }

  // fraktor-added: next-state relation of the model.
  action step: bool = any {
    start, work, failInput, signalPreRestart, logPreRestartFailure, logFailure, restart, postStop, rest,
  }

  // fraktor-added: negative control, the defect of #3961: the log comes before `PreRestart`.
  action mutantLogsFirst: bool = all {
    state.phase == Failing, state.restartsNext, state.logger == Writes,
    state' = seen(state, FailureLogged, Restarting),
  }

  // fraktor-added: negative control, the defect of #3961 with a logger that breaks: no `PreRestart` at all.
  action mutantLoggerCostsPreRestart: bool = all {
    state.phase == Failing, state.restartsNext, state.logger == Breaks,
    state' = seen(state, LoggerBroke, Ending),
  }

  // fraktor-added: negative control, a failure during `PreRestart` that nobody hears of.
  action mutantPreRestartFailureIsSilent: bool = all {
    state.phase == PreRestartFailed, state.logger == Writes,
    state' = seen(state, FailureLogged, Restarting),
  }

  // fraktor-added: negative control, `PreRestart` for a behavior that resumes or stops.
  action mutantSignalsWithoutRestart: bool = all {
    state.phase == Failing, state.strategy == Resumes or state.strategy == Stops,
    state' = seen(state, PreRestarted, Signalled),
  }

  // fraktor-added: negative control, `PreRestart` for a behavior that has used up its restarts.
  action mutantSignalsAtTheLimit: bool = all {
    state.phase == Failing, rethrows(state),
    state' = seen(state, PreRestarted, Ending),
  }

  // fraktor-added: walks that may take the mutant.
  action mutantStepLogsFirst: bool = any { step, mutantLogsFirst }

  // fraktor-added: walks that may take the mutant.
  action mutantStepLoggerCostsPreRestart: bool = any { step, mutantLoggerCostsPreRestart }

  // fraktor-added: walks that may take the mutant.
  action mutantStepPreRestartFailureIsSilent: bool = any { step, mutantPreRestartFailureIsSilent }

  // fraktor-added: walks that may take the mutant.
  action mutantStepSignalsWithoutRestart: bool = any { step, mutantSignalsWithoutRestart }

  // fraktor-added: walks that may take the mutant.
  action mutantStepSignalsAtTheLimit: bool = any { step, mutantSignalsAtTheLimit }

  // A restart signals before it logs, whether the logger works or not.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/Supervision.scala:348-361
  val preRestartComesFirst: bool =
    (state.restartsNext and state.events.length() >= 2 and state.events[0] == Failed)
      implies state.events[1] == PreRestarted

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/Supervision.scala:349-354
  val preRestartFailureComesNext: bool =
    (state.restartsNext and state.conduct == Panics and state.events.length() >= 3 and state.events[0] == Failed)
      implies state.events[2] == PreRestartFailureLogged

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/Supervision.scala:339-346
  val onlyARestartSignals: bool =
    not(state.restartsNext) implies state.events.indices().forall(i => state.events[i] != PreRestarted)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/Supervision.scala:339
  val restartsAreLimited: bool = state.restarts <= MAX_RESTARTS

  // fraktor-added: conjunction of the observable guarantees.
  val invariant: bool =
    and { preRestartComesFirst, preRestartFailureComesNext, onlyARestartSignals, restartsAreLimited }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed-tests/src/test/scala/org/apache/pekko/actor/typed/SupervisionSpec.scala:518-532
  run preRestartComesBeforeTheLogTest = init
    .then(startWith(Restarts, Returns, Writes))
    .then(failAt(AtMessage)).then(signalPreRestart).then(logFailure).then(restart)
    .expect(state.events == [Failed, PreRestarted, FailureLogged, Started] and state.errorCount == NO_COUNT and invariant)
    .then(work)
    .expect(state.events == [Worked] and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/Supervision.scala:348-361
  run aFailureDuringPreRestartIsLoggedFirstTest = init
    .then(startWith(BacksOff, Panics, Writes))
    .then(failAt(AtSignal)).then(signalPreRestart).then(logPreRestartFailure).then(logFailure).then(restart)
    .expect(state.events == [Failed, PreRestarted, PreRestartFailureLogged, FailureLogged, Started] and invariant)
    .expect(state.errorCount == 1)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/Supervision.scala:348-361
  run aBrokenLoggerStopsTheActorAfterPreRestartTest = init
    .then(startWith(Restarts, Returns, Breaks))
    .then(failAt(AtMessage)).then(signalPreRestart).then(logFailure).then(postStop).then(rest)
    .expect(state.events == [Failed, PreRestarted, LoggerBroke, PostStopped] and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed-tests/src/test/scala/org/apache/pekko/actor/typed/SupervisionSpec.scala:534-554
  run aRestartAtItsLimitOnlyStopsTest = init
    .then(startWith(Restarts, Returns, Writes))
    .then(failAt(AtMessage)).then(signalPreRestart).then(logFailure).then(restart)
    .then(failAt(AtMessage)).then(postStop)
    .expect(state.events == [Failed, PostStopped] and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/Supervision.scala:343-346
  run aBackoffAtItsLimitLogsAndStopsTest = init
    .then(startWith(BacksOff, Returns, Writes))
    .then(failAt(AtMessage)).then(signalPreRestart).then(logFailure).then(restart)
    .then(failAt(AtMessage)).then(logFailure).then(postStop)
    .expect(state.events == [Failed, FailureLogged, PostStopped] and state.errorCount == 2 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed-tests/src/test/scala/org/apache/pekko/actor/typed/SupervisionSpec.scala:399-408
  run aStopLogsAndStopsTest = init
    .then(startWith(Stops, Returns, Writes))
    .then(failAt(AtMessage)).then(logFailure).then(postStop)
    .expect(state.events == [Failed, FailureLogged, PostStopped] and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/Supervision.scala:173-182
  run aResumeLogsAndGoesOnTest = init
    .then(startWith(Resumes, Returns, Writes))
    .then(failAt(AtSignal)).then(logFailure)
    .expect(state.events == [Failed, FailureLogged] and invariant)
    .then(work)
    .expect(state.events == [Worked] and invariant)

  // fraktor-added: the negative control breaks the invariant.
  run bugLogsFirstTest = init.then(startWith(Restarts, Returns, Writes)).then(failAt(AtMessage)).then(mutantLogsFirst)
    .expect(not(preRestartComesFirst))

  // fraktor-added: the negative control breaks the invariant.
  run bugLoggerCostsPreRestartTest = init.then(startWith(BacksOff, Returns, Breaks)).then(failAt(AtMessage))
    .then(mutantLoggerCostsPreRestart)
    .expect(not(preRestartComesFirst))

  // fraktor-added: the negative control breaks the invariant.
  run bugPreRestartFailureIsSilentTest = init.then(startWith(Restarts, Panics, Writes)).then(failAt(AtMessage))
    .then(signalPreRestart).then(mutantPreRestartFailureIsSilent)
    .expect(not(preRestartFailureComesNext))

  // fraktor-added: the negative control breaks the invariant.
  run bugSignalsWithoutRestartTest = init.then(startWith(Stops, Returns, Writes)).then(failAt(AtMessage))
    .then(mutantSignalsWithoutRestart)
    .expect(not(onlyARestartSignals))

  // fraktor-added: the negative control breaks the invariant.
  run bugSignalsAtTheLimitTest = init.then(startWith(Restarts, Returns, Writes))
    .then(failAt(AtMessage)).then(signalPreRestart).then(logFailure).then(restart)
    .then(failAt(AtMessage)).then(mutantSignalsAtTheLimit)
    .expect(not(onlyARestartSignals))
}
