// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// spec-version: 0.2.0
//
// What a system writes to its own log for its scheduler, for the tasks of its dispatchers and for uncaught failures,
// when it asks the logging filter first, and the source that it names to both.
//
// - The timeout of the scheduler's `close` is thrown, not logged, so the default dispatcher publishes it in its
//   own name, without the filter.
// - A failure of a task is published once, without the filter, by the invocation around the task and in its name.
//   That holds for a task of any pool, for a round of a repeating task, and for a listener of a circuit breaker.
// - A log handler that throws on that event ends the task, and the handler of the thread logs the throw as an uncaught
//   error, for which it asks the filter. A pool of threads puts a new thread in the place of one that ends so.
// - An executor that does not take a listener of a circuit breaker ends the notification, and no later listener is
//   handed over. The refusal goes to the caller of the breaker and nobody logs it. Without a caller the task of the
//   reset timer fails with it, and the callback of a call reports it: to the executor of the breaker for a call without
//   a timeout, and to `parasitic`, which has no log, for a call with one.
// - `parasitic` runs a round without a delay and a listener of a circuit breaker on the thread that schedules or
//   notifies. It keeps their failure from the caller, so the caller goes on: the scheduler books no further round, and
//   the breaker hands over the next listener.
//
// The thread of a fork-join pool belongs to the JDK, so the model does not tell whether a new one comes.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: actor/src/main/scala/org/apache/pekko/actor/ActorSystem.scala:987-996
// impl: actor/src/main/scala/org/apache/pekko/actor/LightArrayRevolverScheduler.scala:63-91
// impl: actor/src/main/scala/org/apache/pekko/actor/LightArrayRevolverScheduler.scala:186-206
// impl: actor/src/main/scala/org/apache/pekko/actor/LightArrayRevolverScheduler.scala:307-330
// impl: actor/src/main/scala/org/apache/pekko/actor/LightArrayRevolverScheduler.scala:143-240
// impl: actor/src/main/scala/org/apache/pekko/dispatch/AbstractDispatcher.scala:55-64
// impl: actor/src/main/scala/org/apache/pekko/dispatch/AbstractDispatcher.scala:220-224
// impl: actor/src/main/scala/org/apache/pekko/dispatch/ThreadPoolBuilder.scala:235-261
// impl: actor/src/main/scala/org/apache/pekko/dispatch/ForkJoinExecutorConfigurator.scala:82-96
// impl: actor/src/main/scala/org/apache/pekko/dispatch/affinity/AffinityPool.scala:188-308
// impl: actor/src/main/scala/org/apache/pekko/pattern/CircuitBreaker.scala:445-456
// impl: actor/src/main/scala/org/apache/pekko/pattern/CircuitBreaker.scala:651-725
// impl: actor/src/main/scala/org/apache/pekko/pattern/CircuitBreaker.scala:786-900
// impl: actor/src/main/scala/org/apache/pekko/pattern/CircuitBreaker.scala:1052-1065
// spec: actor-tests/src/test/scala/org/apache/pekko/event/LoggerSpec.scala:210-216
// Differences: none.
module system_log_filter_contract {
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/dispatch/AbstractDispatcher.scala:220-224
  pure val PUBLISHED_DIRECTLY: Set[Line] = Set(CloseTimedOut, InvocationFailed, FailureReported)

  // The thread that ran the work is gone once its log handler has thrown.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/dispatch/ThreadPoolBuilder.scala:235-261
  pure val ENDS_ITS_THREAD: Set[Work] = Set(ThreadPoolTask, PinnedTask, AffinityTask)

  // fraktor-added: the filter of the mutants, which refuses every level.
  pure val NOTHING: Allowed = { errors: false, warnings: false, infos: false }

  // fraktor-added: the filter of the mutants whose line has the wrong source, which lets every level pass.
  pure val EVERYTHING: Allowed = { errors: true, warnings: true, infos: true }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/LightArrayRevolverScheduler.scala:63-323
  type Line =
    | TickRaised
    | TaskFailed
    | ThreadFailed
    | ThreadReplaced
    | ThreadNotReplaced
    | Uncaught
    | CloseTimedOut
    | InvocationFailed
    | FailureReported

  // Work that fails on a thread of a dispatcher.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/dispatch/AbstractDispatcher.scala:55-64
  type Work = ThreadPoolTask | ForkJoinTask | PinnedTask | AffinityTask | RepeatingRound | BreakerListener

  // Who notifies the listeners of a circuit breaker when the executor does not take the first of them.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/pattern/CircuitBreaker.scala:445-853
  type Notifier = ByFail | BySucceed | ByRefusedCall | ByResetTimer | ByUntimedCall | ByTimedCall

  // Work that fails in `parasitic`, on the thread that hands it over.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/LightArrayRevolverScheduler.scala:143-227
  type InPlace = RoundInPlace | ListenerInPlace

  // fraktor-added: a ghost for the last action.
  type Deed = Other | Fails(Work) | FailsInPlace(InPlace) | Refuses(Notifier)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/event/Logging.scala:1573-1578
  type Level = ErrorLevel | WarningLevel | InfoLevel

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/event/Logging.scala:1573-1578
  type Allowed = { errors: bool, warnings: bool, infos: bool }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorSystem.scala:992-994
  type Source = SystemSource | DispatcherSource | InvocationSource

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/LightArrayRevolverScheduler.scala:186-323
  type Phase = NotStarted | Open | Threadless | Ended | EndedLate

  // Each field but the first two is about the last action. `asked` and `lines` are what it asked the filter and
  // published, both from `sources`. `isReplaced` says that a thread of `ENDS_ITS_THREAD` has a successor. `rounds` counts the rounds that its
  // repeating task has run. `offered` counts the listeners that the executor was asked to take. `isTold` says that the
  // caller of the breaker or of the scheduler got a failure. `did` is a ghost.
  // fraktor-added: one record for what a user can see.
  type State = {
    phase: Phase, allowed: Allowed, asked: List[Level], lines: List[Line], sources: Set[Source],
    isReplaced: bool, rounds: int, offered: int, isTold: bool, did: Deed
  }

  // fraktor-added: the one state variable.
  var state: State

  // fraktor-added: no system has started.
  pure val initial: State = {
    phase: NotStarted, allowed: NOTHING, asked: [], lines: [], sources: Set(), isReplaced: false, rounds: 0, offered: 0,
    isTold: false, did: Other,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/LightArrayRevolverScheduler.scala:81-319
  pure def levelOf(line: Line): Level =
    match line {
      | TickRaised => WarningLevel
      | ThreadReplaced => InfoLevel
      | TaskFailed => ErrorLevel
      | ThreadFailed => ErrorLevel
      | ThreadNotReplaced => ErrorLevel
      | Uncaught => ErrorLevel
      | CloseTimedOut => ErrorLevel
      | InvocationFailed => ErrorLevel
      | FailureReported => ErrorLevel
    }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/event/Logging.scala:1573-1578
  pure def isEnabled(allowed: Allowed, level: Level): bool =
    match level {
      | ErrorLevel => allowed.errors
      | WarningLevel => allowed.warnings
      | InfoLevel => allowed.infos
    }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/dispatch/AbstractDispatcher.scala:55-224
  pure def sourceOf(line: Line): Source =
    if (line == InvocationFailed) InvocationSource
    else if (line.in(Set(CloseTimedOut, FailureReported))) DispatcherSource
    else SystemSource

  // fraktor-added: one of `candidates` was published.
  pure def isPublished(lines: List[Line], candidates: Set[Line]): bool =
    lines.indices().exists(i => lines[i].in(candidates))

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/event/Logging.scala:1238
  pure def write(s: State, line: Line, unasked: Set[Line]): State = {
    val named = { ...s, sources: s.sources.union(Set(sourceOf(line))) }
    if (line.in(unasked)) { ...named, lines: s.lines.append(line) }
    else {
      ...named,
      asked: s.asked.append(levelOf(line)),
      lines: if (isEnabled(s.allowed, levelOf(line))) s.lines.append(line) else s.lines,
    }
  }

  // fraktor-added: the state after an action that writes `written` in this order.
  pure def after(s: State, phase: Phase, written: List[Line], unasked: Set[Line]): State =
    written.foldl(
      { ...initial, phase: phase, allowed: s.allowed },
      (done, line) => write(done, line, unasked)
    )

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/LightArrayRevolverScheduler.scala:63-91
  pure def started(allowed: Allowed, isTickRaised: bool, unasked: Set[Line]): State =
    after({ ...initial, allowed: allowed }, Open, if (isTickRaised) [TickRaised] else [], unasked)

  // The state after `work` failed on a thread of a dispatcher.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/dispatch/AbstractDispatcher.scala:55-64
  pure def workFailed(s: State, work: Work, isHandlerBroken: bool): State = {
    ...after(s, s.phase, if (isHandlerBroken) [InvocationFailed, Uncaught] else [InvocationFailed], PUBLISHED_DIRECTLY),
    isReplaced: isHandlerBroken and work.in(ENDS_ITS_THREAD),
    rounds: if (work == RepeatingRound) 1 else 0,
    offered: if (work == BreakerListener) 1 else 0,
    did: Fails(work),
  }

  // The state after `work` failed in `parasitic`. The breaker has two listeners, and the first one fails.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/pattern/CircuitBreaker.scala:786-795
  pure def workFailedInPlace(s: State, work: InPlace): State = {
    ...after(s, s.phase, [], PUBLISHED_DIRECTLY),
    rounds: if (work == RoundInPlace) 1 else 0,
    offered: if (work == ListenerInPlace) 2 else 0,
    did: FailsInPlace(work),
  }

  // What is written when the executor does not take a listener.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/pattern/CircuitBreaker.scala:445-853
  pure def refusalWritten(by: Notifier): List[Line] =
    match by {
      | ByFail => []
      | BySucceed => []
      | ByRefusedCall => []
      | ByResetTimer => [InvocationFailed]
      | ByUntimedCall => [FailureReported]
      | ByTimedCall => []
    }

  // The state after the executor did not take the first of two listeners.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/pattern/CircuitBreaker.scala:651-795
  pure def listenerRefused(s: State, by: Notifier): State = {
    ...after(s, s.phase, refusalWritten(by), PUBLISHED_DIRECTLY),
    offered: 1,
    isTold: by.in(Set(ByFail, BySucceed, ByRefusedCall)),
    did: Refuses(by),
  }

  // fraktor-added: no system has started.
  action init: bool = state' = initial

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorSystem.scala:987-996
  action start(errors: bool, warnings: bool, infos: bool, isTickRaised: bool): bool = all {
    state.phase == NotStarted,
    state' = started({ errors: errors, warnings: warnings, infos: infos }, isTickRaised, PUBLISHED_DIRECTLY),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorSystem.scala:875-880
  action failRun: bool = all {
    state.phase.in(Set(Open, Threadless)),
    state' = after(state, state.phase, [Uncaught], PUBLISHED_DIRECTLY),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/LightArrayRevolverScheduler.scala:307-330
  action failThread: bool = all {
    state.phase == Open,
    state' = after(state, Open, [ThreadFailed, ThreadReplaced, Uncaught], PUBLISHED_DIRECTLY),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/LightArrayRevolverScheduler.scala:307-330
  action failLastThread: bool = all {
    state.phase == Open,
    state' = after(state, Threadless, [ThreadFailed, ThreadReplaced, ThreadNotReplaced, Uncaught], PUBLISHED_DIRECTLY),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/LightArrayRevolverScheduler.scala:199-206
  action end: bool = all {
    state.phase.in(Set(Open, Threadless)),
    state' = after(state, Ended, [], PUBLISHED_DIRECTLY),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/LightArrayRevolverScheduler.scala:190-197
  action endWithAFailingTask: bool = all {
    state.phase == Open,
    state' = after(state, Ended, [TaskFailed], PUBLISHED_DIRECTLY),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/LightArrayRevolverScheduler.scala:199
  action endWithATaskThatRunsOn: bool = all {
    state.phase == Open,
    state' = after(state, EndedLate, [CloseTimedOut], PUBLISHED_DIRECTLY),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/dispatch/AbstractDispatcher.scala:55-64
  action failWork(work: Work, isHandlerBroken: bool): bool = all {
    state.phase == Open,
    state' = workFailed(state, work, isHandlerBroken),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/LightArrayRevolverScheduler.scala:143-227
  action failInPlace(inPlace: InPlace): bool = all {
    state.phase == Open,
    state' = workFailedInPlace(state, inPlace),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/pattern/CircuitBreaker.scala:651-795
  action refuseListener(by: Notifier): bool = all {
    state.phase == Open,
    state' = listenerRefused(state, by),
  }

  // fraktor-added: the system is dropped, and the walk may start another one.
  action release: bool = all {
    state.phase.in(Set(Ended, EndedLate)),
    state' = initial,
  }

  // fraktor-added: next-state relation of the model.
  action step: bool = {
    nondet errors = Bool.oneOf()
    nondet warnings = Bool.oneOf()
    nondet infos = Bool.oneOf()
    nondet isTickRaised = Bool.oneOf()
    nondet work =
      Set(ThreadPoolTask, ForkJoinTask, PinnedTask, AffinityTask, RepeatingRound, BreakerListener).oneOf()
    nondet isHandlerBroken = Bool.oneOf()
    nondet inPlace = Set(RoundInPlace, ListenerInPlace).oneOf()
    nondet by = Set(ByFail, BySucceed, ByRefusedCall, ByResetTimer, ByUntimedCall, ByTimedCall).oneOf()
    any {
      start(errors, warnings, infos, isTickRaised),
      failRun,
      failThread,
      failLastThread,
      end,
      endWithAFailingTask,
      endWithATaskThatRunsOn,
      failWork(work, isHandlerBroken),
      failInPlace(inPlace),
      refuseListener(by),
      release,
    }
  }

  // fraktor-added: the walks of `step` in which only work of the dispatchers and listeners fail, close together.
  action workStep: bool = {
    nondet errors = Bool.oneOf()
    nondet work =
      Set(ThreadPoolTask, ForkJoinTask, PinnedTask, AffinityTask, RepeatingRound, BreakerListener).oneOf()
    nondet isHandlerBroken = Bool.oneOf()
    nondet inPlace = Set(RoundInPlace, ListenerInPlace).oneOf()
    nondet by = Set(ByFail, BySucceed, ByRefusedCall, ByResetTimer, ByUntimedCall, ByTimedCall).oneOf()
    any {
      start(errors, false, false, false),
      failWork(work, isHandlerBroken),
      failInPlace(inPlace),
      refuseListener(by),
    }
  }

  // fraktor-added: the start of the mutants, right by itself, with a filter that refuses every level.
  action mutantStartRefusing: bool = all {
    state.phase == NotStarted,
    state' = started(NOTHING, false, PUBLISHED_DIRECTLY),
  }

  // fraktor-added: negative control, the warning of the raised tick does not ask the filter.
  action mutantTickRaisedUnasked: bool = all {
    state.phase == NotStarted,
    state' = started(NOTHING, true, PUBLISHED_DIRECTLY.union(Set(TickRaised))),
  }

  // fraktor-added: negative control, the failure of a task on close does not ask the filter.
  action mutantTaskFailedUnasked: bool = all {
    state.phase == Open,
    state' = after(state, Ended, [TaskFailed], PUBLISHED_DIRECTLY.union(Set(TaskFailed))),
  }

  // fraktor-added: negative control, the failure of the thread does not ask the filter.
  action mutantThreadFailedUnasked: bool = all {
    state.phase == Open,
    state' = after(state, Open, [ThreadFailed, ThreadReplaced, Uncaught], PUBLISHED_DIRECTLY.union(Set(ThreadFailed))),
  }

  // fraktor-added: negative control, the line on the new thread does not ask the filter.
  action mutantThreadReplacedUnasked: bool = all {
    state.phase == Open,
    state' =
      after(state, Open, [ThreadFailed, ThreadReplaced, Uncaught], PUBLISHED_DIRECTLY.union(Set(ThreadReplaced))),
  }

  // fraktor-added: negative control, the line on the thread that cannot start does not ask the filter.
  action mutantThreadNotReplacedUnasked: bool = all {
    state.phase == Open,
    state' = after(
      state,
      Threadless,
      [ThreadFailed, ThreadReplaced, ThreadNotReplaced, Uncaught],
      PUBLISHED_DIRECTLY.union(Set(ThreadNotReplaced))
    ),
  }

  // fraktor-added: negative control, the handler of uncaught failures does not ask the filter.
  action mutantUncaughtUnasked: bool = all {
    state.phase == Open,
    state' = after(state, Open, [Uncaught], PUBLISHED_DIRECTLY.union(Set(Uncaught))),
  }

  // fraktor-added: negative control, the timeout of `close` is logged like any other error.
  action mutantCloseTimedOutAsked: bool = all {
    state.phase == Open,
    state' = after(state, EndedLate, [CloseTimedOut], Set()),
  }

  // fraktor-added: the start of the mutants whose line has the wrong source, right by itself.
  action mutantStartAllowing: bool = all {
    state.phase == NotStarted,
    state' = started(EVERYTHING, false, PUBLISHED_DIRECTLY),
  }

  // fraktor-added: negative control, the warning of the raised tick names the dispatcher.
  action mutantTickRaisedByDispatcher: bool = all {
    state.phase == NotStarted,
    state' = { ...started(EVERYTHING, true, PUBLISHED_DIRECTLY), sources: Set(SystemSource, DispatcherSource) },
  }

  // fraktor-added: negative control, the filter is asked about the failure of a task in the name of the dispatcher.
  action mutantTaskFailedAskedByDispatcher: bool = all {
    state.phase == Open,
    state' = { ...after(state, Ended, [TaskFailed], PUBLISHED_DIRECTLY), sources: Set(DispatcherSource) },
  }

  // fraktor-added: negative control, a line on the failure of the thread names the dispatcher.
  action mutantThreadFailedByDispatcher: bool = all {
    state.phase == Open,
    state' = {
      ...after(state, Open, [ThreadFailed, ThreadReplaced, Uncaught], PUBLISHED_DIRECTLY),
      sources: Set(SystemSource, DispatcherSource)
    },
  }

  // fraktor-added: negative control, the timeout of `close` names the system.
  action mutantCloseTimedOutBySystem: bool = all {
    state.phase == Open,
    state' = { ...after(state, EndedLate, [CloseTimedOut], PUBLISHED_DIRECTLY), sources: Set(SystemSource) },
  }

  // fraktor-added: negative control, the throw of the log handler ends with the thread, and nobody logs it.
  action mutantUncaughtIsLost: bool = all {
    state.phase == Open,
    state' = { ...workFailed(state, ThreadPoolTask, true), asked: [], sources: Set(InvocationSource) },
  }

  // fraktor-added: negative control, the round logs its failure, and the invocation around it logs the throw of the handler.
  action mutantRoundIsLoggedTwice: bool = all {
    state.phase == Open,
    state' = {
      ...after(state, Open, [InvocationFailed, InvocationFailed, Uncaught], PUBLISHED_DIRECTLY),
      rounds: 1,
    },
  }

  // fraktor-added: negative control, a repeating task runs again after a round that failed.
  action mutantRoundGoesOn: bool = all {
    state.phase == Open,
    state' = { ...workFailed(state, RepeatingRound, true), rounds: 2 },
  }

  // fraktor-added: negative control, the dispatcher reports the failure of a listener, and the throw of the handler is lost.
  action mutantListenerIsReported: bool = all {
    state.phase == Open,
    state' = { ...after(state, Open, [FailureReported], PUBLISHED_DIRECTLY), offered: 1, did: Fails(BreakerListener) },
  }

  // fraktor-added: negative control, the failure of a listener in `parasitic` ends the notification and goes to the caller.
  action mutantListenerFailsItsCaller: bool = all {
    state.phase == Open,
    state' = { ...workFailedInPlace(state, ListenerInPlace), offered: 1, isTold: true },
  }

  // fraktor-added: negative control, the failure of a round in `parasitic` goes to the caller of the scheduler.
  action mutantRoundFailsItsCaller: bool = all {
    state.phase == Open,
    state' = { ...workFailedInPlace(state, RoundInPlace), isTold: true },
  }

  // fraktor-added: negative control, the listener behind the refused one is handed over.
  action mutantLaterListenersRun: bool = all {
    state.phase == Open,
    state' = { ...listenerRefused(state, ByFail), offered: 2 },
  }

  // fraktor-added: negative control, the executor reports the refusal that the caller of the breaker shall get.
  action mutantRefusalIsReported: bool = all {
    state.phase == Open,
    state' = { ...listenerRefused(state, ByFail), lines: [FailureReported], sources: Set(DispatcherSource), isTold: false },
  }

  // fraktor-added: the walks of `mutantTickRaisedUnasked`.
  action mutantStepTickRaisedUnasked: bool = any { mutantTickRaisedUnasked, end, release }

  // fraktor-added: the walks of `mutantTaskFailedUnasked`.
  action mutantStepTaskFailedUnasked: bool = any { mutantStartRefusing, mutantTaskFailedUnasked, release }

  // fraktor-added: the walks of `mutantThreadFailedUnasked`.
  action mutantStepThreadFailedUnasked: bool = any { mutantStartRefusing, mutantThreadFailedUnasked }

  // fraktor-added: the walks of `mutantThreadReplacedUnasked`.
  action mutantStepThreadReplacedUnasked: bool = any { mutantStartRefusing, mutantThreadReplacedUnasked }

  // fraktor-added: the walks of `mutantThreadNotReplacedUnasked`.
  action mutantStepThreadNotReplacedUnasked: bool = any { mutantStartRefusing, mutantThreadNotReplacedUnasked, end, release }

  // fraktor-added: the walks of `mutantUncaughtUnasked`.
  action mutantStepUncaughtUnasked: bool = any { mutantStartRefusing, mutantUncaughtUnasked }

  // fraktor-added: the walks of `mutantCloseTimedOutAsked`.
  action mutantStepCloseTimedOutAsked: bool = any { mutantStartRefusing, mutantCloseTimedOutAsked, release }

  // fraktor-added: the walks of `mutantTickRaisedByDispatcher`.
  action mutantStepTickRaisedByDispatcher: bool = any { mutantTickRaisedByDispatcher, end, release }

  // fraktor-added: the walks of `mutantTaskFailedAskedByDispatcher`.
  action mutantStepTaskFailedAskedByDispatcher: bool =
    any { mutantStartRefusing, mutantTaskFailedAskedByDispatcher, release }

  // fraktor-added: the walks of `mutantThreadFailedByDispatcher`.
  action mutantStepThreadFailedByDispatcher: bool = any { mutantStartAllowing, mutantThreadFailedByDispatcher }

  // fraktor-added: the walks of `mutantCloseTimedOutBySystem`.
  action mutantStepCloseTimedOutBySystem: bool = any { mutantStartRefusing, mutantCloseTimedOutBySystem, release }

  // fraktor-added: the walks of `mutantUncaughtIsLost`.
  action mutantStepUncaughtIsLost: bool = any { mutantStartRefusing, mutantUncaughtIsLost }

  // fraktor-added: the walks of `mutantRoundIsLoggedTwice`.
  action mutantStepRoundIsLoggedTwice: bool = any { mutantStartRefusing, mutantRoundIsLoggedTwice }

  // fraktor-added: the walks of `mutantRoundGoesOn`.
  action mutantStepRoundGoesOn: bool = any { mutantStartRefusing, mutantRoundGoesOn }

  // fraktor-added: the walks of `mutantListenerIsReported`.
  action mutantStepListenerIsReported: bool = any { mutantStartRefusing, mutantListenerIsReported }

  // fraktor-added: the walks of `mutantListenerFailsItsCaller`.
  action mutantStepListenerFailsItsCaller: bool = any { mutantStartRefusing, mutantListenerFailsItsCaller }

  // fraktor-added: the walks of `mutantRoundFailsItsCaller`.
  action mutantStepRoundFailsItsCaller: bool = any { mutantStartRefusing, mutantRoundFailsItsCaller }

  // fraktor-added: the walks of `mutantLaterListenersRun`.
  action mutantStepLaterListenersRun: bool = any { mutantStartRefusing, mutantLaterListenersRun }

  // fraktor-added: the walks of `mutantRefusalIsReported`.
  action mutantStepRefusalIsReported: bool = any { mutantStartRefusing, mutantRefusalIsReported }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/event/Logging.scala:1238
  val refusedIsNotPublished: bool = state.lines.indices().forall(i =>
    or {
      state.lines[i].in(PUBLISHED_DIRECTLY),
      isEnabled(state.allowed, levelOf(state.lines[i])),
    }
  )

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/event/Logging.scala:1238
  val loggedAsksOnceEach: bool =
    state.lines.select(line => not(line.in(PUBLISHED_DIRECTLY))).length() ==
      state.asked.select(level => isEnabled(state.allowed, level)).length()

  // A failure of a task is published once.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/dispatch/AbstractDispatcher.scala:55-64
  val aTaskFailsOnce: bool = state.lines.select(line => line == InvocationFailed).length() <= 1

  // No thread ends without a question for the line on what ended it.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorSystem.scala:875-880
  val noThreadEndsInSilence: bool = state.isReplaced implies state.asked == [ErrorLevel]

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/LightArrayRevolverScheduler.scala:143-240
  val aFailedRoundIsTheLast: bool = state.rounds <= 1

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/pattern/CircuitBreaker.scala:786-795
  val aRefusalEndsTheNotification: bool = state.did != FailsInPlace(ListenerInPlace) implies state.offered <= 1

  // Nobody but `parasitic` hears of a failure there.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/pattern/CircuitBreaker.scala:786-795
  val aFailureInPlaceStaysThere: bool = match state.did {
    | FailsInPlace(work) => and {
        not(state.isTold),
        state.lines == [],
        state.asked == [],
        work == ListenerInPlace implies state.offered == 2,
      }
    | _ => true
  }

  // The dispatcher reports for the callback of a call only, and nobody logs what a caller has been told.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/pattern/CircuitBreaker.scala:445-853
  val theCallerIsToldAlone: bool = and {
    state.isTold implies state.lines == [] and state.asked == [],
    state.lines.indices().exists(i => state.lines[i] == FailureReported) implies state.did == Refuses(ByUntimedCall),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/dispatch/AbstractDispatcher.scala:220-224
  val timeoutIsPublishedUnasked: bool =
    state.phase == EndedLate implies (state.lines == [CloseTimedOut] and state.asked == [])

  // The system asks the filter for each line of its own, and nobody else asks.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorSystem.scala:992-994
  val sourceIsTheWriter: bool = and {
    SystemSource.in(state.sources) iff state.asked != [],
    DispatcherSource.in(state.sources) iff isPublished(state.lines, Set(CloseTimedOut, FailureReported)),
    InvocationSource.in(state.sources) iff isPublished(state.lines, Set(InvocationFailed)),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/event/Logging.scala:1238
  val invariant: bool = and {
    refusedIsNotPublished,
    loggedAsksOnceEach,
    timeoutIsPublishedUnasked,
    sourceIsTheWriter,
    aTaskFailsOnce,
    noThreadEndsInSilence,
    aFailedRoundIsTheLast,
    aRefusalEndsTheNotification,
    aFailureInPlaceStaysThere,
    theCallerIsToldAlone,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/event/LoggerSpec.scala:210-216
  run refusedTest = init
    .then(start(false, false, false, true)).expect(state.lines == [] and state.asked == [WarningLevel] and invariant)
    .then(failRun).expect(state.lines == [] and state.asked == [ErrorLevel] and invariant)
    .then(failThread)
    .expect(state.lines == [] and state.asked == [ErrorLevel, InfoLevel, ErrorLevel] and invariant)
    .then(endWithAFailingTask).expect(state.lines == [] and state.asked == [ErrorLevel] and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/LightArrayRevolverScheduler.scala:307-330
  run allowedTest = init
    .then(start(true, true, true, true)).expect(state.lines == [TickRaised] and invariant)
    .then(failRun).expect(state.lines == [Uncaught] and invariant)
    .then(failThread).expect(state.lines == [ThreadFailed, ThreadReplaced, Uncaught] and invariant)
    .then(failLastThread)
    .expect(state.lines == [ThreadFailed, ThreadReplaced, ThreadNotReplaced, Uncaught] and invariant)
    .then(end).expect(state.lines == [] and state.asked == [] and invariant)
    .then(release)
    .then(start(true, false, false, true)).expect(state.lines == [] and invariant)
    .then(endWithAFailingTask).expect(state.lines == [TaskFailed] and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/dispatch/AbstractDispatcher.scala:220-224
  run closeTimeoutTest = init
    .then(start(false, false, false, false))
    .then(endWithATaskThatRunsOn).expect(state.lines == [CloseTimedOut] and state.asked == [] and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorSystem.scala:992-994
  run sourceTest = init
    .then(start(true, false, true, true)).expect(state.lines == [] and state.sources == Set(SystemSource) and invariant)
    .then(failRun).expect(state.sources == Set(SystemSource) and invariant)
    .then(failLastThread).expect(state.sources == Set(SystemSource) and invariant)
    .then(end).expect(state.sources == Set() and invariant)
    .then(release)
    .then(start(true, true, true, true)).expect(state.sources == Set(SystemSource) and invariant)
    .then(endWithAFailingTask).expect(state.sources == Set(SystemSource) and invariant)
    .then(release)
    .then(start(true, true, true, false)).expect(state.sources == Set() and invariant)
    .then(endWithATaskThatRunsOn).expect(state.sources == Set(DispatcherSource) and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/dispatch/AbstractDispatcher.scala:55-64
  run failingWorkTest = init
    .then(start(true, false, false, false))
    .then(failWork(ThreadPoolTask, false))
    .expect(state.lines == [InvocationFailed] and state.asked == [] and not(state.isReplaced) and invariant)
    .then(failWork(PinnedTask, true))
    .expect(state.lines == [InvocationFailed, Uncaught] and state.isReplaced and invariant)
    .expect(state.sources == Set(InvocationSource, SystemSource))
    .then(failWork(ForkJoinTask, true)).expect(state.lines == [InvocationFailed, Uncaught] and invariant)
    .then(failWork(RepeatingRound, true))
    .expect(state.lines == [InvocationFailed, Uncaught] and state.rounds == 1 and invariant)
    .then(failWork(BreakerListener, true)).expect(state.lines == [InvocationFailed, Uncaught] and invariant)

  // The handler of uncaught failures asks the filter, and the invocation does not.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorSystem.scala:875-880
  run refusedUncaughtTest = init
    .then(start(false, true, true, false))
    .then(failWork(AffinityTask, true))
    .expect(state.lines == [InvocationFailed] and state.asked == [ErrorLevel] and state.isReplaced and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/LightArrayRevolverScheduler.scala:143-227
  run failingInPlaceTest = init
    .then(start(true, true, true, false))
    .then(failInPlace(RoundInPlace))
    .expect(not(state.isTold) and state.rounds == 1 and state.lines == [] and invariant)
    .then(failInPlace(ListenerInPlace))
    .expect(not(state.isTold) and state.offered == 2 and state.lines == [] and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/pattern/CircuitBreaker.scala:445-853
  run refusedListenerTest = init
    .then(start(true, true, true, false))
    .then(refuseListener(ByFail)).expect(state.isTold and state.lines == [] and state.offered == 1 and invariant)
    .then(refuseListener(BySucceed)).expect(state.isTold and state.lines == [] and invariant)
    .then(refuseListener(ByRefusedCall)).expect(state.isTold and state.lines == [] and invariant)
    .then(refuseListener(ByResetTimer)).expect(not(state.isTold) and state.lines == [InvocationFailed] and invariant)
    .then(refuseListener(ByUntimedCall)).expect(not(state.isTold) and state.lines == [FailureReported] and invariant)
    .then(refuseListener(ByTimedCall)).expect(not(state.isTold) and state.lines == [] and invariant)

  // fraktor-added: the negative control breaks the invariant.
  run mutantTickRaisedUnaskedTest = init.then(mutantTickRaisedUnasked).expect(not(invariant))

  // fraktor-added: the negative control breaks the invariant.
  run mutantTaskFailedUnaskedTest = init.then(mutantStartRefusing).then(mutantTaskFailedUnasked).expect(not(invariant))

  // fraktor-added: the negative control breaks the invariant.
  run mutantThreadFailedUnaskedTest = init.then(mutantStartRefusing).then(mutantThreadFailedUnasked).expect(not(invariant))

  // fraktor-added: the negative control breaks the invariant.
  run mutantThreadReplacedUnaskedTest =
    init.then(mutantStartRefusing).then(mutantThreadReplacedUnasked).expect(not(invariant))

  // fraktor-added: the negative control breaks the invariant.
  run mutantThreadNotReplacedUnaskedTest =
    init.then(mutantStartRefusing).then(mutantThreadNotReplacedUnasked).expect(not(invariant))

  // fraktor-added: the negative control breaks the invariant.
  run mutantUncaughtUnaskedTest = init.then(mutantStartRefusing).then(mutantUncaughtUnasked).expect(not(invariant))

  // fraktor-added: the negative control breaks the invariant.
  run mutantCloseTimedOutAskedTest = init.then(mutantStartRefusing).then(mutantCloseTimedOutAsked).expect(not(invariant))

  // fraktor-added: the negative control breaks the invariant.
  run mutantTickRaisedByDispatcherTest = init.then(mutantTickRaisedByDispatcher).expect(not(invariant))

  // fraktor-added: the negative control breaks the invariant.
  run mutantTaskFailedAskedByDispatcherTest =
    init.then(mutantStartRefusing).then(mutantTaskFailedAskedByDispatcher).expect(not(invariant))

  // fraktor-added: the negative control breaks the invariant.
  run mutantThreadFailedByDispatcherTest =
    init.then(mutantStartAllowing).then(mutantThreadFailedByDispatcher).expect(not(invariant))

  // fraktor-added: the negative control breaks the invariant.
  run mutantCloseTimedOutBySystemTest =
    init.then(mutantStartRefusing).then(mutantCloseTimedOutBySystem).expect(not(invariant))

  // fraktor-added: the negative control breaks the invariant.
  run mutantUncaughtIsLostTest = init.then(mutantStartRefusing).then(mutantUncaughtIsLost).expect(not(invariant))

  // fraktor-added: the negative control breaks the invariant.
  run mutantRoundIsLoggedTwiceTest = init.then(mutantStartRefusing).then(mutantRoundIsLoggedTwice).expect(not(invariant))

  // fraktor-added: the negative control breaks the invariant.
  run mutantRoundGoesOnTest = init.then(mutantStartRefusing).then(mutantRoundGoesOn).expect(not(invariant))

  // fraktor-added: the negative control breaks the invariant.
  run mutantListenerIsReportedTest = init.then(mutantStartRefusing).then(mutantListenerIsReported).expect(not(invariant))

  // fraktor-added: the negative control breaks the invariant.
  run mutantListenerFailsItsCallerTest =
    init.then(mutantStartRefusing).then(mutantListenerFailsItsCaller).expect(not(invariant))

  // fraktor-added: the negative control breaks the invariant.
  run mutantRoundFailsItsCallerTest = init.then(mutantStartRefusing).then(mutantRoundFailsItsCaller).expect(not(invariant))

  // fraktor-added: the negative control breaks the invariant.
  run mutantLaterListenersRunTest = init.then(mutantStartRefusing).then(mutantLaterListenersRun).expect(not(invariant))

  // fraktor-added: the negative control breaks the invariant.
  run mutantRefusalIsReportedTest = init.then(mutantStartRefusing).then(mutantRefusalIsReported).expect(not(invariant))
}
