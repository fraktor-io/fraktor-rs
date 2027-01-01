// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// spec-version: 0.2.0
//
// What a system writes to its own log for its scheduler and for uncaught failures, when it asks the logging
// filter first, and the source that it names to both. The timeout of the scheduler's `close` is thrown, not logged, so
// the default dispatcher publishes it in its own name, without the filter.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: actor/src/main/scala/org/apache/pekko/actor/ActorSystem.scala:987-996
// impl: actor/src/main/scala/org/apache/pekko/actor/LightArrayRevolverScheduler.scala:63-91
// impl: actor/src/main/scala/org/apache/pekko/actor/LightArrayRevolverScheduler.scala:186-206
// impl: actor/src/main/scala/org/apache/pekko/actor/LightArrayRevolverScheduler.scala:307-330
// impl: actor/src/main/scala/org/apache/pekko/dispatch/AbstractDispatcher.scala:220-224
// spec: actor-tests/src/test/scala/org/apache/pekko/event/LoggerSpec.scala:210-216
// Differences: none.
module system_log_filter_contract {
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/dispatch/AbstractDispatcher.scala:220-224
  pure val PUBLISHED_DIRECTLY: Set[Line] = Set(CloseTimedOut)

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

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/event/Logging.scala:1573-1578
  type Level = ErrorLevel | WarningLevel | InfoLevel

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/event/Logging.scala:1573-1578
  type Allowed = { errors: bool, warnings: bool, infos: bool }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorSystem.scala:992-994
  type Source = SystemSource | DispatcherSource

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/LightArrayRevolverScheduler.scala:186-323
  type Phase = NotStarted | Open | Threadless | Ended | EndedLate

  // fraktor-added: `asked` and `lines` are what the last action asked the filter and published, both from `sources`.
  type State = { phase: Phase, allowed: Allowed, asked: List[Level], lines: List[Line], sources: Set[Source] }

  // fraktor-added: the one state variable.
  var state: State

  // fraktor-added: no system has started.
  pure val initial: State = { phase: NotStarted, allowed: NOTHING, asked: [], lines: [], sources: Set() }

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
    }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/event/Logging.scala:1573-1578
  pure def isEnabled(allowed: Allowed, level: Level): bool =
    match level {
      | ErrorLevel => allowed.errors
      | WarningLevel => allowed.warnings
      | InfoLevel => allowed.infos
    }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/dispatch/AbstractDispatcher.scala:220-224
  pure def sourceOf(line: Line): Source = if (line.in(PUBLISHED_DIRECTLY)) DispatcherSource else SystemSource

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
      { ...s, phase: phase, asked: [], lines: [], sources: Set() },
      (done, line) => write(done, line, unasked)
    )

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/LightArrayRevolverScheduler.scala:63-91
  pure def started(allowed: Allowed, isTickRaised: bool, unasked: Set[Line]): State =
    after({ ...initial, allowed: allowed }, Open, if (isTickRaised) [TickRaised] else [], unasked)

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
    any {
      start(errors, warnings, infos, isTickRaised),
      failRun,
      failThread,
      failLastThread,
      end,
      endWithAFailingTask,
      endWithATaskThatRunsOn,
      release,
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

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/event/Logging.scala:1238
  val refusedIsNotPublished: bool = state.lines.indices().forall(i =>
    or {
      state.lines[i] == CloseTimedOut,
      isEnabled(state.allowed, levelOf(state.lines[i])),
    }
  )

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/event/Logging.scala:1238
  val loggedAsksOnceEach: bool = state.phase != EndedLate implies
    state.lines.length() == state.asked.select(level => isEnabled(state.allowed, level)).length()

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/dispatch/AbstractDispatcher.scala:220-224
  val timeoutIsPublishedUnasked: bool =
    state.phase == EndedLate implies (state.lines == [CloseTimedOut] and state.asked == [])

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorSystem.scala:992-994
  val sourceIsTheWriter: bool = state.sources ==
    (if (state.phase == EndedLate) Set(DispatcherSource)
    else if (state.asked == [] and state.lines == []) Set()
    else Set(SystemSource))

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/event/Logging.scala:1238
  val invariant: bool = and {
    refusedIsNotPublished,
    loggedAsksOnceEach,
    timeoutIsPublishedUnasked,
    sourceIsTheWriter,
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
}
