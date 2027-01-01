// SPDX-License-Identifier: Apache-2.0
// spec-kind: boundary
// spec-version: 0.2.0
//
// Boundary between the report of a failure to the log and the end of that failure (#3960).
//
// Pekko puts a `Throwable` into an `Error` and publishes it. The garbage collector takes the
// `Throwable` later, and that fails nobody. Rust drops the failure on the thread that reports it,
// as soon as the report is over, and the `Drop` of a user may panic.
//
// The report also runs code of the user: the logging filter, a subscriber that is called on the
// spot, and the event sink. When one of them panics, its panic reaches the caller of the reporter,
// as an exception of `EventStream.publish` does in Pekko. The failure drops while that panic
// unwinds. A second panic there ends the process, so the reporter keeps the failure until the
// report is over, and keeps the panic of its drop inside.
//
// A scheduler that closes holds more than the failure of one task. The tasks that still wait drop
// when the panic of a handler leaves the close, and a task that has failed drops before its failure
// is logged. A value that such a task keeps may panic in its drop as well.
//
// The log of the system asks its filter before it publishes (#3990). A filter that refuses the event
// leaves the reporter with a failure that nobody else holds, and its drop stays inside as well.
//
// An actor is the exception to the silence about a drop. Its error is a value that it is done with,
// and the log hears of every panic in the drop of such a value (2026-12-31, #3907). This is a second
// event, behind the report. No panic of a handler leaves the report of an actor (#4013).
//
// Each handler panics once. The report of a refusal at the sender then works, as it does in Pekko
// for a handler that fails for the first report only.
//
// An event of the user is no failure that somebody reports. So the event stream logs the panic of its
// drop as one `Error`, which the subscribers of `Error` and the sink hear of (#3986).
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: actor/src/main/scala/org/apache/pekko/dispatch/AbstractDispatcher.scala:55-102, actor/src/main/scala/org/apache/pekko/dispatch/AbstractDispatcher.scala:220-224, actor/src/main/scala/org/apache/pekko/event/EventStream.scala:51-54, actor/src/main/scala/org/apache/pekko/event/Logging.scala:1238-1249, actor/src/main/scala/org/apache/pekko/actor/ActorSystem.scala:875-880, actor/src/main/scala/org/apache/pekko/actor/ActorCell.scala:747-750, actor/src/main/scala/org/apache/pekko/actor/ActorSystem.scala:1351-1354, actor/src/main/scala/org/apache/pekko/actor/dungeon/Dispatch.scala:136-148, actor/src/main/scala/org/apache/pekko/dispatch/Dispatcher.scala:146-171, actor/src/main/scala/org/apache/pekko/dispatch/Mailbox.scala:262-272, actor/src/main/scala/org/apache/pekko/actor/LightArrayRevolverScheduler.scala:188-205, actor/src/main/scala/org/apache/pekko/actor/dungeon/FaultHandling.scala:92-111, actor/src/main/scala/org/apache/pekko/actor/dungeon/FaultHandling.scala:254-257
// spec: actor-tests/src/test/scala/org/apache/pekko/dispatch/DispatchFailureReportingSpec.scala:212-229
// Differences: a failure may panic as it is dropped, which the garbage collector never does, and an actor or the event stream logs that panic.
module failure_report_drop_rules {
  // fraktor-added: who reports a failure. Each one is a path of its own in the kernel.
  // `BusyScheduler` closes while another task waits, `SchedulerOfLoudTask` closes with a task that
  // keeps a value whose drop panics like that of the failure, `RefusedMailbox` is refused twice at a
  // send, and `RefusedRun` at the end of a run. `UncaughtRun` is a run that has failed where no
  // supervisor answers for it. The last hook of `StoppedActor` fails, and the hook before the restart
  // of `RestartedActor`.
  type Reporter =
    | DispatcherTask
    | DispatcherFailure
    | DispatcherTaskFailure
    | ExecutorFailure
    | ExecutorTaskFailure
    | ThreadOfSystem
    | ExtensionScheduler
    | SystemScheduler
    | BusyScheduler
    | SchedulerOfLoudTask
    | PublishedError
    | PublishedWarning
    | StoppedActor
    | RestartedActor
    | RefusedMailbox
    | RefusedRun
    | OwnExecutor
    | InlineExecutor
    | TerminatedSystem
    | EventStream
    | UncaughtRun

  // fraktor-added: which code of the user panics in the report. `Refusal` is a filter that lets
  // nothing pass and does not panic.
  type Handler = Quiet | Filter | Refusal | Subscriber | Sink

  // fraktor-added: what reaches the caller of the reporter. `Aborted` stands for the end of the process.
  type Raised = NoPanic | ByHandler | ByDrop | Aborted

  // fraktor-added: a report that is about to be made. The drop of the failure may panic.
  type Case = { reporter: Reporter, handler: Handler, dropPanics: bool }

  // fraktor-added: what the report of a failure shows outside.
  type Contract = {
    reporter: Reporter,
    handler: Handler,
    dropPanics: bool,
    isReported: bool,
    received: int,
    sunk: int,
    dropped: int,
    otherDropped: int,
    goneEarly: bool,
    raised: Raised,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/event/Logging.scala:1238-1249
  pure def isPublisher(reporter: Reporter): bool =
    Set(ThreadOfSystem, ExtensionScheduler, PublishedError, PublishedWarning).contains(reporter)

// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/LightArrayRevolverScheduler.scala:190-197
  pure def asksFilter(reporter: Reporter): bool =
    isPublisher(reporter) or Set(SystemScheduler, BusyScheduler, SchedulerOfLoudTask, UncaughtRun).contains(reporter)

  // fraktor-added: an executor of its own only prints a text, and the subscriber has stopped before
  // the executors of a terminated system shut down.
  pure def hasSubscriber(reporter: Reporter): bool =
    not(Set(OwnExecutor, InlineExecutor, TerminatedSystem).contains(reporter))

  // fraktor-added: the sink of the system gets what the system reports. For `OwnExecutor` it stands
  // for the code of the user that prints the text.
  pure def hasSink(reporter: Reporter): bool =
    not(isPublisher(reporter)) and not(Set(InlineExecutor, EventStream).contains(reporter))

  // fraktor-added: which code of the user `reporter` runs.
  pure def runs(reporter: Reporter, handler: Handler): bool = match handler {
    | Quiet => true
    | Filter => asksFilter(reporter) or reporter == RefusedRun
    | Refusal => asksFilter(reporter) or reporter == RefusedRun
    | Subscriber => hasSubscriber(reporter)
    | Sink => hasSink(reporter)
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/FaultHandling.scala:92-111
  pure def isActor(reporter: Reporter): bool = Set(StoppedActor, RestartedActor).contains(reporter)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorCell.scala:747-750
  pure def cellCatches(reporter: Reporter, handler: Handler): bool =
    isActor(reporter) and (handler == Subscriber or handler == Sink)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/Dispatch.scala:136-148
  pure def sendCatches(reporter: Reporter): bool = reporter == RefusedMailbox

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorSystem.scala:1351-1354
  pure def endGoesOn(reporter: Reporter): bool = reporter == TerminatedSystem

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorSystem.scala:875-880
  pure def nobodyHears(reporter: Reporter): bool = reporter == UncaughtRun

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/dispatch/AbstractDispatcher.scala:94-101
  pure def handlerPanicGoesOn(c: Contract): bool = {
    val staysInside = or {
      cellCatches(c.reporter, c.handler),
      sendCatches(c.reporter),
      endGoesOn(c.reporter),
      nobodyHears(c.reporter),
    }
    val panics = c.handler != Quiet and c.handler != Refusal
    (c.raised == ByHandler) == (c.isReported and panics and not(staysInside))
  }

  // fraktor-added: no panic of a drop leaves the reporter, alone or with that of a handler.
  pure def dropPanicStaysInside(c: Contract): bool = c.raised != ByDrop and c.raised != Aborted

  // fraktor-added: the failure is there for all of the report, and gone once behind it.
  pure def failureOutlivesReport(c: Contract): bool =
    not(c.goneEarly) and c.dropped == (if (c.isReported) 1 else 0)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/LightArrayRevolverScheduler.scala:199-205
  pure def otherValueGoes(c: Contract): bool = {
    val hasOther = c.reporter == BusyScheduler or c.reporter == SchedulerOfLoudTask
    c.otherDropped == (if (c.isReported and hasOther) 1 else 0)
  }

  // fraktor-added: the event stream logs the panic of the drop behind the subscribers, also when one of
  // them has panicked (#3986). Besides an actor, every other reporter keeps it inside without a word.
  pure def logsDrop(reporter: Reporter, dropPanics: bool): bool = reporter == EventStream and dropPanics

  // fraktor-added: whether an actor tells the log of the panic in the drop of its error (#3907).
  pure def tellsOfDrop(c: Contract): bool = isActor(c.reporter) and c.dropPanics

  // fraktor-added: how many events the report brings to the log. A refusal is reported twice, and
  // so is the failure of each of two tasks, unless the panic of a handler ends the reporter before.
  pure def eventsOf(c: Contract): int = {
    val reportsTwice = Set(BusyScheduler, RefusedMailbox, RefusedRun).contains(c.reporter)
    if (asksFilter(c.reporter) and (c.handler == Filter or c.handler == Refusal)) 0
    else if (tellsOfDrop(c)) 2
    else if (reportsTwice and (c.handler == Quiet or sendCatches(c.reporter))) 2
    else 1
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/event/EventStream.scala:51-54
  pure def subscriberHears(c: Contract): bool =
    c.isReported implies c.received == (if (hasSubscriber(c.reporter)) eventsOf(c) else 0) +
      (if (logsDrop(c.reporter, c.dropPanics)) 1 else 0)

  // fraktor-added: the sink comes behind the event stream, whose panic keeps one event from it.
  pure def sinkHears(c: Contract): bool = {
    val kept = if (c.handler == Subscriber and not(cellCatches(c.reporter, c.handler))) 1 else 0
    c.isReported implies c.sunk == (if (hasSink(c.reporter)) eventsOf(c) - kept else 0) +
      (if (logsDrop(c.reporter, c.dropPanics)) 1 else 0)
  }

  // fraktor-added: all six rules together.
  pure def contractHolds(c: Contract): bool = and {
    handlerPanicGoesOn(c),
    dropPanicStaysInside(c),
    failureOutlivesReport(c),
    otherValueGoes(c),
    subscriberHears(c),
    sinkHears(c),
  }
}

module failure_report_drop_boundary {
  import failure_report_drop_rules.*

  // fraktor-added: every reporter.
  pure val REPORTERS: Set[Reporter] = Set(
    DispatcherTask,
    DispatcherFailure,
    DispatcherTaskFailure,
    ExecutorFailure,
    ExecutorTaskFailure,
    ThreadOfSystem,
    ExtensionScheduler,
    SystemScheduler,
    BusyScheduler,
    SchedulerOfLoudTask,
    PublishedError,
    PublishedWarning,
    StoppedActor,
    RestartedActor,
    RefusedMailbox,
    RefusedRun,
    OwnExecutor,
    InlineExecutor,
    TerminatedSystem,
    EventStream,
    UncaughtRun
  )

  // fraktor-added: every reporter with each code of the user that it runs.
  pure val CASES: Set[Case] =
    tuples(REPORTERS, Set(Quiet, Filter, Refusal, Subscriber, Sink), Set(false, true))
      .filter(((r, h, _)) => runs(r, h))
      .map(((r, h, d)) => { reporter: r, handler: h, dropPanics: d })

  // fraktor-added: how far the report is.
  type Progress = Unstarted | Failed | Reported

  // fraktor-added: one failure, and what its report has shown.
  type State = {
    progress: Progress,
    reporter: Reporter,
    handler: Handler,
    dropPanics: bool,
    received: int,
    sunk: int,
    dropped: int,
    otherDropped: int,
    goneEarly: bool,
    raised: Raised,
  }

  // fraktor-added: the single state variable.
  var state: State

  // fraktor-added: no failure yet.
  pure val initial: State = {
    progress: Unstarted,
    reporter: DispatcherTask,
    handler: Quiet,
    dropPanics: false,
    received: 0,
    sunk: 0,
    dropped: 0,
    otherDropped: 0,
    goneEarly: false,
    raised: NoPanic,
  }

  // fraktor-added: projects the state into the boundary contract.
  pure def view(s: State): Contract = {
    reporter: s.reporter,
    handler: s.handler,
    dropPanics: s.dropPanics,
    isReported: s.progress == Reported,
    received: s.received,
    sunk: s.sunk,
    dropped: s.dropped,
    otherDropped: s.otherDropped,
    goneEarly: s.goneEarly,
    raised: s.raised,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/event/Logging.scala:1238-1249
  pure def asked(s: State, handler: Handler): State = if (handler == Filter) { ...s, raised: ByHandler } else s

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/event/EventStream.scala:51-54
  pure def published(s: State, handler: Handler): State =
    if (s.raised != NoPanic or not(hasSubscriber(s.reporter))) s
    else if (handler == Subscriber and not(cellCatches(s.reporter, handler)))
      { ...s, received: s.received + 1, raised: ByHandler }
    else { ...s, received: s.received + 1 }

  // fraktor-added: the sink of the system gets the event behind the subscribers.
  pure def handedToSink(s: State, handler: Handler): State =
    if (s.raised != NoPanic or not(hasSink(s.reporter))) s
    else if (handler == Sink and not(cellCatches(s.reporter, handler)))
      { ...s, sunk: s.sunk + 1, raised: ByHandler }
    else { ...s, sunk: s.sunk + 1 }

  // fraktor-added: one event goes to the log, where `handler` panics.
  pure def logged(s: State, handler: Handler): State =
    if (handler == Refusal) s
    else {
      val behindFilter = asked(s, handler)
      val behindStream = published(behindFilter, handler)
      handedToSink(behindStream, handler)
    }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/LightArrayRevolverScheduler.scala:188-205
  pure def loggedAgain(s: State): State =
    if (sendCatches(s.reporter)) {
      val caught = { ...s, raised: NoPanic }
      logged(caught, Quiet)
    } else if (s.raised == NoPanic and (s.reporter == BusyScheduler or s.reporter == RefusedRun))
      logged(s, s.handler)
    else if (isActor(s.reporter) and s.raised == NoPanic and s.dropPanics) logged(s, Quiet)
    else s

  // fraktor-added: the report is over. The failure goes, and so does the task that still waits.
  // Nobody hears of a panic of their drops, except for the error of an actor and the event of the event
  // stream. The value that a failed task keeps goes before the log is asked. The dispatcher asks no
  // filter about the end of a run, but the log of the system does.
  pure def reported(s: State): State = {
    val behindTask = if (s.reporter == SchedulerOfLoudTask) { ...s, otherDropped: 1 } else s
    val asksLater = s.reporter == RefusedRun and (s.handler == Filter or s.handler == Refusal)
    val first = logged(behindTask, if (asksLater) Quiet else s.handler)
    val last = loggedAgain(first)
    val lines = if (logsDrop(s.reporter, s.dropPanics)) 1 else 0
    {
      ...last,
      received: last.received + lines,
      sunk: last.sunk + lines,
      progress: Reported,
      dropped: 1,
      otherDropped: if (s.reporter == BusyScheduler) 1 else last.otherDropped,
      raised: if (endGoesOn(s.reporter) or nobodyHears(s.reporter)) NoPanic else last.raised,
    }
  }

  // fraktor-added: no failure yet.
  action init: bool = state' = initial

  // fraktor-added: a failure is there, and `c.reporter` is about to report it.
  action failWith(c: Case): bool = all {
    state.progress == Unstarted,
    state' = {
      ...initial,
      progress: Failed,
      reporter: c.reporter,
      handler: c.handler,
      dropPanics: c.dropPanics,
    },
  }

  // fraktor-added: any of the failures.
  action failAny: bool = {
    nondet failure = CASES.oneOf()
    failWith(failure)
  }

  // fraktor-added: any of the failures whose drop panics.
  action failLoudly: bool = {
    nondet failure = CASES.filter(c => c.dropPanics).oneOf()
    failWith(failure)
  }

  // fraktor-added: any of the failures whose drop does not panic.
  action failQuietly: bool = {
    nondet failure = CASES.filter(c => not(c.dropPanics)).oneOf()
    failWith(failure)
  }

  // fraktor-added: any of the failures that a warning is about, which `failAny` rarely picks.
  action failWarning: bool = {
    nondet failure = CASES.filter(c => c.reporter == PublishedWarning).oneOf()
    failWith(failure)
  }

  // fraktor-added: any of the failures of a scheduler where another task waits.
  action failBusyScheduler: bool = {
    nondet failure = CASES.filter(c => c.reporter == BusyScheduler).oneOf()
    failWith(failure)
  }

  // fraktor-added: any of the failures of a task that keeps a value of its own.
  action failLoudTask: bool = {
    nondet failure = CASES.filter(c => c.reporter == SchedulerOfLoudTask).oneOf()
    failWith(failure)
  }

  // fraktor-added: any of the failures of an actor.
  action failActor: bool = {
    nondet failure = CASES.filter(c => isActor(c.reporter)).oneOf()
    failWith(failure)
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/dispatch/AbstractDispatcher.scala:94-101
  action report: bool = all {
    state.progress == Failed,
    state' = reported(state),
  }

  // fraktor-added: stutters behind the report.
  action rest: bool = all {
    state.progress == Reported,
    state' = state,
  }

  // fraktor-added: next-state relation of the model.
  action step: bool = any { failAny, report, rest }

  // fraktor-added: the walks of `step` whose failure panics as it drops. The replay takes them and
  // the quiet ones apart, because the walks for every report do not fit one cached file of 1 MiB.
  action stepOfLoudDrops: bool = any { failLoudly, report, rest }

  // fraktor-added: the walks of `step` whose failure drops without a panic.
  action stepOfQuietDrops: bool = any { failQuietly, report, rest }

  // fraktor-added: negative control, the panic of the drop meets that of the handler (#3960).
  action mutantPanicsMeet: bool = all {
    state.progress == Failed,
    state.dropPanics,
    reported(state).raised == ByHandler,
    state' = { ...reported(state), raised: Aborted },
  }

  // fraktor-added: negative control, the reporter keeps the panic of the handler inside as well.
  action mutantHandlerPanicIsLost: bool = all {
    state.progress == Failed,
    reported(state).raised == ByHandler,
    state' = { ...reported(state), raised: NoPanic },
  }

  // fraktor-added: negative control, the panic of the drop reaches the caller of the reporter.
  action mutantDropPanicGoesOn: bool = all {
    state.progress == Failed,
    state.dropPanics,
    reported(state).raised == NoPanic,
    state' = { ...reported(state), raised: ByDrop },
  }

  // fraktor-added: negative control, the failure goes before the event of it is published.
  action mutantFailureGoesEarly: bool = all {
    state.progress == Failed,
    state' = { ...reported(state), goneEarly: true },
  }

  // fraktor-added: negative control, the reporter never drops the failure.
  action mutantFailureStays: bool = all {
    state.progress == Failed,
    state' = { ...reported(state), dropped: 0 },
  }

  // fraktor-added: negative control, a warning drops its cause as it is made, and nobody gets it.
  action mutantWarningIsLost: bool = all {
    state.progress == Failed,
    state.reporter == PublishedWarning,
    state.handler == Quiet,
    state.dropPanics,
    state' = { ...reported(state), received: 0, raised: ByDrop },
  }

  // fraktor-added: negative control, the close leaves the task that waits behind when a handler panics.
  action mutantWaitingTaskStays: bool = all {
    state.progress == Failed,
    state.reporter == BusyScheduler,
    reported(state).raised == ByHandler,
    state' = { ...reported(state), otherDropped: 0 },
  }

  // fraktor-added: negative control, the task that waits drops in the unwind of the handler (#3960).
  action mutantWaitingTaskAborts: bool = all {
    state.progress == Failed,
    state.reporter == BusyScheduler,
    state.dropPanics,
    reported(state).raised == ByHandler,
    state' = { ...reported(state), raised: Aborted },
  }

  // fraktor-added: negative control, the panic of the value that a failed task keeps leaves the close,
  // and nobody hears of the failure (#3960).
  action mutantLoudTaskHidesFailure: bool = all {
    state.progress == Failed,
    state.reporter == SchedulerOfLoudTask,
    state.handler == Quiet,
    state.dropPanics,
    state' = { ...reported(state), received: 0, sunk: 0, dropped: 0, raised: ByDrop },
  }

  // fraktor-added: negative control, the log never hears that the drop of an actor's error panics (#3907).
  action mutantActorHushesDrop: bool = all {
    state.progress == Failed,
    tellsOfDrop(view(state)),
    state' = { ...reported(state), received: 1, sunk: 1 },
  }

  // fraktor-added: walks that may take `mutantPanicsMeet`.
  action mutantStepPanicsMeet: bool = any { step, mutantPanicsMeet }

  // fraktor-added: walks that may take `mutantHandlerPanicIsLost`.
  action mutantStepHandlerPanicIsLost: bool = any { step, mutantHandlerPanicIsLost }

  // fraktor-added: walks that may take `mutantDropPanicGoesOn`.
  action mutantStepDropPanicGoesOn: bool = any { step, mutantDropPanicGoesOn }

  // fraktor-added: walks that may take `mutantFailureGoesEarly`.
  action mutantStepFailureGoesEarly: bool = any { step, mutantFailureGoesEarly }

  // fraktor-added: walks that may take `mutantFailureStays`.
  action mutantStepFailureStays: bool = any { step, mutantFailureStays }

  // fraktor-added: walks that may take `mutantWarningIsLost`.
  action mutantStepWarningIsLost: bool = any { failWarning, report, rest, mutantWarningIsLost }

  // fraktor-added: walks that may take `mutantWaitingTaskStays`.
  action mutantStepWaitingTaskStays: bool = any { failBusyScheduler, report, rest, mutantWaitingTaskStays }

  // fraktor-added: walks that may take `mutantWaitingTaskAborts`.
  action mutantStepWaitingTaskAborts: bool = any { failBusyScheduler, report, rest, mutantWaitingTaskAborts }

  // fraktor-added: walks that may take `mutantLoudTaskHidesFailure`.
  action mutantStepLoudTaskHidesFailure: bool = any { failLoudTask, report, rest, mutantLoudTaskHidesFailure }

  // fraktor-added: walks that may take `mutantActorHushesDrop`.
  action mutantStepActorHushesDrop: bool = any { failActor, report, rest, mutantActorHushesDrop }

  // fraktor-added: all rules of the contract hold in every reachable state.
  val contractKept: bool = contractHolds(view(state))

  // fraktor-added: invariant checked by `quint verify`.
  val invariant: bool = and {
    contractKept,
    state.progress != Reported implies (state.received == 0 and state.sunk == 0),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/dispatch/AbstractDispatcher.scala:55-64
  run dispatcherRaisesPanicOfSinkTest = init
    .then(failWith({ reporter: DispatcherTask, handler: Sink, dropPanics: true }))
    .then(report)
    .expect(state.raised == ByHandler and state.received == 1 and state.sunk == 1)
    .expect(state.dropped == 1 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/dispatch/AbstractDispatcher.scala:220-224
  run executorRaisesPanicOfSubscriberTest = init
    .then(failWith({ reporter: ExecutorFailure, handler: Subscriber, dropPanics: true }))
    .then(report)
    .expect(state.raised == ByHandler and state.received == 1 and state.sunk == 0)
    .expect(state.dropped == 1 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorSystem.scala:875-880
  run threadRaisesPanicOfFilterTest = init
    .then(failWith({ reporter: ThreadOfSystem, handler: Filter, dropPanics: true }))
    .then(report)
    .expect(state.raised == ByHandler and state.received == 0 and state.dropped == 1 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorCell.scala:747-750
  run cellKeepsPanicOfSubscriberTest = init
    .then(failWith({ reporter: StoppedActor, handler: Subscriber, dropPanics: true }))
    .then(report)
    .expect(state.raised == NoPanic and state.received == 2 and state.sunk == 2 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/FaultHandling.scala:92-111
  run restartKeepsPanicOfSinkTest = init
    .then(failWith({ reporter: RestartedActor, handler: Sink, dropPanics: true }))
    .then(report)
    .expect(state.raised == NoPanic and state.received == 2 and state.sunk == 2)
    .expect(state.dropped == 1 and invariant)

  // fraktor-added: an actor logs the panic in the drop of its error (#3907).
  run actorTellsOfDropTest = init
    .then(failWith({ reporter: StoppedActor, handler: Quiet, dropPanics: true }))
    .then(report)
    .expect(state.raised == NoPanic and state.received == 2 and state.sunk == 2)
    .expect(state.dropped == 1 and invariant)

  // fraktor-added: the sink is one more part of the log of the cell (#4013).
  run cellKeepsPanicOfSinkTest = init
    .then(failWith({ reporter: StoppedActor, handler: Sink, dropPanics: true }))
    .then(report)
    .expect(state.raised == NoPanic and state.received == 2 and state.sunk == 2 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/LightArrayRevolverScheduler.scala:188-205
  run closeRunsBothTasksTest = init
    .then(failWith({ reporter: BusyScheduler, handler: Quiet, dropPanics: true }))
    .then(report)
    .expect(state.raised == NoPanic and state.received == 2 and state.sunk == 2)
    .expect(state.dropped == 1 and state.otherDropped == 1 and invariant)

  // fraktor-added: the panic of the log ends the close, and the task that waits goes unrun.
  run waitingTaskGoesBehindPanicOfSinkTest = init
    .then(failWith({ reporter: BusyScheduler, handler: Sink, dropPanics: true }))
    .then(report)
    .expect(state.raised == ByHandler and state.received == 1 and state.sunk == 1)
    .expect(state.dropped == 1 and state.otherDropped == 1 and invariant)

  // fraktor-added: the log hears of the failure of a task whose own drop panics.
  run loudTaskIsLoggedTest = init
    .then(failWith({ reporter: SchedulerOfLoudTask, handler: Quiet, dropPanics: true }))
    .then(report)
    .expect(state.raised == NoPanic and state.received == 1 and state.sunk == 1)
    .expect(state.dropped == 1 and state.otherDropped == 1 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/Dispatch.scala:136-148
  run sendReportsPanicOfSubscriberTest = init
    .then(failWith({ reporter: RefusedMailbox, handler: Subscriber, dropPanics: true }))
    .then(report)
    .expect(state.raised == NoPanic and state.received == 2 and state.sunk == 1 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/dispatch/Mailbox.scala:262-272
  run systemAsksFilterAboutRefusedRunTest = init
    .then(failWith({ reporter: RefusedRun, handler: Filter, dropPanics: true }))
    .then(report)
    .expect(state.raised == ByHandler and state.received == 1 and state.sunk == 1 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorSystem.scala:1351-1354
  run endOfSystemGoesOnTest = init
    .then(failWith({ reporter: TerminatedSystem, handler: Sink, dropPanics: true }))
    .then(report)
    .expect(state.raised == NoPanic and state.received == 0 and state.sunk == 1 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/LightArrayRevolverScheduler.scala:190-197
  run closeRaisesPanicOfFilterTest = init
    .then(failWith({ reporter: BusyScheduler, handler: Filter, dropPanics: true }))
    .then(report)
    .expect(state.raised == ByHandler and state.received == 0 and state.sunk == 0)
    .expect(state.dropped == 1 and state.otherDropped == 1 and invariant)

  // fraktor-added: the close goes on behind a failure that the filter refuses (#3990).
  run refusedFailureGoesQuietlyTest = init
    .then(failWith({ reporter: SystemScheduler, handler: Refusal, dropPanics: true }))
    .then(report)
    .expect(state.raised == NoPanic and state.received == 0 and state.sunk == 0)
    .expect(state.dropped == 1 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorSystem.scala:875-880
  run uncaughtRunKeepsPanicOfFilterTest = init
    .then(failWith({ reporter: UncaughtRun, handler: Filter, dropPanics: true }))
    .then(report)
    .expect(state.raised == NoPanic and state.received == 0 and state.dropped == 1 and invariant)

  // fraktor-added: the log hears of the drop of an event, and the publisher of its subscriber (#3986).
  run eventStreamLogsDropTest = init
    .then(failWith({ reporter: EventStream, handler: Subscriber, dropPanics: true }))
    .then(report)
    .expect(state.raised == ByHandler and state.received == 2 and state.sunk == 1)
    .expect(state.dropped == 1 and invariant)

  // fraktor-added: the panic of a drop alone changes nothing for a reporter that is neither of these.
  run quietLogHearsNothingOfDropTest = init
    .then(failWith({ reporter: PublishedWarning, handler: Quiet, dropPanics: true }))
    .then(report)
    .expect(state.raised == NoPanic and state.received == 1 and state.dropped == 1 and invariant)

  // fraktor-added: negative control breaks `dropPanicStaysInside` and `handlerPanicGoesOn`.
  run mutantPanicsMeetTest = init
    .then(failWith({ reporter: DispatcherFailure, handler: Subscriber, dropPanics: true }))
    .then(mutantPanicsMeet)
    .expect(not(dropPanicStaysInside(view(state))) and not(handlerPanicGoesOn(view(state))) and not(invariant))

  // fraktor-added: negative control breaks `handlerPanicGoesOn` alone.
  run mutantHandlerPanicIsLostTest = init
    .then(failWith({ reporter: SystemScheduler, handler: Sink, dropPanics: false }))
    .then(mutantHandlerPanicIsLost)
    .expect(not(handlerPanicGoesOn(view(state))) and dropPanicStaysInside(view(state)) and not(invariant))

  // fraktor-added: negative control breaks `dropPanicStaysInside` alone.
  run mutantDropPanicGoesOnTest = init
    .then(failWith({ reporter: ExecutorTaskFailure, handler: Quiet, dropPanics: true }))
    .then(mutantDropPanicGoesOn)
    .expect(not(dropPanicStaysInside(view(state))) and handlerPanicGoesOn(view(state)) and not(invariant))

  // fraktor-added: negative control breaks `failureOutlivesReport` by a drop that comes too soon.
  run mutantFailureGoesEarlyTest = init
    .then(failWith({ reporter: PublishedError, handler: Quiet, dropPanics: false }))
    .then(mutantFailureGoesEarly)
    .expect(not(failureOutlivesReport(view(state))) and not(invariant))

  // fraktor-added: negative control breaks `failureOutlivesReport` by a drop that never comes.
  run mutantFailureStaysTest = init
    .then(failWith({ reporter: ExtensionScheduler, handler: Quiet, dropPanics: false }))
    .then(mutantFailureStays)
    .expect(not(failureOutlivesReport(view(state))) and not(invariant))

  // fraktor-added: negative control breaks `subscriberHears`.
  run mutantWarningIsLostTest = init
    .then(failWith({ reporter: PublishedWarning, handler: Quiet, dropPanics: true }))
    .then(mutantWarningIsLost)
    .expect(not(subscriberHears(view(state))) and not(invariant))

  // fraktor-added: negative control breaks `otherValueGoes` alone.
  run mutantWaitingTaskStaysTest = init
    .then(failWith({ reporter: BusyScheduler, handler: Subscriber, dropPanics: false }))
    .then(mutantWaitingTaskStays)
    .expect(not(otherValueGoes(view(state))) and handlerPanicGoesOn(view(state)) and not(invariant))

  // fraktor-added: negative control breaks `dropPanicStaysInside` and `handlerPanicGoesOn`.
  run mutantWaitingTaskAbortsTest = init
    .then(failWith({ reporter: BusyScheduler, handler: Sink, dropPanics: true }))
    .then(mutantWaitingTaskAborts)
    .expect(not(dropPanicStaysInside(view(state))) and not(handlerPanicGoesOn(view(state))) and not(invariant))

  // fraktor-added: negative control breaks `subscriberHears`, `sinkHears` and `dropPanicStaysInside`.
  run mutantLoudTaskHidesFailureTest = init
    .then(failWith({ reporter: SchedulerOfLoudTask, handler: Quiet, dropPanics: true }))
    .then(mutantLoudTaskHidesFailure)
    .expect(not(subscriberHears(view(state))) and not(sinkHears(view(state))))
    .expect(not(dropPanicStaysInside(view(state))) and not(invariant))

  // fraktor-added: negative control breaks `subscriberHears` and `sinkHears` alone.
  run mutantActorHushesDropTest = init
    .then(failWith({ reporter: RestartedActor, handler: Quiet, dropPanics: true }))
    .then(mutantActorHushesDrop)
    .expect(not(subscriberHears(view(state))) and not(sinkHears(view(state))))
    .expect(dropPanicStaysInside(view(state)) and failureOutlivesReport(view(state)) and not(invariant))
}
