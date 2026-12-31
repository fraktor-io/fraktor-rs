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
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: actor/src/main/scala/org/apache/pekko/dispatch/AbstractDispatcher.scala:55-102, actor/src/main/scala/org/apache/pekko/dispatch/AbstractDispatcher.scala:220-224, actor/src/main/scala/org/apache/pekko/event/EventStream.scala:51-54, actor/src/main/scala/org/apache/pekko/event/Logging.scala:1238-1249, actor/src/main/scala/org/apache/pekko/actor/ActorSystem.scala:875-880, actor/src/main/scala/org/apache/pekko/actor/ActorCell.scala:747-750, actor/src/main/scala/org/apache/pekko/actor/LightArrayRevolverScheduler.scala:188-197
// spec: actor-tests/src/test/scala/org/apache/pekko/dispatch/DispatchFailureReportingSpec.scala:212-229
// Differences: a failure may panic as it is dropped, which the garbage collector never does.
module failure_report_drop_rules {
  // fraktor-added: who reports a failure. Each one is a path of its own in the kernel.
  type Reporter =
    | DispatcherTask
    | DispatcherFailure
    | DispatcherTaskFailure
    | ExecutorFailure
    | ExecutorTaskFailure
    | ThreadOfSystem
    | ExtensionScheduler
    | SystemScheduler
    | PublishedError
    | PublishedWarning
    | StoppedActor

  // fraktor-added: which code of the user panics in the report.
  type Handler = Quiet | Filter | Subscriber | Sink

  // fraktor-added: what reaches the caller of the reporter. `Aborted` stands for the end of the process.
  type Raised = NoPanic | ByHandler | ByDrop | Aborted

  // fraktor-added: a report that is about to be made. The drop of the failure may panic.
  type Case = { reporter: Reporter, handler: Handler, dropPanics: bool }

  // fraktor-added: what the report of a failure shows outside.
  type Contract = {
    reporter: Reporter,
    handler: Handler,
    isReported: bool,
    received: int,
    sunk: int,
    dropped: int,
    goneEarly: bool,
    raised: Raised,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/event/Logging.scala:1238-1249
  pure def isPublisher(reporter: Reporter): bool =
    Set(ThreadOfSystem, ExtensionScheduler, PublishedError, PublishedWarning).contains(reporter)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorCell.scala:747-750
  pure def cellCatches(reporter: Reporter, handler: Handler): bool =
    reporter == StoppedActor and handler == Subscriber

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/dispatch/AbstractDispatcher.scala:94-101
  pure def handlerPanicGoesOn(c: Contract): bool =
    (c.raised == ByHandler) == (c.isReported and c.handler != Quiet and not(cellCatches(c.reporter, c.handler)))

  // fraktor-added: no panic of a drop leaves the reporter, alone or with that of a handler.
  pure def dropPanicStaysInside(c: Contract): bool = c.raised != ByDrop and c.raised != Aborted

  // fraktor-added: the failure is there for all of the report, and gone once behind it.
  pure def failureOutlivesReport(c: Contract): bool =
    not(c.goneEarly) and c.dropped == (if (c.isReported) 1 else 0)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/event/EventStream.scala:51-54
  pure def subscriberHears(c: Contract): bool =
    c.isReported implies c.received == (if (c.handler == Filter) 0 else 1)

  // fraktor-added: the sink of the system comes behind the event stream, and a publisher has none.
  pure def sinkHears(c: Contract): bool =
    (c.isReported and not(isPublisher(c.reporter))) implies
      c.sunk == (if (c.handler == Subscriber and not(cellCatches(c.reporter, c.handler))) 0 else 1)

  // fraktor-added: all five rules together.
  pure def contractHolds(c: Contract): bool = and {
    handlerPanicGoesOn(c),
    dropPanicStaysInside(c),
    failureOutlivesReport(c),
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
    PublishedError,
    PublishedWarning,
    StoppedActor
  )

  // fraktor-added: every reporter with each code of the user that it runs.
  pure val CASES: Set[Case] =
    tuples(REPORTERS, Set(Quiet, Filter, Subscriber, Sink), Set(false, true))
      .filter(((r, h, _)) => if (isPublisher(r)) h != Sink else h != Filter)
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
    goneEarly: false,
    raised: NoPanic,
  }

  // fraktor-added: projects the state into the boundary contract.
  pure def view(s: State): Contract = {
    reporter: s.reporter,
    handler: s.handler,
    isReported: s.progress == Reported,
    received: s.received,
    sunk: s.sunk,
    dropped: s.dropped,
    goneEarly: s.goneEarly,
    raised: s.raised,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/event/Logging.scala:1238-1249
  pure def asked(s: State): State = if (s.handler == Filter) { ...s, raised: ByHandler } else s

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/event/EventStream.scala:51-54
  pure def published(s: State): State =
    if (s.raised != NoPanic) s
    else if (s.handler == Subscriber and s.reporter != StoppedActor) { ...s, received: 1, raised: ByHandler }
    else { ...s, received: 1 }

  // fraktor-added: the sink of the system gets the event behind the subscribers.
  pure def handedToSink(s: State): State =
    if (s.raised != NoPanic or isPublisher(s.reporter)) s
    else { ...s, sunk: 1, raised: if (s.handler == Sink) ByHandler else NoPanic }

  // fraktor-added: the report is over, and the failure goes. Nobody hears of a panic of its drop.
  pure def reported(s: State): State = {
    val behindFilter = asked(s)
    val behindStream = published(behindFilter)
    val behindSink = handedToSink(behindStream)
    { ...behindSink, progress: Reported, dropped: 1 }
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

  // fraktor-added: any of the failures that a warning is about, which `failAny` rarely picks.
  action failWarning: bool = {
    nondet failure = CASES.filter(c => c.reporter == PublishedWarning).oneOf()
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
    .expect(state.raised == NoPanic and state.received == 1 and state.sunk == 1 and invariant)

  // fraktor-added: the panic of a drop alone changes nothing.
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
}
