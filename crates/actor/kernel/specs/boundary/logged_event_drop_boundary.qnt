// SPDX-License-Identifier: Apache-2.0
// spec-kind: boundary
// spec-version: 0.2.0
//
// Boundary between a log event, everybody who holds it, and the drop of a value of a user in it
// (#3927).
//
// Pekko leaves an event to the garbage collector. Rust drops it on the thread that holds the last
// reference: the thread of the publisher when nobody listens or when every logger was faster, the
// thread of a logger that has handled it, or the one that empties the mailbox of a logger that has
// stopped. Every value of this model panics as it is dropped. An `Endless` one panics with a value
// whose `Drop` panics in the same way again.
//
// A cause keeps its panic inside the event (#3944), because the last holder knows nothing of it. An
// actor whose `postStop` has failed does know: it tells by one `Error`, unless a logger still holds
// the event. A value in the MDC of an event is no cause. A logger that has handled such an event
// tells of the panic, as every actor does for its message (#3907). The mailbox of a stopped logger
// tells nobody, and prints the events behind the one that has panicked all the same.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: actor/src/main/scala/org/apache/pekko/actor/ActorCell.scala:568-585, actor/src/main/scala/org/apache/pekko/actor/ActorCell.scala:747-750, actor/src/main/scala/org/apache/pekko/event/EventBus.scala:174-187, actor/src/main/scala/org/apache/pekko/event/LoggerMailbox.scala:52-74, actor/src/main/scala/org/apache/pekko/event/Logging.scala:1155-1160, actor/src/main/scala/org/apache/pekko/event/Logging.scala:2041-2044, actor/src/main/scala/org/apache/pekko/dispatch/AbstractDispatcher.scala:55-64
// spec: actor-tests/src/test/scala/org/apache/pekko/event/LoggerSpec.scala:190-206
// Differences: a value may fail as it is dropped, which the garbage collector never does.
module logged_event_drop_rules {
  // fraktor-added: who listens. Without a logger, and behind one on the thread of the caller, the publisher holds the event last. A logger on a thread of its own holds it last.
  type Logging = NoLogger | OnCaller | OnThread

  // fraktor-added: who publishes: the cell of an actor whose `postStop` has failed, the dispatcher for a task that has failed, or the log of an actor.
  type Publisher = Cell | Dispatcher | Log

  // fraktor-added: the value of a user in an event: a cause that panics with a text, one that panics with a value that does the same again, or a value in the MDC.
  type Value = Frail | Endless | InContext

  // fraktor-added: who the last `Error` about a drop comes from.
  type Source = Nobody | OfLogger | OfPublisher

  // fraktor-added: what the events show outside.
  type Contract = {
    given: int,
    dropped: int,
    owed: int,
    errors: int,
    leftBehind: int,
    printed: int,
    decisions: int,
    othersRun: bool,
  }

  // fraktor-added: nobody keeps a value.
  pure def everyValueGoes(c: Contract): bool = c.dropped == c.given

  // fraktor-added: each actor that is the last one to know of a value tells once of its drop, and nobody else does. `owed` counts these values.
  pure def everyOwnerTells(c: Contract): bool = c.errors == c.owed

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorCell.scala:747-750
  pure def loggingFailsNobody(c: Contract): bool = c.decisions == 0

  // fraktor-added: the drop of one value never ends the process.
  pure def systemGoesOn(c: Contract): bool = c.othersRun

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/event/LoggerMailbox.scala:52-74
  pure def everyLeftEventIsPrinted(c: Contract): bool = c.printed == c.leftBehind

  // fraktor-added: all five rules together.
  pure def contractHolds(c: Contract): bool = and {
    everyValueGoes(c),
    everyOwnerTells(c),
    everyLeftEventIsPrinted(c),
    loggingFailsNobody(c),
    systemGoesOn(c),
  }
}

module logged_event_drop_boundary {
  import logged_event_drop_rules.*

  // fraktor-added: every way to listen.
  pure val LOGGINGS: Set[Logging] = Set(NoLogger, OnCaller, OnThread)

  // fraktor-added: every publisher.
  pure val PUBLISHERS: Set[Publisher] = Set(Cell, Dispatcher, Log)

  // fraktor-added: every value of a user.
  pure val VALUES: Set[Value] = Set(Frail, Endless, InContext)

  // fraktor-added: whether the system runs. It is `Gone` when a panic has left it.
  type Progress = Unstarted | Running | Gone

  // fraktor-added: the system, and what it has shown of the events so far. `loggerRuns` is false without a logger too.
  type State = {
    progress: Progress,
    logging: Logging,
    loggerRuns: bool,
    given: int,
    logged: int,
    dropped: int,
    owed: int,
    errors: int,
    source: Source,
    leftBehind: int,
    printed: int,
    decisions: int,
    othersRun: bool,
  }

  // fraktor-added: the single state variable.
  var state: State

  // fraktor-added: no system yet.
  pure val initial: State = {
    progress: Unstarted,
    logging: NoLogger,
    loggerRuns: false,
    given: 0,
    logged: 0,
    dropped: 0,
    owed: 0,
    errors: 0,
    source: Nobody,
    leftBehind: 0,
    printed: 0,
    decisions: 0,
    othersRun: true,
  }

  // fraktor-added: a system that has logged nothing.
  pure def fresh(logging: Logging): State =
    { ...initial, progress: Running, logging: logging, loggerRuns: logging != NoLogger }

  // fraktor-added: projects the state into the boundary contract.
  pure def view(s: State): Contract = {
    given: s.given,
    dropped: s.dropped,
    owed: s.owed,
    errors: s.errors,
    leftBehind: s.leftBehind,
    printed: s.printed,
    decisions: s.decisions,
    othersRun: s.othersRun,
  }

  // fraktor-added: whether the logger holds an event last.
  pure def loggerIsLast(s: State): bool = s.loggerRuns and s.logging == OnThread

  // fraktor-added: a value has come and gone, and nobody tells of it.
  pure def released(s: State): State = { ...s, given: s.given + 1, dropped: s.dropped + 1 }

  // fraktor-added: a value has come and gone, and its last owner tells of the drop.
  pure def told(s: State, source: Source): State =
    { ...released(s), owed: s.owed + 1, errors: s.errors + 1, source: source }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/event/EventBus.scala:174-187
  pure def behindLog(s: State, publisher: Publisher, value: Value): State = {
    val gone =
      if (loggerIsLast(s)) { if (value == InContext) told(s, OfLogger) else released(s) }
      else if (publisher == Cell) told(s, OfPublisher)
      else released(s)
    { ...gone, logged: s.logged + (if (s.loggerRuns) 1 else 0) }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/event/LoggerMailbox.scala:52-74
  pure def behindEnd(s: State): State =
    { ...released(released(s)), loggerRuns: false, leftBehind: s.leftBehind + 2, printed: s.printed + 2 }

  // fraktor-added: one value is dropped outside of the catcher. The panic leaves its thread, and the process ends.
  pure def escaped(s: State): State = { ...released(s), progress: Gone, othersRun: false }

  // fraktor-added: who can log `value`. The log of an actor gives its MDC away to a logger on another thread only, and holds it last anywhere else.
  pure def publishersOf(s: State, value: Value): Set[Publisher] =
    if (value != InContext) PUBLISHERS else if (loggerIsLast(s)) Set(Log) else Set()

  // fraktor-added: no system yet.
  action init: bool = state' = initial

  // fraktor-added: starts a system.
  action startWith(logging: Logging): bool = all {
    state.progress == Unstarted,
    state' = fresh(logging),
  }

  // fraktor-added: starts a system with any way to listen.
  action start: bool = {
    nondet logging = LOGGINGS.oneOf()
    startWith(logging)
  }

  // fraktor-added: starts a system without a logger.
  action startWithoutLogger: bool = startWith(NoLogger)

  // fraktor-added: starts a system whose logger runs on the thread of the caller.
  action startOnCaller: bool = startWith(OnCaller)

  // fraktor-added: starts a system whose logger has a thread of its own.
  action startOnThread: bool = startWith(OnThread)

  // fraktor-added: `publisher` logs one value, and the last holder drops it.
  action logOf(publisher: Publisher, value: Value): bool = all {
    state.progress == Running,
    publishersOf(state, value).contains(publisher),
    state' = behindLog(state, publisher, value),
  }

  // fraktor-added: any publisher logs any value.
  action logValue: bool = {
    nondet publisher = PUBLISHERS.oneOf()
    nondet value = VALUES.filter(v => publishersOf(state, v).contains(publisher)).oneOf()
    logOf(publisher, value)
  }

  // fraktor-added: the logger stops with two events left in its mailbox.
  action endLoggerOf(publisher: Publisher, value: Value): bool = all {
    state.progress == Running,
    loggerIsLast(state),
    publishersOf(state, value).contains(publisher),
    state' = behindEnd(state),
  }

  // fraktor-added: the logger stops with two events of any publisher left.
  action endLogger: bool = {
    nondet publisher = PUBLISHERS.oneOf()
    nondet value = VALUES.filter(v => publishersOf(state, v).contains(publisher)).oneOf()
    endLoggerOf(publisher, value)
  }

  // fraktor-added: next-state relation of the model.
  action step: bool = any { start, logValue, endLogger }

  // fraktor-added: a broken first event of a system.
  action mutantOf(logging: Logging, broken: State): bool = all {
    state == fresh(logging),
    state' = broken,
  }

  // fraktor-added: negative control, the logger drops a handled event outside of the catcher (#3927).
  action mutantLoggerEscapes: bool = mutantOf(OnThread, { ...escaped(fresh(OnThread)), logged: 1, owed: 1 })

  // fraktor-added: negative control, an actor cell drops its event that nobody listens to outside of the catcher (#3927).
  action mutantCellEscapes: bool = mutantOf(NoLogger, { ...escaped(fresh(NoLogger)), owed: 1 })

  // fraktor-added: negative control, an actor cell drops its event behind the logger on its own thread outside of the catcher (#3927).
  action mutantCellEscapesBehindLogger: bool = mutantOf(OnCaller, { ...escaped(fresh(OnCaller)), logged: 1, owed: 1 })

  // fraktor-added: negative control, the dispatcher drops the event of a failed task outside of the catcher.
  action mutantDispatcherEscapes: bool = mutantOf(NoLogger, escaped(fresh(NoLogger)))

  // fraktor-added: negative control, an actor fails with the event that it has logged.
  action mutantLogFailsActor: bool = mutantOf(NoLogger, { ...behindLog(fresh(NoLogger), Log, Frail), decisions: 1 })

  // fraktor-added: negative control, the `Error` about a drop lets go of the panic that it carries, so the actor tells of that one too.
  action mutantPayloadReturns: bool = mutantOf(NoLogger, { ...behindLog(fresh(NoLogger), Cell, Endless), errors: 2 })

  // fraktor-added: negative control, nobody hears of the drop of the logger.
  action mutantLoggerIsSilent: bool = mutantOf(OnThread, { ...behindLog(fresh(OnThread), Log, InContext), errors: 0, source: Nobody })

  // fraktor-added: negative control, the dispatcher logs that the drop of its event has panicked.
  action mutantPublisherTells: bool = mutantOf(NoLogger, { ...behindLog(fresh(NoLogger), Dispatcher, Frail), errors: 1, source: OfPublisher })

  // fraktor-added: negative control, the panic of one event keeps the mailbox of a stopped logger from printing the next one (#3927).
  action mutantQueueKeepsRest: bool = mutantOf(OnThread, { ...behindEnd(fresh(OnThread)), printed: 1 })

  // fraktor-added: walks that take `mutantLoggerEscapes`.
  action mutantStepLoggerEscapes: bool = any { startOnThread, mutantLoggerEscapes }

  // fraktor-added: walks that take `mutantCellEscapes`.
  action mutantStepCellEscapes: bool = any { startWithoutLogger, mutantCellEscapes }

  // fraktor-added: walks that take `mutantCellEscapesBehindLogger`.
  action mutantStepCellEscapesBehindLogger: bool = any { startOnCaller, mutantCellEscapesBehindLogger }

  // fraktor-added: walks that take `mutantDispatcherEscapes`.
  action mutantStepDispatcherEscapes: bool = any { startWithoutLogger, mutantDispatcherEscapes }

  // fraktor-added: walks that take `mutantLogFailsActor`.
  action mutantStepLogFailsActor: bool = any { startWithoutLogger, mutantLogFailsActor }

  // fraktor-added: walks that take `mutantPayloadReturns`.
  action mutantStepPayloadReturns: bool = any { startWithoutLogger, mutantPayloadReturns }

  // fraktor-added: walks that take `mutantLoggerIsSilent`.
  action mutantStepLoggerIsSilent: bool = any { startOnThread, mutantLoggerIsSilent }

  // fraktor-added: walks that take `mutantPublisherTells`.
  action mutantStepPublisherTells: bool = any { startWithoutLogger, mutantPublisherTells }

  // fraktor-added: walks that take `mutantQueueKeepsRest`.
  action mutantStepQueueKeepsRest: bool = any { startOnThread, mutantQueueKeepsRest }

  // fraktor-added: all rules of the contract hold in every reachable state.
  val contractKept: bool = contractHolds(view(state))

  // fraktor-added: invariant checked by `quint verify`.
  val invariant: bool = and {
    contractKept,
    state.progress != Gone,
    state.dropped >= state.owed,
    state.progress == Unstarted implies state == initial,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorCell.scala:747-750
  run loggedCausesDropInsideTest = init
    .then(startOnThread)
    .then(logOf(Cell, Frail))
    .then(logOf(Dispatcher, Endless))
    .expect(state.logged == 2 and state.dropped == 2 and state.errors == 0)
    .then(logOf(Log, InContext))
    .expect(state.logged == 3 and state.errors == 1 and state.source == OfLogger)
    .then(endLoggerOf(Log, InContext))
    .expect(state.logged == 3 and state.dropped == 5 and state.errors == 1 and state.printed == 2 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/event/EventBus.scala:174-187
  run publisherDropsWithoutLoggerTest = init
    .then(startWithoutLogger)
    .then(logOf(Log, Endless))
    .then(logOf(Dispatcher, Frail))
    .expect(state.logged == 0 and state.dropped == 2 and state.errors == 0 and state.decisions == 0)
    .then(logOf(Cell, Endless))
    .expect(state.dropped == 3 and state.errors == 1 and state.source == OfPublisher and invariant)

  // fraktor-added: a logger on the thread of the caller has handled the event before the publisher lets go of it.
  run publisherDropsBehindLoggerTest = init
    .then(startOnCaller)
    .then(logOf(Cell, Endless))
    .expect(state.logged == 1 and state.dropped == 1 and state.errors == 1 and state.source == OfPublisher and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/event/LoggerSpec.scala:190-206
  run stoppedLoggerPrintsEveryEventTest = init
    .then(startOnThread)
    .then(endLoggerOf(Log, InContext))
    .expect(state.logged == 0 and state.dropped == 2 and state.errors == 0 and state.printed == 2 and not(state.loggerRuns) and invariant)

  // fraktor-added: negative control breaks `everyOwnerTells` and `systemGoesOn`.
  run mutantLoggerEscapesTest = init
    .then(startOnThread)
    .then(mutantLoggerEscapes)
    .expect(not(everyOwnerTells(view(state))) and not(systemGoesOn(view(state))) and not(invariant))

  // fraktor-added: negative control breaks `everyOwnerTells` and `systemGoesOn` in a cell.
  run mutantCellEscapesTest = init
    .then(startWithoutLogger)
    .then(mutantCellEscapes)
    .expect(not(everyOwnerTells(view(state))) and not(systemGoesOn(view(state))) and not(invariant))

  // fraktor-added: negative control breaks `systemGoesOn` behind the logger.
  run mutantCellEscapesBehindLoggerTest = init
    .then(startOnCaller)
    .then(mutantCellEscapesBehindLogger)
    .expect(state.logged == 1 and not(systemGoesOn(view(state))) and not(invariant))

  // fraktor-added: negative control breaks `systemGoesOn` alone.
  run mutantDispatcherEscapesTest = init
    .then(startWithoutLogger)
    .then(mutantDispatcherEscapes)
    .expect(everyOwnerTells(view(state)) and not(systemGoesOn(view(state))) and not(invariant))

  // fraktor-added: negative control breaks `loggingFailsNobody` alone.
  run mutantLogFailsActorTest = init
    .then(startWithoutLogger)
    .then(mutantLogFailsActor)
    .expect(not(loggingFailsNobody(view(state))) and systemGoesOn(view(state)) and not(invariant))

  // fraktor-added: negative control breaks `everyOwnerTells` by a second `Error`.
  run mutantPayloadReturnsTest = init
    .then(startWithoutLogger)
    .then(mutantPayloadReturns)
    .expect(state.errors == 2 and not(everyOwnerTells(view(state))) and not(invariant))

  // fraktor-added: negative control breaks `everyOwnerTells` by a missing `Error`.
  run mutantLoggerIsSilentTest = init
    .then(startOnThread)
    .then(mutantLoggerIsSilent)
    .expect(state.errors == 0 and not(everyOwnerTells(view(state))) and not(invariant))

  // fraktor-added: negative control breaks `everyOwnerTells` through the dispatcher.
  run mutantPublisherTellsTest = init
    .then(startWithoutLogger)
    .then(mutantPublisherTells)
    .expect(state.source == OfPublisher and not(everyOwnerTells(view(state))) and not(invariant))

  // fraktor-added: negative control breaks `everyLeftEventIsPrinted` alone.
  run mutantQueueKeepsRestTest = init
    .then(startOnThread)
    .then(mutantQueueKeepsRest)
    .expect(not(everyLeftEventIsPrinted(view(state))) and everyOwnerTells(view(state)) and not(invariant))
}
