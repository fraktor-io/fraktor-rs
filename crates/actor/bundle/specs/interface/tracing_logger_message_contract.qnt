// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// spec-version: 0.2.0
//
// The message and the cause that `TracingLogger` writes for a log event
// (#1408, #3931).
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: slf4j/src/main/scala/org/apache/pekko/event/slf4j/Slf4jLogger.scala:94-128
// spec: slf4j/src/test/scala/org/apache/pekko/event/slf4j/Slf4jLoggerSpec.scala:105-118
// Differences: none.
//
// - `Slf4jLogger.receive` logs an error with its message, or
//   `cause.getLocalizedMessage` when the message is null and the cause is not
//   `Error.NoCause`; a warning with a cause with its message, or its cause's
//   message; an info or a debug event as `"{}"` with the message as the
//   argument, which SLF4J formats as `null` for a null message.
// - It passes the cause itself on as the throwable of an error, unless it is
//   `Error.NoCause`, and of a warning with any cause.
// - A message still null is written as `null`: on the published Pekko 2.0.0
//   jars `getFormattedMessage` is null for an error or a warning and `"null"`
//   for an info or a debug event, and a tracing field holds text. An empty
//   message is the event's own and is kept.
module tracing_logger_message_contract {
  import event_stream_subscriptions_rules.* from "../../../kernel/specs/interface/event_stream_subscriptions_contract"

  // fraktor-added: the texts of a message, of the event or of its cause.
  pure val TEXTS = Set(Missing, Boom, Empty, Null)

  // An event of any level without a cause.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/event/Logging.scala:816-937
  pure val EVENTS_WITHOUT_CAUSE = tuples(Set(Error, Warning, Info, Debug), TEXTS)
    .map(((level, message)) => { level: level, message: message, cause: Absent, causeMessage: Missing })

  // An error or a warning whose cause is Error.NoCause, which has no message.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/event/Logging.scala:869
  pure val EVENTS_WITH_NO_CAUSE = tuples(Set(Error, Warning), TEXTS)
    .map(((level, message)) => { level: level, message: message, cause: NoCause, causeMessage: Missing })

  // An error or a warning with another cause.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/event/Logging.scala:816-898
  pure val EVENTS_WITH_REAL_CAUSE = tuples(Set(Error, Warning), TEXTS, TEXTS)
    .map(((level, message, text)) => { level: level, message: message, cause: Real, causeMessage: text })

  // fraktor-added: an error without a message, whose cause has one.
  pure val MISSING_ERROR: Event = { level: Error, message: Missing, cause: Real, causeMessage: Boom }

  // fraktor-added: a warning with a message, whose cause is named NoCause.
  pure val NO_CAUSE_WARNING: Event = { level: Warning, message: Boom, cause: NoCause, causeMessage: Missing }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/event/Logging.scala:816-937
  type Event = { level: Level, message: Text, cause: Cause, causeMessage: Text }

  // The text of the field `message`.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f slf4j/src/main/scala/org/apache/pekko/event/slf4j/Slf4jLogger.scala:94-128
  type Logged = LoggedBoom | LoggedEmpty | LoggedNull

  // The field `cause`, with the message of the cause.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f slf4j/src/main/scala/org/apache/pekko/event/slf4j/Slf4jLogger.scala:94-128
  type Throwable = NoThrowable | Thrown({ message: Text })

  // fraktor-added: one record for the event and the two fields written for it.
  type State = { event: Event, logged: Logged, throwable: Throwable }

  // fraktor-added: the one state variable.
  var state: State

  // fraktor-added: an info event with a message.
  pure val initial: State = {
    event: { level: Info, message: Boom, cause: Absent, causeMessage: Missing },
    logged: LoggedBoom,
    throwable: NoThrowable,
  }

  // The message Slf4jLogger hands to the backend, `Missing` for a null one.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f slf4j/src/main/scala/org/apache/pekko/event/slf4j/Slf4jLogger.scala:94-128
  pure def slf4jMessage(event: Event): Text = match event.level {
    | Error => if (event.message != Missing) event.message
      else if (event.cause == Real) event.causeMessage
      else Missing
    | Warning => if (event.message != Missing) event.message
      else if (event.cause != Absent) event.causeMessage
      else Missing
    | Info => event.message
    | Debug => event.message
  }

  // fraktor-added: a tracing field holds text, so a null message is written as `null`.
  pure def written(text: Text): Logged = match text {
    | Missing => LoggedNull
    | Boom => LoggedBoom
    | Empty => LoggedEmpty
    | Null => LoggedNull
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f slf4j/src/main/scala/org/apache/pekko/event/slf4j/Slf4jLogger.scala:94-128
  pure def logged(event: Event): Logged = written(slf4jMessage(event))

  // The throwable Slf4jLogger hands to the backend.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f slf4j/src/main/scala/org/apache/pekko/event/slf4j/Slf4jLogger.scala:94-128
  pure def thrown(event: Event): Throwable = match event.level {
    | Error => if (event.cause == Real) Thrown({ message: event.causeMessage }) else NoThrowable
    | Warning => if (event.cause != Absent) Thrown({ message: event.causeMessage }) else NoThrowable
    | Info => NoThrowable
    | Debug => NoThrowable
  }

  // fraktor-added: the start of every walk.
  action init: bool = state' = initial

  // fraktor-added: an event with the two fields written for it.
  action write(event: Event, message: Logged, throwable: Throwable): bool =
    state' = { event: event, logged: message, throwable: throwable }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f slf4j/src/main/scala/org/apache/pekko/event/slf4j/Slf4jLogger.scala:94-128
  action logEvent(event: Event): bool = write(event, logged(event), thrown(event))

  // fraktor-added: picks the event.
  action log: bool = {
    nondet event = EVENTS_WITHOUT_CAUSE.union(EVENTS_WITH_NO_CAUSE).union(EVENTS_WITH_REAL_CAUSE).oneOf()
    logEvent(event)
  }

  // fraktor-added: next-state relation of the model.
  action step: bool = any { log }

  // fraktor-added: negative control, a missing message written as empty text, as before #1408.
  action mutantMissingMessageLoggedEmpty: bool = {
    nondet event = Set(Error, Warning, Info, Debug)
      .map(level => { level: level, message: Missing, cause: Absent, causeMessage: Missing })
      .oneOf()
    write(event, LoggedEmpty, thrown(event))
  }

  // fraktor-added: negative control, an error that does not take the message of its cause.
  action mutantErrorIgnoresCauseMessage: bool = {
    nondet event = Set(MISSING_ERROR).oneOf()
    write(event, LoggedNull, thrown(event))
  }

  // fraktor-added: negative control, a warning that does not take the message of its cause.
  action mutantWarningIgnoresCauseMessage: bool = {
    nondet event = Set({ ...MISSING_ERROR, level: Warning }).oneOf()
    write(event, LoggedNull, thrown(event))
  }

  // fraktor-added: negative control, a warning that leaves out NoCause, as before #3931.
  action mutantWarningLeavesOutNoCause: bool = {
    nondet event = TEXTS.map(text => { ...NO_CAUSE_WARNING, message: text }).oneOf()
    write(event, logged(event), NoThrowable)
  }

  // fraktor-added: negative control, an error that hands NoCause on.
  action mutantErrorThrowsNoCause: bool = {
    nondet event = TEXTS.map(text => { ...NO_CAUSE_WARNING, level: Error, message: text }).oneOf()
    write(event, logged(event), Thrown({ message: Missing }))
  }

  // fraktor-added: walks that may take the mutant.
  action mutantStepMissingMessageLoggedEmpty: bool = any { log, mutantMissingMessageLoggedEmpty }

  // fraktor-added: walks that may take the mutant.
  action mutantStepErrorIgnoresCauseMessage: bool = any { log, mutantErrorIgnoresCauseMessage }

  // fraktor-added: walks that may take the mutant.
  action mutantStepWarningIgnoresCauseMessage: bool = any { log, mutantWarningIgnoresCauseMessage }

  // fraktor-added: walks that may take the mutant.
  action mutantStepWarningLeavesOutNoCause: bool = any { log, mutantWarningLeavesOutNoCause }

  // fraktor-added: walks that may take the mutant.
  action mutantStepErrorThrowsNoCause: bool = any { log, mutantErrorThrowsNoCause }

  // A message the event carries, empty text included, is logged as it is.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f slf4j/src/main/scala/org/apache/pekko/event/slf4j/Slf4jLogger.scala:98-127
  val presentMessageIsLogged: bool = state.event.message != Missing
    implies state.logged == written(state.event.message)

  // A missing error message takes the message of a cause other than NoCause.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f slf4j/src/main/scala/org/apache/pekko/event/slf4j/Slf4jLogger.scala:96-104
  val errorTakesRealCauseMessage: bool = (state.event.level == Error and state.event.message == Missing)
    implies (state.logged == (if (state.event.cause == Real) written(state.event.causeMessage) else LoggedNull))

  // A missing warning message takes the message of any cause it carries.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f slf4j/src/main/scala/org/apache/pekko/event/slf4j/Slf4jLogger.scala:109-117
  val warningTakesAnyCauseMessage: bool = (state.event.level == Warning and state.event.message == Missing)
    implies (state.logged == (if (state.event.cause != Absent) written(state.event.causeMessage) else LoggedNull))

  // A missing info or debug message is written as null.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f slf4j/src/main/scala/org/apache/pekko/event/slf4j/Slf4jLogger.scala:120-128
  val infoAndDebugWriteNull: bool = ((state.event.level == Info or state.event.level == Debug)
    and state.event.message == Missing) implies state.logged == LoggedNull

  // The throwable of an error or a warning is its cause, with the message of the cause.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f slf4j/src/main/scala/org/apache/pekko/event/slf4j/Slf4jLogger.scala:96-114
  val throwableKeepsTheCauseMessage: bool = state.event.cause == Real
    implies state.throwable == Thrown({ message: state.event.causeMessage })

  // Only an error leaves out NoCause.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f slf4j/src/main/scala/org/apache/pekko/event/slf4j/Slf4jLogger.scala:96-114
  val onlyAnErrorHidesNoCause: bool = state.event.cause == NoCause implies
    (state.throwable == NoThrowable iff state.event.level == Error)

  // An event without a cause, as every info and debug event is, has no throwable.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f slf4j/src/main/scala/org/apache/pekko/event/slf4j/Slf4jLogger.scala:115-128
  val noThrowableWithoutCause: bool = state.event.cause == Absent implies state.throwable == NoThrowable

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f slf4j/src/main/scala/org/apache/pekko/event/slf4j/Slf4jLogger.scala:94-128
  val invariant: bool = and {
    presentMessageIsLogged,
    errorTakesRealCauseMessage,
    warningTakesAnyCauseMessage,
    infoAndDebugWriteNull,
    throwableKeepsTheCauseMessage,
    onlyAnErrorHidesNoCause,
    noThrowableWithoutCause,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f slf4j/src/test/scala/org/apache/pekko/event/slf4j/Slf4jLoggerSpec.scala:105-118
  run errorIsLoggedWithItsCauseTest = init
    .then(logEvent({ ...MISSING_ERROR, message: Boom }))
    .expect(state.logged == LoggedBoom and state.throwable == Thrown({ message: Boom }) and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f slf4j/src/main/scala/org/apache/pekko/event/slf4j/Slf4jLogger.scala:94-105
  run errorTakesTheRealCauseMessageTest = init
    .then(logEvent(MISSING_ERROR)).expect(state.logged == LoggedBoom and invariant)
    .then(logEvent({ ...MISSING_ERROR, cause: NoCause, causeMessage: Missing }))
    .expect(state.logged == LoggedNull and invariant)
    .then(logEvent({ ...MISSING_ERROR, causeMessage: Missing })).expect(state.logged == LoggedNull and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f slf4j/src/main/scala/org/apache/pekko/event/slf4j/Slf4jLogger.scala:107-118
  run warningTakesAnyCauseMessageTest = init
    .then(logEvent({ ...MISSING_ERROR, level: Warning })).expect(state.logged == LoggedBoom and invariant)
    .then(logEvent({ ...MISSING_ERROR, level: Warning, causeMessage: Empty }))
    .expect(state.logged == LoggedEmpty and invariant)
    .then(logEvent({ level: Warning, message: Missing, cause: Absent, causeMessage: Missing }))
    .expect(state.logged == LoggedNull and state.throwable == NoThrowable and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f slf4j/src/main/scala/org/apache/pekko/event/slf4j/Slf4jLogger.scala:120-128
  run infoAndDebugWriteNullTest = init
    .then(logEvent({ level: Info, message: Missing, cause: Absent, causeMessage: Missing }))
    .expect(state.logged == LoggedNull and state.throwable == NoThrowable and invariant)
    .then(logEvent({ level: Debug, message: Missing, cause: Absent, causeMessage: Missing }))
    .expect(state.logged == LoggedNull and state.throwable == NoThrowable and invariant)
    .then(logEvent({ level: Info, message: Empty, cause: Absent, causeMessage: Missing }))
    .expect(state.logged == LoggedEmpty and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f slf4j/src/main/scala/org/apache/pekko/event/slf4j/Slf4jLogger.scala:94-118
  run onlyAnErrorHidesNoCauseTest = init
    .then(logEvent(NO_CAUSE_WARNING)).expect(state.throwable == Thrown({ message: Missing }) and invariant)
    .then(logEvent({ ...NO_CAUSE_WARNING, level: Error })).expect(state.throwable == NoThrowable and invariant)

  // fraktor-added: the negative control breaks the invariant.
  run mutantMissingMessageLoggedEmptyTest = init
    .then(mutantMissingMessageLoggedEmpty).expect(not(invariant))

  // fraktor-added: the negative control breaks its invariant.
  run mutantErrorIgnoresCauseMessageTest = init
    .then(mutantErrorIgnoresCauseMessage).expect(not(errorTakesRealCauseMessage) and not(invariant))

  // fraktor-added: the negative control breaks its invariant.
  run mutantWarningIgnoresCauseMessageTest = init
    .then(mutantWarningIgnoresCauseMessage).expect(not(warningTakesAnyCauseMessage) and not(invariant))

  // fraktor-added: the negative control breaks its invariant.
  run mutantWarningLeavesOutNoCauseTest = init
    .then(mutantWarningLeavesOutNoCause).expect(not(onlyAnErrorHidesNoCause) and not(invariant))

  // fraktor-added: the negative control breaks its invariant.
  run mutantErrorThrowsNoCauseTest = init
    .then(mutantErrorThrowsNoCause).expect(not(onlyAnErrorHidesNoCause) and not(invariant))
}
