// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// The text `TracingLogger` logs as an event's message (#1408;
// crates/fraktor-actor/src/adaptor/tracing_logger.rs), read from Pekko v2.0.0
// `slf4j/src/main/scala/org/apache/pekko/event/slf4j/Slf4jLogger.scala:94-127`:
// - an error is logged with its message, or with `cause.getLocalizedMessage`
//   when the message is null and the cause is not `Error.NoCause`;
// - a warning with a cause (`LogEventWithCause`) is logged with its message, or
//   with its cause's message when the message is null;
// - an info or a debug event is logged as `"{}"` with the message as the
//   argument, which SLF4J formats as `null` for a null message.
// A message still null is written as `null` (observed on the published
// Pekko 2.0.0 jars: `getFormattedMessage` is null for an error or a warning and
// `"null"` for an info or a debug event; a tracing field holds text, so the
// port writes `null`). An empty message is the event's own and is kept.
module tracing_logger_message {
  type Level = Error | Warning | Info | Debug
  type Text = Missing | Boom | Empty
  // Absent: no cause; NoCause: a cause named Error.NoCause; Real: any other.
  type Cause = Absent | NoCause | Real
  type Logged = LoggedBoom | LoggedEmpty | LoggedNull

  type Event = { level: Level, message: Text, cause: Cause, causeMessage: Text }
  type Line = { event: Event, logged: Logged }

  // The message Slf4jLogger hands to the backend, `Missing` for a null one.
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

  pure def written(text: Text): Logged = match text {
    | Missing => LoggedNull
    | Boom => LoggedBoom
    | Empty => LoggedEmpty
  }

  pure def logged(event: Event): Logged = written(slf4jMessage(event))

  // The events the replay builds through the public API: an info or a debug
  // event carries no cause, and only a cause other than NoCause carries a
  // message (`Error::with_failure_cause` and `Warning::with_failure_cause`).
  // The typed spec `logging_event_message.qnt` covers a NoCause with a
  // message through a hand-made `LogEvent`.
  pure def wellFormed(event: Event): bool = and {
    (event.level == Error or event.level == Warning) or event.cause == Absent,
    event.cause == Real or event.causeMessage == Missing,
  }

  val levels = Set(Error, Warning, Info, Debug)
  val texts = Set(Missing, Boom, Empty)
  val causes = Set(Absent, NoCause, Real)

  val firstEvent: Event = { level: Info, message: Boom, cause: Absent, causeMessage: Missing }

  var line: Line

  action init = line' = { event: firstEvent, logged: logged(firstEvent) }

  action log(event: Event): bool = all {
    wellFormed(event),
    line' = { event: event, logged: logged(event) },
  }

  action step = {
    nondet level = levels.oneOf()
    nondet message = texts.oneOf()
    nondet cause = causes.oneOf()
    nondet causeMessage = texts.oneOf()
    log({ level: level, message: message, cause: cause, causeMessage: causeMessage })
  }

  // A message the event carries, empty text included, is logged as it is.
  val presentMessageIsLogged = line.event.message != Missing implies line.logged == written(line.event.message)

  // A missing error message takes the message of a cause other than NoCause.
  val errorTakesRealCauseMessage = (line.event.level == Error and line.event.message == Missing)
    implies (line.logged == (if (line.event.cause == Real) written(line.event.causeMessage) else LoggedNull))

  // A missing warning message takes the message of any cause it carries.
  val warningTakesAnyCauseMessage = (line.event.level == Warning and line.event.message == Missing)
    implies (line.logged == (if (line.event.cause != Absent) written(line.event.causeMessage) else LoggedNull))

  // A missing info or debug message is written as null.
  val infoAndDebugWriteNull = ((line.event.level == Info or line.event.level == Debug)
    and line.event.message == Missing) implies line.logged == LoggedNull

  val invariant = and {
    presentMessageIsLogged,
    errorTakesRealCauseMessage,
    warningTakesAnyCauseMessage,
    infoAndDebugWriteNull,
  }

  val missingError = { level: Error, message: Missing, cause: Real, causeMessage: Boom }

  run errorTakesTheRealCauseMessageTest = init
    .then(log(missingError)).expect(line.logged == LoggedBoom)
    .then(log({ ...missingError, cause: NoCause, causeMessage: Missing })).expect(line.logged == LoggedNull)
    .then(log({ ...missingError, causeMessage: Missing })).expect(line.logged == LoggedNull)

  run warningTakesAnyCauseMessageTest = init
    .then(log({ ...missingError, level: Warning })).expect(line.logged == LoggedBoom)
    .then(log({ ...missingError, level: Warning, causeMessage: Empty })).expect(line.logged == LoggedEmpty)
    .then(log({ ...missingError, level: Warning, cause: Absent, causeMessage: Missing })).expect(line.logged == LoggedNull)

  run infoAndDebugWriteNullTest = init
    .then(log({ level: Info, message: Missing, cause: Absent, causeMessage: Missing })).expect(line.logged == LoggedNull)
    .then(log({ level: Debug, message: Missing, cause: Absent, causeMessage: Missing })).expect(line.logged == LoggedNull)
    .then(log({ level: Info, message: Empty, cause: Absent, causeMessage: Missing })).expect(line.logged == LoggedEmpty)
}
