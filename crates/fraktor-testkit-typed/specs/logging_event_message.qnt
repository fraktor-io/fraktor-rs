// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// The message of the `LoggingEvent` the typed testkit makes from a kernel log
// event, and how `LoggingTestKit` matches it (#1408;
// crates/fraktor-testkit-typed/src/logging_test_kit/logging_event.rs and
// logging_test_kit_value.rs), read from Pekko v2.0.0:
// - `Slf4jLogger.receive` (slf4j/.../Slf4jLogger.scala:94-127) logs an error
//   with its message, or `cause.getLocalizedMessage` when the message is null
//   and the cause is not `Error.NoCause`; a warning with a cause with its
//   message, or its cause's message; an info or a debug event as `"{}"` with
//   the message as the argument.
// - `TestAppender` keeps `getFormattedMessage` (TestAppender.scala:104). On the
//   published Pekko 2.0.0 jars it is null for an error or a warning whose
//   message and cause message are null, and `"null"` for an info or a debug
//   event with a null message.
// - `LoggingTestKitImpl.matches` reads a null message as empty text for the
//   contained text and the pattern only (LoggingTestKitImpl.scala:64-74); a
//   custom predicate sees the message as the event has it.
module logging_event_message {
  type Level = Error | Warning | Info | Debug
  type Text = Missing | Boom | Empty | Null
  // Absent: no cause; NoCause: a cause named Error.NoCause; Real: any other.
  type Cause = Absent | NoCause | Real
  type Contains = AnyText | ContainsEmpty | ContainsNull | ContainsBoom
  // `^$` and `^null$`.
  type Pattern = AnyPattern | OnlyEmpty | OnlyNull
  type Custom = NoCustom | IsMissing | IsEmpty | IsNull

  type Event = { level: Level, message: Text, cause: Cause, causeMessage: Text }
  type Filter = { needle: Contains, pattern: Pattern, custom: Custom }
  type Check = { event: Event, kit: Filter, converted: Text, matched: bool }

  // The message of the LoggingEvent, `Missing` for Pekko's null.
  pure def converted(event: Event): Text = match event.level {
    | Error => if (event.message != Missing) event.message
      else if (event.cause == Real) event.causeMessage
      else Missing
    | Warning => if (event.message != Missing) event.message
      else if (event.cause != Absent) event.causeMessage
      else Missing
    | Info => if (event.message == Missing) Null else event.message
    | Debug => if (event.message == Missing) Null else event.message
  }

  // `messageOrEmpty`.
  pure def orEmpty(text: Text): Text = if (text == Missing) Empty else text

  pure def containsText(text: Text, needle: Contains): bool = match needle {
    | AnyText => true
    | ContainsEmpty => true
    | ContainsNull => orEmpty(text) == Null
    | ContainsBoom => orEmpty(text) == Boom
  }

  pure def patternMatches(text: Text, pattern: Pattern): bool = match pattern {
    | AnyPattern => true
    | OnlyEmpty => orEmpty(text) == Empty
    | OnlyNull => orEmpty(text) == Null
  }

  pure def customHolds(text: Text, custom: Custom): bool = match custom {
    | NoCustom => true
    | IsMissing => text == Missing
    | IsEmpty => text == Empty
    | IsNull => text == Null
  }

  pure def matches(kit: Filter, text: Text): bool = and {
    containsText(text, kit.needle),
    patternMatches(text, kit.pattern),
    customHolds(text, kit.custom),
  }

  // An info or a debug event carries no cause, and a missing cause has no
  // message.
  pure def wellFormed(event: Event): bool = and {
    (event.level == Error or event.level == Warning) or event.cause == Absent,
    event.cause != Absent or event.causeMessage == Missing,
  }

  val levels = Set(Error, Warning, Info, Debug)
  val texts = Set(Missing, Boom, Empty, Null)
  val causes = Set(Absent, NoCause, Real)
  val containses = Set(AnyText, ContainsEmpty, ContainsNull, ContainsBoom)
  val patterns = Set(AnyPattern, OnlyEmpty, OnlyNull)
  val customs = Set(NoCustom, IsMissing, IsEmpty, IsNull)

  val firstEvent: Event = { level: Info, message: Boom, cause: Absent, causeMessage: Missing }
  val anyFilter: Filter = { needle: AnyText, pattern: AnyPattern, custom: NoCustom }

  var check: Check

  action init = check' = {
    event: firstEvent,
    kit: anyFilter,
    converted: converted(firstEvent),
    matched: matches(anyFilter, converted(firstEvent)),
  }

  action convert(event: Event, kit: Filter): bool = all {
    wellFormed(event),
    check' = { event: event, kit: kit, converted: converted(event), matched: matches(kit, converted(event)) },
  }

  action step = {
    nondet level = levels.oneOf()
    nondet message = texts.oneOf()
    nondet cause = causes.oneOf()
    nondet causeMessage = texts.oneOf()
    nondet needle = containses.oneOf()
    nondet pattern = patterns.oneOf()
    nondet custom = customs.oneOf()
    convert(
      { level: level, message: message, cause: cause, causeMessage: causeMessage },
      { needle: needle, pattern: pattern, custom: custom },
    )
  }

  // A message the event carries, empty text included, is kept.
  val presentMessageIsKept = check.event.message != Missing implies check.converted == check.event.message

  // A missing error message takes the message of a cause other than NoCause.
  val errorTakesRealCauseMessage = (check.event.level == Error and check.event.message == Missing)
    implies (check.converted == (if (check.event.cause == Real) check.event.causeMessage else Missing))

  // A missing warning message takes the message of any cause it carries.
  val warningTakesAnyCauseMessage = (check.event.level == Warning and check.event.message == Missing)
    implies (check.converted == (if (check.event.cause != Absent) check.event.causeMessage else Missing))

  // A missing info or debug message is formatted as null.
  val infoAndDebugFormatNull = ((check.event.level == Info or check.event.level == Debug)
    and check.event.message == Missing) implies check.converted == Null

  // The contained text and the pattern read a missing message as empty text;
  // a custom predicate does not.
  val textAndPatternReadMissingAsEmpty = check.converted == Missing implies and {
    containsText(check.converted, check.kit.needle) == containsText(Empty, check.kit.needle),
    patternMatches(check.converted, check.kit.pattern) == patternMatches(Empty, check.kit.pattern),
    customHolds(check.converted, check.kit.custom) == (check.kit.custom == NoCustom or check.kit.custom == IsMissing),
  }

  val invariant = and {
    presentMessageIsKept,
    errorTakesRealCauseMessage,
    warningTakesAnyCauseMessage,
    infoAndDebugFormatNull,
    textAndPatternReadMissingAsEmpty,
  }

  val missingError = { level: Error, message: Missing, cause: NoCause, causeMessage: Boom }

  run onlyAnErrorLeavesOutNoCauseTest = init
    .then(convert(missingError, anyFilter)).expect(check.converted == Missing)
    .then(convert({ ...missingError, level: Warning }, anyFilter)).expect(check.converted == Boom)
    .then(convert({ ...missingError, cause: Real }, anyFilter)).expect(check.converted == Boom)

  run infoAndDebugFormatNullTest = init
    .then(convert({ level: Info, message: Missing, cause: Absent, causeMessage: Missing }, anyFilter))
    .expect(check.converted == Null)
    .then(convert({ level: Debug, message: Missing, cause: Absent, causeMessage: Missing }, anyFilter))
    .expect(check.converted == Null)

  val missingWarning = { level: Warning, message: Missing, cause: Absent, causeMessage: Missing }

  run missingEmptyAndNullStayApartTest = init
      .then(convert(missingWarning, { ...anyFilter, pattern: OnlyEmpty })).expect(check.matched)
      .then(convert(missingWarning, { ...anyFilter, pattern: OnlyNull })).expect(not(check.matched))
      .then(convert(missingWarning, { ...anyFilter, needle: ContainsNull })).expect(not(check.matched))
      .then(convert(missingWarning, { ...anyFilter, custom: IsMissing })).expect(check.matched)
      .then(convert(missingWarning, { ...anyFilter, custom: IsEmpty })).expect(not(check.matched))
      .then(convert({ ...missingWarning, message: Empty }, { ...anyFilter, custom: IsEmpty })).expect(check.matched)
      .then(convert({ ...missingWarning, message: Null }, { ...anyFilter, pattern: OnlyNull })).expect(check.matched)
}
