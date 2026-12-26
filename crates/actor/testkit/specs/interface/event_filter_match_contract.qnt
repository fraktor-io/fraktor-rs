// spec-kind: interface
// Pekko v2.0.0 testkit/src/main/scala/org/apache/pekko/testkit/TestEventListener.scala
// 150-157 (EventFilter.doMatch) and 332-337 (ErrorFilter.matches), with
// actor/src/main/scala/org/apache/pekko/event/Logging.scala:765 (a message may
// be null) and 869 (Error.NoCause extends NoStackTrace).
//
// Whether a filter matches one log event. A missing message or cause message
// (Pekko's null) is compared as the text "null". An error whose message and
// cause message are both missing and whose cause has an empty stack trace
// matches whatever the filter's source and text. A Rust cause carries no stack
// trace, so the port reads the empty stack trace from the cause's place under
// NoStackTrace in the testkit's cause hierarchy.
//
// The texts are the few the cases need: "boom", "null" and "". A filter's text
// is compared whole (Exact), as a prefix (Prefix) or not at all (AnyText);
// the prefix of "boom" is "bo", of "null" is "nu" and of "" is "". Pekko's
// regular expressions read the same text and are left to the Rust tests.
module event_filter_match {
  import event_stream_subscriptions_rules as log from "../../../kernel/specs/interface/event_stream_subscriptions_contract"

  type Source = Subject | Other
  type FilterSource = AnySource | OnlySubject | OnlyOther
  // NoCause is Error.NoCause; Killed is ActorKilledException, a NoStackTrace;
  // IllegalState is an ordinary exception with a stack trace.
  type ErrorCause = NoCause | Killed | IllegalState
  type FilterCause = AnyCause | IsNoCause | IsKilled | IsIllegalState
  type Mode = Exact | Prefix | AnyText

  type Event = { level: log::Level, source: Source, message: log::Text, cause: ErrorCause, causeMessage: log::Text }
  type Filter = { level: log::Level, source: FilterSource, cause: FilterCause, mode: Mode, text: log::Text }
  type Check = { eventFilter: Filter, event: Event, matched: bool }

  pure def noStackTrace(cause: ErrorCause): bool = match cause {
    | NoCause => true
    | Killed => true
    | IllegalState => false
  }

  // EventFilter.doMatch: `if (msg != null) msg.toString else "null"`.
  pure def rendered(text: log::Text): log::Text = if (text == log::Missing) log::Null else text

  pure def textMatches(eventFilter: Filter, text: log::Text): bool = match eventFilter.mode {
    | AnyText => true
    | Exact => rendered(text) == eventFilter.text
    | Prefix => eventFilter.text == log::Empty or rendered(text) == eventFilter.text
  }

  pure def sourceMatches(eventFilter: Filter, event: Event): bool = match eventFilter.source {
    | AnySource => true
    | OnlySubject => event.source == Subject
    | OnlyOther => event.source == Other
  }

  // `throwable eq Error.NoCause.getClass` matches any cause
  // (TestEventListener.scala:334); the cause hierarchy of the cases is flat.
  pure def causeMatches(eventFilter: Filter, event: Event): bool = match eventFilter.cause {
    | AnyCause => true
    | IsNoCause => true
    | IsKilled => event.cause == Killed
    | IsIllegalState => event.cause == IllegalState
  }

  pure def isError(level: log::Level): bool = match level {
    | Error => true
    | Warning => false
    | Info => false
    | Debug => false
  }

  // ErrorFilter.matches (TestEventListener.scala:332-337).
  pure def fastThrow(event: Event): bool =
    event.message == log::Missing and event.causeMessage == log::Missing and noStackTrace(event.cause)

  pure def matches(eventFilter: Filter, event: Event): bool = and {
    eventFilter.level == event.level,
    not(isError(eventFilter.level)) or causeMatches(eventFilter, event),
    or {
      isError(eventFilter.level) and fastThrow(event),
      and {
        sourceMatches(eventFilter, event),
        or {
          textMatches(eventFilter, event.message),
          isError(eventFilter.level) and textMatches(eventFilter, event.causeMessage),
        },
      },
    },
  }

  val levels = Set(log::Error, log::Warning)
  val texts = Set(log::Missing, log::Boom, log::Null, log::Empty)
  val filterTexts = Set(log::Boom, log::Null, log::Empty)
  val sources = Set(Subject, Other)
  val causes = Set(NoCause, Killed, IllegalState)
  val filterSources = Set(AnySource, OnlySubject, OnlyOther)
  val filterCauses = Set(AnyCause, IsNoCause, IsKilled, IsIllegalState)
  val modes = Set(Exact, Prefix, AnyText)

  val firstFilter: Filter = { level: log::Warning, source: AnySource, cause: AnyCause, mode: AnyText, text: log::Empty }
  val firstEvent: Event = { level: log::Warning, source: Subject, message: log::Empty, cause: NoCause, causeMessage: log::Missing }

  var check: Check

  action init = check' = { eventFilter: firstFilter, event: firstEvent, matched: matches(firstFilter, firstEvent) }

  // A warning carries no cause, as `Warning(logSource, logClass, message)`.
  // `Error.NoCause` carries no cause message (`Logging.scala:869`).
  action apply(eventFilter: Filter, event: Event): bool = all {
    isError(event.level) or (event.cause == NoCause and event.causeMessage == log::Missing),
    event.cause == NoCause implies event.causeMessage == log::Missing,
    check' = { eventFilter: eventFilter, event: event, matched: matches(eventFilter, event) },
  }

  action step = {
    nondet filterLevel = levels.oneOf()
    nondet filterSource = filterSources.oneOf()
    nondet filterCause = filterCauses.oneOf()
    nondet mode = modes.oneOf()
    nondet filterText = filterTexts.oneOf()
    nondet eventLevel = levels.oneOf()
    nondet source = sources.oneOf()
    nondet message = texts.oneOf()
    nondet cause = causes.oneOf()
    nondet causeMessage = texts.oneOf()
    apply(
      { level: filterLevel, source: filterSource, cause: filterCause, mode: mode, text: filterText },
      { level: eventLevel, source: source, message: message, cause: cause, causeMessage: causeMessage },
    )
  }

  // An event of another level never matches.
  val levelMustAgree = check.matched implies check.eventFilter.level == check.event.level

  // A named cause type is checked before the null rule.
  val causeTypeComesFirst = (isError(check.eventFilter.level) and not(causeMatches(check.eventFilter, check.event)))
    implies not(check.matched)

  // TestEventListener.scala:335: both messages null and an empty stack trace
  // match whatever the source and text.
  val noStackTraceWithoutMessagesMatches = (and {
    check.eventFilter.level == check.event.level,
    isError(check.eventFilter.level),
    causeMatches(check.eventFilter, check.event),
    fastThrow(check.event),
  }) implies check.matched

  // An ordinary cause without messages is compared as the text "null".
  val ordinaryCauseWithoutMessagesReadsNull = (and {
    check.eventFilter.level == check.event.level,
    isError(check.eventFilter.level),
    causeMatches(check.eventFilter, check.event),
    check.event.message == log::Missing,
    check.event.causeMessage == log::Missing,
    not(noStackTrace(check.event.cause)),
  }) implies (check.matched == (sourceMatches(check.eventFilter, check.event) and textMatches(check.eventFilter, log::Null)))

  // TestEventListener.scala:151: a missing message reads as "null".
  val missingMessageReadsAsNull = (not(isError(check.event.level)) and check.event.message == log::Missing)
    implies (check.matched == matches(check.eventFilter, { ...check.event, message: log::Null }))

  // An empty message is not a missing one.
  val emptyIsNotMissing = (and {
    check.eventFilter.mode == Exact,
    check.eventFilter.text == log::Null,
    check.event.message == log::Empty,
    check.event.causeMessage != log::Missing,
    check.event.causeMessage != log::Null,
  }) implies not(check.matched)

  val invariant = and {
    levelMustAgree,
    causeTypeComesFirst,
    noStackTraceWithoutMessagesMatches,
    ordinaryCauseWithoutMessagesReadsNull,
    missingMessageReadsAsNull,
    emptyIsNotMissing,
  }

  val error = { level: log::Error, source: Subject, message: log::Missing, cause: NoCause, causeMessage: log::Missing }
  val errorFilter = { level: log::Error, source: OnlyOther, cause: AnyCause, mode: Exact, text: log::Boom }

  run noCauseWithoutMessagesMatchesAnySourceAndTextTest =
    init.then(apply(errorFilter, error)).expect(check.matched)

  run killedWithoutMessagesMatchesAnySourceAndTextTest =
    init.then(apply(errorFilter, { ...error, cause: Killed })).expect(check.matched)

  run causeTypeIsCheckedBeforeTheNullRuleTest =
    init.then(apply({ ...errorFilter, cause: IsIllegalState }, { ...error, cause: Killed })).expect(not(check.matched))

  run ordinaryCauseWithoutMessagesNeedsNullTextTest =
    init.then(apply(errorFilter, { ...error, cause: IllegalState })).expect(not(check.matched))
      .then(apply({ ...errorFilter, source: OnlySubject, text: log::Null }, { ...error, cause: IllegalState }))
      .expect(check.matched)

  run oneMissingMessageIsComparedThroughTheOtherTest =
    init.then(apply({ ...errorFilter, source: AnySource }, { ...error, cause: Killed, causeMessage: log::Boom }))
      .expect(check.matched)
      .then(apply({ ...errorFilter, source: AnySource, text: log::Empty }, { ...error, cause: Killed, causeMessage: log::Boom }))
      .expect(not(check.matched))

  val warning = { level: log::Warning, source: Subject, message: log::Missing, cause: NoCause, causeMessage: log::Missing }
  val warningFilter = { level: log::Warning, source: AnySource, cause: AnyCause, mode: Exact, text: log::Null }

  run missingWarningReadsAsNullTest =
    init.then(apply(warningFilter, warning)).expect(check.matched)
      .then(apply({ ...warningFilter, mode: Prefix }, warning)).expect(check.matched)
      .then(apply({ ...warningFilter, text: log::Empty }, warning)).expect(not(check.matched))
      .then(apply(warningFilter, { ...warning, message: log::Empty })).expect(not(check.matched))
}
