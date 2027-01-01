// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// spec-version: 0.2.0
//
// Whether an `EventFilter` matches one log event (#1408, #3939).
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: testkit/src/main/scala/org/apache/pekko/testkit/TestEventListener.scala:150-157, testkit/src/main/scala/org/apache/pekko/testkit/TestEventListener.scala:332-339, testkit/src/main/scala/org/apache/pekko/testkit/TestEventListener.scala:392-397, actor/src/main/scala/org/apache/pekko/pattern/AskSupport.scala:39
// spec: testkit/src/test/scala/org/apache/pekko/testkit/TestEventListenerSpec.scala:23-75
// Differences: none.
//
// - A missing message or cause message (Pekko's null) is compared as the text
//   "null".
// - An error whose message and cause message are both missing and whose cause
//   has an empty stack trace matches whatever the source and the text of the
//   filter. A Rust cause carries no stack trace, so the port reads the empty
//   one from the place of the cause under `NoStackTrace` in the cause hierarchy
//   of the testkit.
// - `Error.NoCause` is told by the identity of its class. A cause that is only
//   called `NoCause` is an ordinary one, and a filter for it accepts no other.
// - A filter for a class accepts the causes of its subclasses, as
//   `Class.isInstance` does. `AskTimeoutException` is the cause with two
//   parents, `TimeoutException` and `NoStackTrace`.
// - The texts are the few that the cases need: "boom", "null" and "". The text
//   of a filter is compared whole (`Exact`), as a prefix (`Prefix`) or not at
//   all (`AnyText`). The prefix of "boom" is "bo", of "null" is "nu" and of ""
//   is "". The regular expressions of Pekko read the same text and are left to
//   the Rust tests.
module event_filter_match_contract {
  import event_stream_subscriptions_rules as log from "../../../../actor/kernel/specs/interface/event_stream_subscriptions_contract"

  // fraktor-added: the levels of the cases, one whose events carry a cause and one whose events carry none.
  pure val LEVELS = Set(log::Error, log::Warning)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/event/Logging.scala:764-767
  pure val TEXTS = Set(log::Missing, log::Boom, log::Null, log::Empty)

  // fraktor-added: the texts that a filter names.
  pure val FILTER_TEXTS = Set(log::Boom, log::Null, log::Empty)

  // fraktor-added: every source of an event.
  pure val SOURCES = Set(Subject, Other)

  // fraktor-added: every cause of an event.
  pure val CAUSES = Set(NoCause, CalledNoCause, Killed, IllegalState, AskTimeout)

  // fraktor-added: every source that a filter asks for.
  pure val FILTER_SOURCES = Set(AnySource, OnlySubject, OnlyOther)

  // fraktor-added: every type of cause that a filter asks for.
  pure val FILTER_CAUSES = Set(
    AnyCause, IsNoCause, IsCalledNoCause, IsKilled, IsIllegalState, IsAskTimeout, IsTimeout, IsException, IsNoStackTrace
  )

  // `AskTimeoutException`, and the classes above it that a filter asks for.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/pattern/AskSupport.scala:39
  pure val ASK_TIMEOUT_CLASSES = Set(IsAskTimeout, IsTimeout, IsException, IsNoStackTrace)

  // fraktor-added: every way to compare a text.
  pure val COMPARISONS = Set(Exact, Prefix, AnyText)

  // fraktor-added: the filter for every warning.
  pure val ANY_WARNING_FILTER: Filter =
    { level: log::Warning, source: AnySource, cause: AnyCause, mode: AnyText, text: log::Empty }

  // fraktor-added: a warning with an empty message.
  pure val EMPTY_WARNING: Event =
    { level: log::Warning, source: Subject, message: log::Empty, cause: NoCause, causeMessage: log::Missing }

  // fraktor-added: an error without any text.
  pure val SILENT_ERROR: Event =
    { level: log::Error, source: Subject, message: log::Missing, cause: NoCause, causeMessage: log::Missing }

  // fraktor-added: a filter that names another source and another text than `SILENT_ERROR` has.
  pure val OTHER_BOOM_FILTER: Filter =
    { level: log::Error, source: OnlyOther, cause: AnyCause, mode: Exact, text: log::Boom }

  // fraktor-added: an error of an ask that timed out.
  pure val ASK_TIMEOUT_ERROR: Event =
    { level: log::Error, source: Subject, message: log::Boom, cause: AskTimeout, causeMessage: log::Boom }

  // fraktor-added: a filter for the class of that cause, which asks for its text.
  pure val ASK_TIMEOUT_FILTER: Filter =
    { level: log::Error, source: AnySource, cause: IsAskTimeout, mode: Exact, text: log::Boom }

  // fraktor-added: a warning without a message.
  pure val SILENT_WARNING: Event = { ...EMPTY_WARNING, message: log::Missing }

  // fraktor-added: a filter for warnings whose message is the text null.
  pure val NULL_WARNING_FILTER: Filter = { ...ANY_WARNING_FILTER, mode: Exact, text: log::Null }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/event/Logging.scala:754-757
  type Source = Subject | Other

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f testkit/src/main/scala/org/apache/pekko/testkit/TestEventListener.scala:143
  type FilterSource = AnySource | OnlySubject | OnlyOther

  // `NoCause` is `Error.NoCause`. `Killed` is an exception that extends
  // `NoStackTrace` as well. `IllegalState` has a stack trace, and so has
  // `CalledNoCause`, a class of an application with the name of `NoCause` that
  // extends `Throwable` alone. `AskTimeout` is `AskTimeoutException`.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/event/Logging.scala:823-869
  type ErrorCause = NoCause | CalledNoCause | Killed | IllegalState | AskTimeout

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f testkit/src/main/scala/org/apache/pekko/testkit/TestEventListener.scala:326
  type FilterCause =
    | AnyCause
    | IsNoCause
    | IsCalledNoCause
    | IsKilled
    | IsIllegalState
    | IsAskTimeout
    | IsTimeout
    | IsException
    | IsNoStackTrace

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f testkit/src/main/scala/org/apache/pekko/testkit/TestEventListener.scala:144-145
  type Comparison = Exact | Prefix | AnyText

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/event/Logging.scala:823-876
  type Event = {
    level: log::Level, source: Source, message: log::Text, cause: ErrorCause, causeMessage: log::Text,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f testkit/src/main/scala/org/apache/pekko/testkit/TestEventListener.scala:325-329
  type Filter = {
    level: log::Level, source: FilterSource, cause: FilterCause, mode: Comparison, text: log::Text,
  }

  // fraktor-added: one record for the filter, the event, and the answer of the filter.
  type State = { eventFilter: Filter, event: Event, matched: bool }

  // fraktor-added: the one state variable.
  var state: State

  // fraktor-added: the filter for every warning has matched a warning.
  pure val initial: State = { eventFilter: ANY_WARNING_FILTER, event: EMPTY_WARNING, matched: true }

  // `cause.getStackTrace.length == 0`.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f testkit/src/main/scala/org/apache/pekko/testkit/TestEventListener.scala:335
  pure def noStackTrace(cause: ErrorCause): bool = match cause {
    | NoCause => true
    | CalledNoCause => false
    | Killed => true
    | IllegalState => false
    | AskTimeout => true
  }

  // `if (msg != null) msg.toString else "null"`.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f testkit/src/main/scala/org/apache/pekko/testkit/TestEventListener.scala:151
  pure def rendered(text: log::Text): log::Text = if (text == log::Missing) log::Null else text

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f testkit/src/main/scala/org/apache/pekko/testkit/TestEventListener.scala:153-156
  pure def textMatches(eventFilter: Filter, text: log::Text): bool = match eventFilter.mode {
    | AnyText => true
    | Exact => rendered(text) == eventFilter.text
    | Prefix => eventFilter.text == log::Empty or rendered(text) == eventFilter.text
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f testkit/src/main/scala/org/apache/pekko/testkit/TestEventListener.scala:152
  pure def sourceMatches(eventFilter: Filter, event: Event): bool = match eventFilter.source {
    | AnySource => true
    | OnlySubject => event.source == Subject
    | OnlyOther => event.source == Other
  }

  // `throwable eq Error.NoCause.getClass` matches any cause.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f testkit/src/main/scala/org/apache/pekko/testkit/TestEventListener.scala:334
  pure def causeMatches(eventFilter: Filter, event: Event): bool = match eventFilter.cause {
    | AnyCause => true
    | IsNoCause => true
    | IsCalledNoCause => event.cause == CalledNoCause
    | IsKilled => event.cause == Killed
    | IsIllegalState => event.cause == IllegalState
    | IsAskTimeout => event.cause == AskTimeout
    | IsTimeout => event.cause == AskTimeout
    | IsException => Set(Killed, IllegalState, AskTimeout).contains(event.cause)
    | IsNoStackTrace => noStackTrace(event.cause)
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f testkit/src/main/scala/org/apache/pekko/testkit/TestEventListener.scala:333-337
  pure def isError(level: log::Level): bool = match level {
    | Error => true
    | Warning => false
    | Info => false
    | Debug => false
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f testkit/src/main/scala/org/apache/pekko/testkit/TestEventListener.scala:335
  pure def fastThrow(event: Event): bool =
    event.message == log::Missing and event.causeMessage == log::Missing and noStackTrace(event.cause)

  // `ErrorFilter.matches` and `WarningFilter.matches`.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f testkit/src/main/scala/org/apache/pekko/testkit/TestEventListener.scala:332-397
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

  // fraktor-added: the start of every walk.
  action init: bool = state' = initial

  // A warning of the cases carries no cause, as `Warning(logSource, logClass, message)`.
  // `Error.NoCause` carries no cause message.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f testkit/src/main/scala/org/apache/pekko/testkit/TestEventListener.scala:100-105
  action apply(eventFilter: Filter, event: Event): bool = all {
    isError(event.level) or (event.cause == NoCause and event.causeMessage == log::Missing),
    event.cause == NoCause implies event.causeMessage == log::Missing,
    state' = { eventFilter: eventFilter, event: event, matched: matches(eventFilter, event) },
  }

  // fraktor-added: next-state relation of the model, which picks the filter and the event.
  action step: bool = {
    nondet filterLevel = LEVELS.oneOf()
    nondet filterSource = FILTER_SOURCES.oneOf()
    nondet filterCause = FILTER_CAUSES.oneOf()
    nondet mode = COMPARISONS.oneOf()
    nondet filterText = FILTER_TEXTS.oneOf()
    nondet eventLevel = LEVELS.oneOf()
    nondet source = SOURCES.oneOf()
    nondet message = TEXTS.oneOf()
    nondet cause = CAUSES.oneOf()
    nondet causeMessage = TEXTS.oneOf()
    apply(
      { level: filterLevel, source: filterSource, cause: filterCause, mode: mode, text: filterText },
      { level: eventLevel, source: source, message: message, cause: cause, causeMessage: causeMessage },
    )
  }

  // An event of another level never matches.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f testkit/src/main/scala/org/apache/pekko/testkit/TestEventListener.scala:337
  val levelMustAgree: bool = state.matched implies state.eventFilter.level == state.event.level

  // The type of the cause is checked before the rule for two missing messages.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f testkit/src/main/scala/org/apache/pekko/testkit/TestEventListener.scala:334-335
  val causeTypeComesFirst: bool =
    (isError(state.eventFilter.level) and not(causeMatches(state.eventFilter, state.event))) implies not(state.matched)

  // A filter for a class other than that of `Error.NoCause` matches no other cause.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f testkit/src/main/scala/org/apache/pekko/testkit/TestEventListener.scala:334
  val aClassAcceptsItselfAlone: bool = (isError(state.eventFilter.level) and state.matched) implies and {
    state.eventFilter.cause == IsCalledNoCause implies state.event.cause == CalledNoCause,
    state.eventFilter.cause == IsKilled implies state.event.cause == Killed,
    state.eventFilter.cause == IsIllegalState implies state.event.cause == IllegalState,
    state.eventFilter.cause == IsAskTimeout implies state.event.cause == AskTimeout,
  }

  // `class AskTimeoutException(..) extends TimeoutException(message) with NoStackTrace`:
  // a filter for any of its classes takes it where the source and the text match.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/pattern/AskSupport.scala:39
  val anAskTimeoutIsEachOfItsClasses: bool = (and {
    isError(state.eventFilter.level),
    isError(state.event.level),
    ASK_TIMEOUT_CLASSES.contains(state.eventFilter.cause),
    state.event.cause == AskTimeout,
    sourceMatches(state.eventFilter, state.event),
    textMatches(state.eventFilter, state.event.message),
  }) implies state.matched

  // A filter for a class above others takes no cause outside of it.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f testkit/src/main/scala/org/apache/pekko/testkit/TestEventListener.scala:334
  val aParentAcceptsItsSubclassesAlone: bool = (isError(state.eventFilter.level) and state.matched) implies and {
    state.eventFilter.cause == IsTimeout implies state.event.cause == AskTimeout,
    state.eventFilter.cause == IsException implies not(Set(NoCause, CalledNoCause).contains(state.event.cause)),
    state.eventFilter.cause == IsNoStackTrace implies not(Set(CalledNoCause, IllegalState).contains(state.event.cause)),
  }

  // Two missing messages and an empty stack trace match whatever the source and the text.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f testkit/src/main/scala/org/apache/pekko/testkit/TestEventListener.scala:335
  val noStackTraceWithoutMessagesMatches: bool = (and {
    state.eventFilter.level == state.event.level,
    isError(state.eventFilter.level),
    causeMatches(state.eventFilter, state.event),
    fastThrow(state.event),
  }) implies state.matched

  // An ordinary cause without messages is compared as the text "null".
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f testkit/src/main/scala/org/apache/pekko/testkit/TestEventListener.scala:335-336
  val ordinaryCauseWithoutMessagesReadsNull: bool = (and {
    state.eventFilter.level == state.event.level,
    isError(state.eventFilter.level),
    causeMatches(state.eventFilter, state.event),
    state.event.message == log::Missing,
    state.event.causeMessage == log::Missing,
    not(noStackTrace(state.event.cause)),
  }) implies
    (state.matched == (sourceMatches(state.eventFilter, state.event) and textMatches(state.eventFilter, log::Null)))

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f testkit/src/main/scala/org/apache/pekko/testkit/TestEventListener.scala:151
  val missingMessageReadsAsNull: bool = (not(isError(state.event.level)) and state.event.message == log::Missing)
    implies (state.matched == matches(state.eventFilter, { ...state.event, message: log::Null }))

  // An empty message is not a missing one.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f testkit/src/main/scala/org/apache/pekko/testkit/TestEventListener.scala:151-154
  val emptyIsNotMissing: bool = (and {
    state.eventFilter.mode == Exact,
    state.eventFilter.text == log::Null,
    state.event.message == log::Empty,
    state.event.causeMessage != log::Missing,
    state.event.causeMessage != log::Null,
  }) implies not(state.matched)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f testkit/src/main/scala/org/apache/pekko/testkit/TestEventListener.scala:332-397
  val invariant: bool = and {
    levelMustAgree,
    causeTypeComesFirst,
    aClassAcceptsItselfAlone,
    anAskTimeoutIsEachOfItsClasses,
    aParentAcceptsItsSubclassesAlone,
    noStackTraceWithoutMessagesMatches,
    ordinaryCauseWithoutMessagesReadsNull,
    missingMessageReadsAsNull,
    emptyIsNotMissing,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f testkit/src/main/scala/org/apache/pekko/testkit/TestEventListener.scala:335
  run noCauseWithoutMessagesMatchesAnySourceAndTextTest = init
    .then(apply(OTHER_BOOM_FILTER, SILENT_ERROR)).expect(state.matched and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f testkit/src/main/scala/org/apache/pekko/testkit/TestEventListener.scala:335
  run killedWithoutMessagesMatchesAnySourceAndTextTest = init
    .then(apply(OTHER_BOOM_FILTER, { ...SILENT_ERROR, cause: Killed })).expect(state.matched and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f testkit/src/test/scala/org/apache/pekko/testkit/TestEventListenerSpec.scala:41-50
  run causeTypeIsCheckedBeforeTheNullRuleTest = init
    .then(apply({ ...OTHER_BOOM_FILTER, cause: IsIllegalState }, { ...SILENT_ERROR, cause: Killed }))
    .expect(not(state.matched) and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f testkit/src/main/scala/org/apache/pekko/testkit/TestEventListener.scala:335-336
  run ordinaryCauseWithoutMessagesNeedsNullTextTest = init
    .then(apply(OTHER_BOOM_FILTER, { ...SILENT_ERROR, cause: IllegalState })).expect(not(state.matched) and invariant)
    .then(apply(
      { ...OTHER_BOOM_FILTER, source: OnlySubject, text: log::Null }, { ...SILENT_ERROR, cause: IllegalState }
    ))
    .expect(state.matched and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f testkit/src/main/scala/org/apache/pekko/testkit/TestEventListener.scala:334-336
  run aCauseCalledNoCauseIsAnOrdinaryOneTest = init
    .then(apply(OTHER_BOOM_FILTER, { ...SILENT_ERROR, cause: CalledNoCause })).expect(not(state.matched) and invariant)
    .then(apply({ ...OTHER_BOOM_FILTER, cause: IsCalledNoCause }, SILENT_ERROR))
    .expect(not(state.matched) and invariant)
    .then(apply(
      { ...OTHER_BOOM_FILTER, cause: IsCalledNoCause, mode: AnyText, source: AnySource },
      { ...SILENT_ERROR, cause: CalledNoCause }
    ))
    .expect(state.matched and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/pattern/AskSupport.scala:39
  run anAskTimeoutIsEachOfItsClassesTest = init
    .then(apply(ASK_TIMEOUT_FILTER, ASK_TIMEOUT_ERROR)).expect(state.matched and invariant)
    .then(apply({ ...ASK_TIMEOUT_FILTER, cause: IsTimeout }, ASK_TIMEOUT_ERROR)).expect(state.matched and invariant)
    .then(apply({ ...ASK_TIMEOUT_FILTER, cause: IsException }, ASK_TIMEOUT_ERROR)).expect(state.matched and invariant)
    .then(apply({ ...ASK_TIMEOUT_FILTER, cause: IsNoStackTrace }, ASK_TIMEOUT_ERROR))
    .expect(state.matched and invariant)
    .then(apply({ ...ASK_TIMEOUT_FILTER, cause: IsTimeout }, { ...ASK_TIMEOUT_ERROR, cause: IllegalState }))
    .expect(not(state.matched) and invariant)
    .then(apply({ ...ASK_TIMEOUT_FILTER, cause: IsKilled }, ASK_TIMEOUT_ERROR))
    .expect(not(state.matched) and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f testkit/src/main/scala/org/apache/pekko/testkit/TestEventListener.scala:336
  run oneMissingMessageIsComparedThroughTheOtherTest = init
    .then(apply(
      { ...OTHER_BOOM_FILTER, source: AnySource }, { ...SILENT_ERROR, cause: Killed, causeMessage: log::Boom }
    ))
    .expect(state.matched and invariant)
    .then(apply(
      { ...OTHER_BOOM_FILTER, source: AnySource, text: log::Empty },
      { ...SILENT_ERROR, cause: Killed, causeMessage: log::Boom }
    ))
    .expect(not(state.matched) and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f testkit/src/main/scala/org/apache/pekko/testkit/TestEventListener.scala:151
  run missingWarningReadsAsNullTest = init
    .then(apply(NULL_WARNING_FILTER, SILENT_WARNING)).expect(state.matched and invariant)
    .then(apply({ ...NULL_WARNING_FILTER, mode: Prefix }, SILENT_WARNING)).expect(state.matched and invariant)
    .then(apply({ ...NULL_WARNING_FILTER, text: log::Empty }, SILENT_WARNING))
    .expect(not(state.matched) and invariant)
    .then(apply(NULL_WARNING_FILTER, EMPTY_WARNING)).expect(not(state.matched) and invariant)
}
