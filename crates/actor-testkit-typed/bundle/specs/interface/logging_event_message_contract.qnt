// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// spec-version: 0.2.0
//
// The message and the throwable of the `LoggingEvent` the typed testkit makes
// from a kernel log event, and how `LoggingTestKit` matches the message
// (#1408, #3877, #3939).
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: slf4j/src/main/scala/org/apache/pekko/event/slf4j/Slf4jLogger.scala:94-128, actor-testkit-typed/src/main/scala/org/apache/pekko/actor/testkit/typed/internal/TestAppender.scala:86-113, actor-testkit-typed/src/main/scala/org/apache/pekko/actor/testkit/typed/internal/LoggingTestKitImpl.scala:61-74
// spec: actor-testkit-typed/src/test/scala/org/apache/pekko/actor/testkit/typed/scaladsl/LoggingEventFilterSpec.scala:82-86, actor-testkit-typed/src/test/scala/org/apache/pekko/actor/testkit/typed/scaladsl/LoggingEventFilterSpec.scala:134-137, actor-typed-tests/src/test/scala/org/apache/pekko/actor/typed/scaladsl/ActorLoggingSpec.scala:193-203
// Differences: none.
//
// - `Slf4jLogger.receive` logs an error with its message, or
//   `cause.getLocalizedMessage` when the message is null and the cause is not
//   `Error.NoCause`; a warning with a cause with its message, or its cause's
//   message; an info or a debug event as `"{}"` with the message as the
//   argument.
// - It passes the cause itself on as the throwable of an error, unless it is
//   `Error.NoCause`, and of a warning with a cause. `TestAppender` keeps that
//   throwable, so a test can read its message (`ActorLoggingSpec` compares
//   `event.throwable` with the logged cause).
// - `Error.NoCause` is one object, which `Slf4jLogger` compares by identity. A
//   cause of another class is kept whatever it is called, so `cause` tells the
//   two apart and `causeName` decides nothing.
// - `TestAppender` keeps `getFormattedMessage`. On the published Pekko 2.0.0
//   jars it is null for an error or a warning whose message and cause message
//   are null, and `"null"` for an info or a debug event with a null message.
//   The specs of Pekko log no null message.
// - `LoggingTestKitImpl.matches` reads a null message as empty text for the
//   contained text and the pattern only; a custom predicate sees the message
//   as the event has it.
module logging_event_message_contract {
  import event_stream_subscriptions_rules.* from "../../../../actor/kernel/specs/interface/event_stream_subscriptions_contract"

  // fraktor-added: the texts of a message, of the event or of its cause.
  pure val TEXTS = Set(Missing, Boom, Empty, Null)

  // An event of any level without a cause.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/event/Logging.scala:816-937
  pure val EVENTS_WITHOUT_CAUSE = tuples(Set(Error, Warning, Info, Debug), TEXTS)
    .map(((level, message)) =>
      { level: level, message: message, cause: Absent, causeName: Unnamed, causeMessage: Missing })

  // fraktor-added: every cause of an event with a name it may have.
  pure val NAMED_CAUSES = Set((NoCause, NamedNoCause), (Real, NamedNoCause), (Real, NamedOther))

  // An error or a warning with a cause, which no other event carries.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/event/Logging.scala:816-898
  pure val EVENTS_WITH_CAUSE = tuples(Set(Error, Warning), TEXTS, NAMED_CAUSES, TEXTS)
    .map(((level, message, named, text)) =>
      { level: level, message: message, cause: named._1, causeName: named._2, causeMessage: text })

  // fraktor-added: every kit of the conditions of the model.
  pure val KITS = tuples(
    Set(AnyText, ContainsEmpty, ContainsNull, ContainsBoom),
    Set(AnyPattern, OnlyEmpty, OnlyNull),
    Set(NoCustom, IsMissing, IsEmpty, IsNull)
  ).map(((needle, pattern, custom)) => { needle: needle, pattern: pattern, custom: custom })

  // fraktor-added: the kit without a condition.
  pure val ANY_FILTER: Filter = { needle: AnyText, pattern: AnyPattern, custom: NoCustom }

  // fraktor-added: an error without a message, whose cause is NoCause and has one.
  pure val MISSING_ERROR: Event =
    { level: Error, message: Missing, cause: NoCause, causeName: NamedNoCause, causeMessage: Boom }

  // fraktor-added: an error with a message, whose cause is a real one called NoCause.
  pure val ERROR_CALLED_NO_CAUSE: Event =
    { level: Error, message: Boom, cause: Real, causeName: NamedNoCause, causeMessage: Null }

  // fraktor-added: a warning without a message and without a cause.
  pure val MISSING_WARNING: Event =
    { level: Warning, message: Missing, cause: Absent, causeName: Unnamed, causeMessage: Missing }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-testkit-typed/src/main/scala/org/apache/pekko/actor/testkit/typed/internal/LoggingTestKitImpl.scala:49
  type Contains = AnyText | ContainsEmpty | ContainsNull | ContainsBoom

  // `^$` and `^null$`.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-testkit-typed/src/main/scala/org/apache/pekko/actor/testkit/typed/internal/LoggingTestKitImpl.scala:50
  type Pattern = AnyPattern | OnlyEmpty | OnlyNull

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-testkit-typed/src/main/scala/org/apache/pekko/actor/testkit/typed/internal/LoggingTestKitImpl.scala:54
  type Custom = NoCustom | IsMissing | IsEmpty | IsNull

  // fraktor-added: what the kernel calls a cause. A real one may be called as `Error.NoCause` is.
  type CauseName = Unnamed | NamedNoCause | NamedOther

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/event/Logging.scala:816-937
  type Event = { level: Level, message: Text, cause: Cause, causeName: CauseName, causeMessage: Text }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-testkit-typed/src/main/scala/org/apache/pekko/actor/testkit/typed/internal/LoggingTestKitImpl.scala:44-54
  type Filter = { needle: Contains, pattern: Pattern, custom: Custom }

  // The throwable of a LoggingEvent, with its `getMessage`.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-testkit-typed/src/main/scala/org/apache/pekko/actor/testkit/typed/LoggingEvent.scala:57-65
  type Throwable = NoThrowable | Thrown({ message: Text })

  // fraktor-added: one record for the event, the kit, and what a test sees of them.
  type State = { event: Event, kit: Filter, converted: Text, throwable: Throwable, matched: bool }

  // fraktor-added: the one state variable.
  var state: State

  // fraktor-added: an info event with a message, matched by the kit without a condition.
  pure val initial: State = {
    event: { level: Info, message: Boom, cause: Absent, causeName: Unnamed, causeMessage: Missing },
    kit: ANY_FILTER,
    converted: Boom,
    throwable: NoThrowable,
    matched: true,
  }

  // The message of the LoggingEvent, `Missing` for Pekko's null.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f slf4j/src/main/scala/org/apache/pekko/event/slf4j/Slf4jLogger.scala:94-128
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

  // The throwable of the LoggingEvent.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f slf4j/src/main/scala/org/apache/pekko/event/slf4j/Slf4jLogger.scala:94-128
  pure def thrown(event: Event): Throwable = match event.level {
    | Error => if (event.cause == Real) Thrown({ message: event.causeMessage }) else NoThrowable
    | Warning => if (event.cause != Absent) Thrown({ message: event.causeMessage }) else NoThrowable
    | Info => NoThrowable
    | Debug => NoThrowable
  }

  // `messageOrEmpty`.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-testkit-typed/src/main/scala/org/apache/pekko/actor/testkit/typed/internal/LoggingTestKitImpl.scala:73-74
  pure def orEmpty(text: Text): Text = if (text == Missing) Empty else text

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-testkit-typed/src/main/scala/org/apache/pekko/actor/testkit/typed/internal/LoggingTestKitImpl.scala:64
  pure def containsText(text: Text, needle: Contains): bool = match needle {
    | AnyText => true
    | ContainsEmpty => true
    | ContainsNull => orEmpty(text) == Null
    | ContainsBoom => orEmpty(text) == Boom
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-testkit-typed/src/main/scala/org/apache/pekko/actor/testkit/typed/internal/LoggingTestKitImpl.scala:65
  pure def patternMatches(text: Text, pattern: Pattern): bool = match pattern {
    | AnyPattern => true
    | OnlyEmpty => orEmpty(text) == Empty
    | OnlyNull => orEmpty(text) == Null
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-testkit-typed/src/main/scala/org/apache/pekko/actor/testkit/typed/internal/LoggingTestKitImpl.scala:68
  pure def customHolds(text: Text, custom: Custom): bool = match custom {
    | NoCustom => true
    | IsMissing => text == Missing
    | IsEmpty => text == Empty
    | IsNull => text == Null
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-testkit-typed/src/main/scala/org/apache/pekko/actor/testkit/typed/internal/LoggingTestKitImpl.scala:61-71
  pure def matches(kit: Filter, text: Text): bool = and {
    containsText(text, kit.needle),
    patternMatches(text, kit.pattern),
    customHolds(text, kit.custom),
  }

  // fraktor-added: the start of every walk.
  action init: bool = state' = initial

  // fraktor-added: an event and a kit, with what a test sees of them.
  action observe(event: Event, kit: Filter, text: Text, matched: bool): bool =
    state' = { event: event, kit: kit, converted: text, throwable: thrown(event), matched: matched }

  // fraktor-added: an event converted with a throwable of its own.
  action observeThrowable(event: Event, kit: Filter, throwable: Throwable): bool =
    state' = {
      event: event,
      kit: kit,
      converted: converted(event),
      throwable: throwable,
      matched: matches(kit, converted(event)),
    }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-testkit-typed/src/main/scala/org/apache/pekko/actor/testkit/typed/internal/TestAppender.scala:102-122
  action convertEvent(event: Event, kit: Filter): bool =
    observe(event, kit, converted(event), matches(kit, converted(event)))

  // fraktor-added: picks the event and the kit.
  action convert: bool = {
    nondet event = EVENTS_WITHOUT_CAUSE.union(EVENTS_WITH_CAUSE).oneOf()
    nondet kit = KITS.oneOf()
    convertEvent(event, kit)
  }

  // fraktor-added: next-state relation of the model.
  action step: bool = any { convert }

  // fraktor-added: negative control, a warning that leaves out NoCause, as only an error does.
  action mutantWarningLeavesOutNoCause: bool = {
    nondet event = TEXTS.exclude(Set(Missing))
      .map(text => { level: Warning, message: Missing, cause: NoCause, causeName: NamedNoCause, causeMessage: text })
      .oneOf()
    nondet kit = Set(ANY_FILTER).oneOf()
    observe(event, kit, Missing, true)
  }

  // fraktor-added: negative control, the text null for a missing error message, as before #1408.
  action mutantMissingErrorConvertedToNull: bool = {
    nondet event = TEXTS
      .map(text => { level: Error, message: Missing, cause: NoCause, causeName: NamedNoCause, causeMessage: text })
      .oneOf()
    nondet kit = Set(ANY_FILTER).oneOf()
    observe(event, kit, Null, true)
  }

  // fraktor-added: negative control, a contained text and a pattern that read a missing message as null.
  action mutantMissingReadAsNullInMatching: bool = {
    nondet event = Set(MISSING_WARNING).oneOf()
    nondet kit = Set(
      { ...ANY_FILTER, needle: ContainsNull },
      { ...ANY_FILTER, pattern: OnlyEmpty },
      { ...ANY_FILTER, pattern: OnlyNull }
    ).oneOf()
    observe(event, kit, Missing, matches(kit, Null))
  }

  // fraktor-added: negative control, a custom predicate that sees a missing message as empty text.
  action mutantCustomSeesMissingAsEmpty: bool = {
    nondet event = Set(MISSING_WARNING).oneOf()
    nondet kit = Set({ ...ANY_FILTER, custom: IsMissing }, { ...ANY_FILTER, custom: IsEmpty }).oneOf()
    observe(event, kit, Missing, matches(kit, Empty))
  }

  // fraktor-added: negative control, a throwable without the message of the cause, as before #3877.
  action mutantThrowableLosesItsMessage: bool = {
    nondet event = tuples(Set(Error, Warning), TEXTS.exclude(Set(Missing)))
      .map(((level, text)) =>
        { level: level, message: Boom, cause: Real, causeName: NamedOther, causeMessage: text })
      .oneOf()
    nondet kit = Set(ANY_FILTER).oneOf()
    observeThrowable(event, kit, Thrown({ message: Missing }))
  }

  // fraktor-added: negative control, an error that hands NoCause on as its throwable, as before #3877.
  action mutantErrorThrowsNoCause: bool = {
    nondet event = TEXTS
      .map(text => { level: Error, message: Boom, cause: NoCause, causeName: NamedNoCause, causeMessage: text })
      .oneOf()
    nondet kit = Set(ANY_FILTER).oneOf()
    observeThrowable(event, kit, Thrown({ message: event.causeMessage }))
  }

  // fraktor-added: negative control, an error that takes a real cause for NoCause by its name, as before #3939.
  action mutantCauseToldByItsName: bool = {
    nondet event = TEXTS.map(text => { ...ERROR_CALLED_NO_CAUSE, causeMessage: text }).oneOf()
    nondet kit = Set(ANY_FILTER).oneOf()
    observeThrowable(event, kit, NoThrowable)
  }

  // fraktor-added: walks that may take the mutant.
  action mutantStepWarningLeavesOutNoCause: bool = any { convert, mutantWarningLeavesOutNoCause }

  // fraktor-added: walks that may take the mutant.
  action mutantStepMissingErrorConvertedToNull: bool = any { convert, mutantMissingErrorConvertedToNull }

  // fraktor-added: walks that may take the mutant.
  action mutantStepMissingReadAsNullInMatching: bool = any { convert, mutantMissingReadAsNullInMatching }

  // fraktor-added: walks that may take the mutant.
  action mutantStepCustomSeesMissingAsEmpty: bool = any { convert, mutantCustomSeesMissingAsEmpty }

  // fraktor-added: walks that may take the mutant.
  action mutantStepThrowableLosesItsMessage: bool = any { convert, mutantThrowableLosesItsMessage }

  // fraktor-added: walks that may take the mutant.
  action mutantStepErrorThrowsNoCause: bool = any { convert, mutantErrorThrowsNoCause }

  // fraktor-added: walks that may take the mutant.
  action mutantStepCauseToldByItsName: bool = any { convert, mutantCauseToldByItsName }

  // A message the event carries, empty text included, is kept.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f slf4j/src/main/scala/org/apache/pekko/event/slf4j/Slf4jLogger.scala:98-127
  val presentMessageIsKept: bool = state.event.message != Missing implies state.converted == state.event.message

  // A missing error message takes the message of a cause other than NoCause.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f slf4j/src/main/scala/org/apache/pekko/event/slf4j/Slf4jLogger.scala:96-104
  val errorTakesRealCauseMessage: bool = (state.event.level == Error and state.event.message == Missing)
    implies (state.converted == (if (state.event.cause == Real) state.event.causeMessage else Missing))

  // A missing warning message takes the message of any cause it carries.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f slf4j/src/main/scala/org/apache/pekko/event/slf4j/Slf4jLogger.scala:109-117
  val warningTakesAnyCauseMessage: bool = (state.event.level == Warning and state.event.message == Missing)
    implies (state.converted == (if (state.event.cause != Absent) state.event.causeMessage else Missing))

  // A missing info or debug message is formatted as null.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f slf4j/src/main/scala/org/apache/pekko/event/slf4j/Slf4jLogger.scala:120-128
  val infoAndDebugFormatNull: bool = ((state.event.level == Info or state.event.level == Debug)
    and state.event.message == Missing) implies state.converted == Null

  // The throwable of an error or a warning is its cause, with the message of the cause.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f slf4j/src/main/scala/org/apache/pekko/event/slf4j/Slf4jLogger.scala:96-114
  val throwableKeepsTheCauseMessage: bool = state.event.cause == Real
    implies state.throwable == Thrown({ message: state.event.causeMessage })

  // Only an error leaves out NoCause.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f slf4j/src/main/scala/org/apache/pekko/event/slf4j/Slf4jLogger.scala:96-114
  val onlyAnErrorHidesNoCause: bool = state.event.cause == NoCause implies
    (state.throwable == NoThrowable iff state.event.level == Error)

  // An event without a cause has no throwable.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-testkit-typed/src/main/scala/org/apache/pekko/actor/testkit/typed/internal/TestAppender.scala:89-93
  val noThrowableWithoutCause: bool = state.event.cause == Absent implies state.throwable == NoThrowable

  // The contained text and the pattern read a missing message as empty text;
  // a custom predicate does not.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-testkit-typed/src/main/scala/org/apache/pekko/actor/testkit/typed/internal/LoggingTestKitImpl.scala:61-74
  val textAndPatternReadMissingAsEmpty: bool = state.converted == Missing implies
    state.matched == and {
      containsText(Empty, state.kit.needle),
      patternMatches(Empty, state.kit.pattern),
      state.kit.custom == NoCustom or state.kit.custom == IsMissing,
    }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f slf4j/src/main/scala/org/apache/pekko/event/slf4j/Slf4jLogger.scala:94-128
  val invariant: bool = and {
    presentMessageIsKept,
    errorTakesRealCauseMessage,
    warningTakesAnyCauseMessage,
    infoAndDebugFormatNull,
    throwableKeepsTheCauseMessage,
    onlyAnErrorHidesNoCause,
    noThrowableWithoutCause,
    textAndPatternReadMissingAsEmpty,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-testkit-typed/src/test/scala/org/apache/pekko/actor/testkit/typed/scaladsl/LoggingEventFilterSpec.scala:82-86
  run presentMessageMatchesTest = init
    .then(convertEvent({ ...MISSING_ERROR, message: Boom }, { ...ANY_FILTER, needle: ContainsBoom }))
    .expect(state.converted == Boom and state.matched and invariant)
    .then(convertEvent({ ...MISSING_ERROR, message: Boom }, { ...ANY_FILTER, needle: ContainsNull }))
    .expect(state.converted == Boom and not(state.matched) and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f slf4j/src/main/scala/org/apache/pekko/event/slf4j/Slf4jLogger.scala:96-114
  run onlyAnErrorLeavesOutNoCauseTest = init
    .then(convertEvent(MISSING_ERROR, ANY_FILTER)).expect(state.converted == Missing and invariant)
    .then(convertEvent({ ...MISSING_ERROR, level: Warning }, ANY_FILTER)).expect(state.converted == Boom and invariant)
    .then(convertEvent({ ...MISSING_ERROR, cause: Real }, ANY_FILTER)).expect(state.converted == Boom and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f slf4j/src/main/scala/org/apache/pekko/event/slf4j/Slf4jLogger.scala:120-128
  run infoAndDebugFormatNullTest = init
    .then(convertEvent({ ...MISSING_WARNING, level: Info }, ANY_FILTER)).expect(state.converted == Null and invariant)
    .then(convertEvent({ ...MISSING_WARNING, level: Debug }, ANY_FILTER)).expect(state.converted == Null and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-testkit-typed/src/main/scala/org/apache/pekko/actor/testkit/typed/internal/LoggingTestKitImpl.scala:61-74
  run missingEmptyAndNullStayApartTest = init
    .then(convertEvent(MISSING_WARNING, { ...ANY_FILTER, pattern: OnlyEmpty })).expect(state.matched and invariant)
    .then(convertEvent(MISSING_WARNING, { ...ANY_FILTER, pattern: OnlyNull })).expect(not(state.matched) and invariant)
    .then(convertEvent(MISSING_WARNING, { ...ANY_FILTER, needle: ContainsNull })).expect(not(state.matched) and invariant)
    .then(convertEvent(MISSING_WARNING, { ...ANY_FILTER, custom: IsMissing })).expect(state.matched and invariant)
    .then(convertEvent(MISSING_WARNING, { ...ANY_FILTER, custom: IsEmpty })).expect(not(state.matched) and invariant)
    .then(convertEvent({ ...MISSING_WARNING, message: Empty }, { ...ANY_FILTER, custom: IsEmpty }))
    .expect(state.matched and invariant)
    .then(convertEvent({ ...MISSING_WARNING, message: Null }, { ...ANY_FILTER, pattern: OnlyNull }))
    .expect(state.matched and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed-tests/src/test/scala/org/apache/pekko/actor/typed/scaladsl/ActorLoggingSpec.scala:193-203
  run throwableKeepsTheCauseMessageTest = init
    .then(convertEvent({ ...ERROR_CALLED_NO_CAUSE, level: Warning, causeName: NamedOther }, ANY_FILTER))
    .expect(state.converted == Boom and state.throwable == Thrown({ message: Null }) and invariant)
    .then(convertEvent({ ...ERROR_CALLED_NO_CAUSE, level: Error, causeName: NamedOther }, ANY_FILTER))
    .expect(state.converted == Boom and state.throwable == Thrown({ message: Null }) and invariant)
    .then(convertEvent({ ...ERROR_CALLED_NO_CAUSE, level: Warning, causeMessage: Missing }, ANY_FILTER))
    .expect(state.throwable == Thrown({ message: Missing }) and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f slf4j/src/main/scala/org/apache/pekko/event/slf4j/Slf4jLogger.scala:96-114
  run onlyAnErrorHidesNoCauseTest = init
    .then(convertEvent(MISSING_ERROR, ANY_FILTER)).expect(state.throwable == NoThrowable and invariant)
    .then(convertEvent({ ...MISSING_ERROR, level: Warning }, ANY_FILTER))
    .expect(state.throwable == Thrown({ message: Boom }) and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f slf4j/src/main/scala/org/apache/pekko/event/slf4j/Slf4jLogger.scala:96-104
  run realCauseCalledNoCauseIsKeptTest = init
    .then(convertEvent(ERROR_CALLED_NO_CAUSE, ANY_FILTER))
    .expect(state.converted == Boom and state.throwable == Thrown({ message: Null }) and invariant)
    .then(convertEvent({ ...ERROR_CALLED_NO_CAUSE, message: Missing }, ANY_FILTER))
    .expect(state.converted == Null and state.throwable == Thrown({ message: Null }) and invariant)
    .then(convertEvent({ ...ERROR_CALLED_NO_CAUSE, cause: NoCause }, ANY_FILTER))
    .expect(state.converted == Boom and state.throwable == NoThrowable and invariant)

  // fraktor-added: the negative control breaks its invariant.
  run mutantWarningLeavesOutNoCauseTest = init
    .then(mutantWarningLeavesOutNoCause).expect(not(warningTakesAnyCauseMessage) and not(invariant))

  // fraktor-added: the negative control of #1408 breaks its invariant.
  run mutantMissingErrorConvertedToNullTest = init
    .then(mutantMissingErrorConvertedToNull).expect(not(errorTakesRealCauseMessage) and not(invariant))

  // fraktor-added: the negative control breaks its invariant.
  run mutantMissingReadAsNullInMatchingTest = init
    .then(mutantMissingReadAsNullInMatching).expect(not(textAndPatternReadMissingAsEmpty) and not(invariant))

  // fraktor-added: the negative control breaks its invariant.
  run mutantCustomSeesMissingAsEmptyTest = init
    .then(mutantCustomSeesMissingAsEmpty).expect(not(textAndPatternReadMissingAsEmpty) and not(invariant))

  // fraktor-added: the negative control of #3877 breaks its invariant.
  run mutantThrowableLosesItsMessageTest = init
    .then(mutantThrowableLosesItsMessage).expect(not(throwableKeepsTheCauseMessage) and not(invariant))

  // fraktor-added: the negative control breaks its invariant.
  run mutantErrorThrowsNoCauseTest = init
    .then(mutantErrorThrowsNoCause).expect(not(onlyAnErrorHidesNoCause) and not(invariant))

  // fraktor-added: the negative control of #3939 breaks its invariant.
  run mutantCauseToldByItsNameTest = init
    .then(mutantCauseToldByItsName).expect(not(throwableKeepsTheCauseMessage) and not(invariant))
}
