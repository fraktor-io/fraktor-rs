// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// spec-version: 0.2.0
//
// The text that a logger writes for each value of the diagnostic context of an
// event: the line of `StdOutLogger` and the MDC of `Slf4jLogger` (#3996).
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: actor/src/main/scala/org/apache/pekko/event/Logging.scala:1092-1097, slf4j/src/main/scala/org/apache/pekko/event/slf4j/Slf4jLogger.scala:135-159
// spec: slf4j/src/test/scala/org/apache/pekko/event/slf4j/Slf4jLoggerSpec.scala:179-192, slf4j/src/test/scala/org/apache/pekko/event/slf4j/Slf4jLoggerSpec.scala:202-214
// Differences: none.
//
// - `formatMDC` interpolates each value, and `withMdc` puts the
//   `String.valueOf` of each value. Both write a null as `null`, a string as
//   the string itself, and another object as its `toString`.
// - `formatMDC` writes nothing for an empty MDC, and one `[key:value]` for
//   each entry of another. The order of the entries is that of a Scala `Map`,
//   which the contract leaves open.
// - The MDC is a `Map[String, Any]` in Pekko, so a null is a value of it. A
//   caller here holds a string that may be absent in an optional type, and an
//   absent string stands for the null. What holds a string changes no text.
module mdc_value_text_contract {
  // The keys of the MDC of both cases.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f slf4j/src/test/scala/org/apache/pekko/event/slf4j/Slf4jLoggerSpec.scala:182
  pure val KEYS: Set[Key] = Set(TicketNumber, TicketDesc)

  // fraktor-added: the strings. One reads like a null, and one has quotes of its own.
  pure val TEXTS: Set[Text] = Set(Description, Empty, NullWord, Quoting)

  // fraktor-added: both types that hold a string.
  pure val HOLDERS: Set[Holder] = Set(Owned, Borrowed)

  // fraktor-added: every string in every type that holds it.
  pure val STRINGS: Set[Value] = tuples(TEXTS, HOLDERS, Set(true, false))
    .map(((text, holder, optional)) => StringValue({ text: text, holder: holder, optional: optional }))

  // fraktor-added: every value of the model.
  pure val VALUES: Set[Value] = STRINGS
    .union(HOLDERS.map(holder => NullString(holder)))
    .union(Set(Number, Custom))

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f slf4j/src/test/scala/org/apache/pekko/event/slf4j/Slf4jLoggerSpec.scala:182
  type Key = TicketNumber | TicketDesc

  // fraktor-added: what a string reads.
  type Text = Description | Empty | NullWord | Quoting

  // fraktor-added: whether the caller owns the text of a string or borrows it.
  type Holder = Owned | Borrowed

  // A value of the MDC: a null, a string, the number of a ticket, or an object of the application.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/event/Logging.scala:1176
  type Value =
    | NullString(Holder)
    | StringValue({ text: Text, holder: Holder, optional: bool })
    | Number
    | Custom

  // fraktor-added: what a logger wrote for a value. The last three are the texts of a debugger, which no logger writes.
  type Written =
    | WroteDescription
    | WroteEmpty
    | WroteNull
    | WroteQuoting
    | WroteNumber
    | WroteCustom
    | WroteNone
    | WroteSome
    | WroteInQuotes

  // fraktor-added: one record for the MDC of the last event, and what each logger wrote for it.
  type State = { mdc: Key -> Value, line: Key -> Written, fields: Key -> Written }

  // fraktor-added: the one state variable.
  var state: State

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/event/Logging.scala:1178
  pure val initial: State = { mdc: Map(), line: Map(), fields: Map() }

  // fraktor-added: a string as it is.
  pure def itself(text: Text): Written = match text {
    | Description => WroteDescription
    | Empty => WroteEmpty
    | NullWord => WroteNull
    | Quoting => WroteQuoting
  }

  // The text of `String.valueOf`, which an interpolated string has for a value too.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f slf4j/src/main/scala/org/apache/pekko/event/slf4j/Slf4jLogger.scala:153
  pure def valueOf(value: Value): Written = match value {
    | NullString(_) => WroteNull
    | StringValue(string) => itself(string.text)
    | Number => WroteNumber
    | Custom => WroteCustom
  }

  // What the line of `StdOutLogger` has for each key.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/event/Logging.scala:1092-1097
  pure def formatMDC(mdc: Key -> Value): Key -> Written = mdc.keys().mapBy(key => valueOf(mdc.get(key)))

  // What `Slf4jLogger` puts in the MDC of SLF4J for each key.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f slf4j/src/main/scala/org/apache/pekko/event/slf4j/Slf4jLogger.scala:153
  pure def withMdc(mdc: Key -> Value): Key -> Written = mdc.keys().mapBy(key => valueOf(mdc.get(key)))

  // fraktor-added: the start of every walk, an event without an MDC.
  action init: bool = state' = initial

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/event/Logging.scala:1060-1074
  action logEvent(mdc: Key -> Value): bool = state' = { mdc: mdc, line: formatMDC(mdc), fields: withMdc(mdc) }

  // fraktor-added: picks the keys that are present, and a value for each.
  action log: bool = {
    nondet present = KEYS.powerset().oneOf()
    nondet number = VALUES.oneOf()
    nondet description = VALUES.oneOf()
    logEvent(present.mapBy(key => if (key == TicketNumber) number else description))
  }

  // fraktor-added: next-state relation of the model.
  action step: bool = any { log }

  // fraktor-added: negative control, a line with the debug text of a null, as before #3996.
  action mutantLineWritesNone: bool = {
    nondet description = HOLDERS.map(holder => NullString(holder)).oneOf()
    val mdc = Map(TicketDesc -> description)
    state' = { mdc: mdc, line: Map(TicketDesc -> WroteNone), fields: withMdc(mdc) }
  }

  // fraktor-added: negative control, a line with the debug text of an optional string, as before #3996.
  action mutantLineWritesSome: bool = {
    nondet description = HOLDERS
      .map(holder => StringValue({ text: Description, holder: holder, optional: true })).oneOf()
    val mdc = Map(TicketDesc -> description)
    state' = { mdc: mdc, line: Map(TicketDesc -> WroteSome), fields: withMdc(mdc) }
  }

  // fraktor-added: negative control, a line with a borrowed string in quotes, as before #3996.
  action mutantLineWritesInQuotes: bool = {
    nondet description = Set(StringValue({ text: Description, holder: Borrowed, optional: false })).oneOf()
    val mdc = Map(TicketDesc -> description)
    state' = { mdc: mdc, line: Map(TicketDesc -> WroteInQuotes), fields: withMdc(mdc) }
  }

  // fraktor-added: negative control, a line without the entry of a null.
  action mutantLineLeavesOutNull: bool = {
    nondet description = HOLDERS.map(holder => NullString(holder)).oneOf()
    val mdc = Map(TicketDesc -> description)
    state' = { mdc: mdc, line: Map(), fields: withMdc(mdc) }
  }

  // fraktor-added: negative control, a field with the debug text of a null.
  action mutantFieldsHaveNone: bool = {
    nondet description = HOLDERS.map(holder => NullString(holder)).oneOf()
    val mdc = Map(TicketDesc -> description)
    state' = { mdc: mdc, line: formatMDC(mdc), fields: Map(TicketDesc -> WroteNone) }
  }

  // fraktor-added: negative control, a field with the debug text of an optional string.
  action mutantFieldsHaveSome: bool = {
    nondet description = HOLDERS
      .map(holder => StringValue({ text: Description, holder: holder, optional: true })).oneOf()
    val mdc = Map(TicketDesc -> description)
    state' = { mdc: mdc, line: formatMDC(mdc), fields: Map(TicketDesc -> WroteSome) }
  }

  // fraktor-added: walks that may take the mutant.
  action mutantStepLineWritesNone: bool = any { log, mutantLineWritesNone }

  // fraktor-added: walks that may take the mutant.
  action mutantStepLineWritesSome: bool = any { log, mutantLineWritesSome }

  // fraktor-added: walks that may take the mutant.
  action mutantStepLineWritesInQuotes: bool = any { log, mutantLineWritesInQuotes }

  // fraktor-added: walks that may take the mutant.
  action mutantStepLineLeavesOutNull: bool = any { log, mutantLineLeavesOutNull }

  // fraktor-added: walks that may take the mutant.
  action mutantStepFieldsHaveNone: bool = any { log, mutantFieldsHaveNone }

  // fraktor-added: walks that may take the mutant.
  action mutantStepFieldsHaveSome: bool = any { log, mutantFieldsHaveSome }

  // Each entry of the MDC is written, and nothing for an empty one.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/event/Logging.scala:1092-1097
  val everyEntryIsWritten: bool = and {
    state.line.keys() == state.mdc.keys(),
    state.fields.keys() == state.mdc.keys(),
  }

  // A null is the text `null` for both loggers.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f slf4j/src/test/scala/org/apache/pekko/event/slf4j/Slf4jLoggerSpec.scala:202-214
  val nullIsWrittenAsNull: bool = HOLDERS.forall(holder =>
    state.mdc.keys().forall(key => state.mdc.get(key) == NullString(holder) implies and {
      state.line.keys().contains(key) and state.line.get(key) == WroteNull,
      state.fields.keys().contains(key) and state.fields.get(key) == WroteNull,
    })
  )

  // A string is written as it is, whatever holds it.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f slf4j/src/test/scala/org/apache/pekko/event/slf4j/Slf4jLoggerSpec.scala:179-192
  val stringIsWrittenAsItself: bool = state.mdc.keys().forall(key => match state.mdc.get(key) {
    | StringValue(string) => and {
      state.line.keys().contains(key) and state.line.get(key) == itself(string.text),
      state.fields.keys().contains(key) and state.fields.get(key) == itself(string.text),
    }
    | _ => true
  })

  // Both loggers write the same text, whatever the value is.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f slf4j/src/main/scala/org/apache/pekko/event/slf4j/Slf4jLogger.scala:153
  val loggersWriteTheSame: bool = state.line == state.fields

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/event/Logging.scala:1092-1097
  val invariant: bool = and {
    everyEntryIsWritten,
    nullIsWrittenAsNull,
    stringIsWrittenAsItself,
    loggersWriteTheSame,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f slf4j/src/test/scala/org/apache/pekko/event/slf4j/Slf4jLoggerSpec.scala:202-214
  run nullValueIsWrittenAsNullTest = init
    .then(logEvent(Map(TicketNumber -> Number, TicketDesc -> NullString(Owned))))
    .expect(state.line == Map(TicketNumber -> WroteNumber, TicketDesc -> WroteNull)
      and state.fields == state.line and invariant)
    .then(logEvent(Map(TicketDesc -> NullString(Borrowed))))
    .expect(state.line == Map(TicketDesc -> WroteNull) and state.fields == state.line and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f slf4j/src/test/scala/org/apache/pekko/event/slf4j/Slf4jLoggerSpec.scala:179-192
  run customValuesAreWrittenTest = init
    .then(logEvent(Map(
      TicketNumber -> Number,
      TicketDesc -> StringValue({ text: Description, holder: Owned, optional: false }),
    )))
    .expect(state.line == Map(TicketNumber -> WroteNumber, TicketDesc -> WroteDescription)
      and state.fields == state.line and invariant)

  // fraktor-added: what holds a string does not change its text, and the string `null` reads like a null.
  run holderChangesNoTextTest = init
    .then(logEvent(Map(
      TicketNumber -> StringValue({ text: Quoting, holder: Borrowed, optional: true }),
      TicketDesc -> StringValue({ text: Quoting, holder: Owned, optional: false }),
    )))
    .expect(state.line == Map(TicketNumber -> WroteQuoting, TicketDesc -> WroteQuoting) and invariant)
    .then(logEvent(Map(
      TicketNumber -> StringValue({ text: NullWord, holder: Borrowed, optional: false }),
      TicketDesc -> NullString(Owned),
    )))
    .expect(state.line == Map(TicketNumber -> WroteNull, TicketDesc -> WroteNull) and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/event/Logging.scala:1092-1097
  run emptyMdcWritesNothingTest = init
    .then(logEvent(Map(TicketDesc -> Custom)))
    .expect(state.line == Map(TicketDesc -> WroteCustom) and invariant)
    .then(logEvent(Map()))
    .expect(state.line == Map() and state.fields == Map() and invariant)

  // fraktor-added: the negative control breaks its invariant.
  run mutantLineWritesNoneTest = init
    .then(mutantLineWritesNone).expect(not(nullIsWrittenAsNull) and not(loggersWriteTheSame) and not(invariant))

  // fraktor-added: the negative control breaks its invariant.
  run mutantLineWritesSomeTest = init
    .then(mutantLineWritesSome).expect(not(stringIsWrittenAsItself) and not(loggersWriteTheSame) and not(invariant))

  // fraktor-added: the negative control breaks its invariant.
  run mutantLineWritesInQuotesTest = init
    .then(mutantLineWritesInQuotes)
    .expect(not(stringIsWrittenAsItself) and not(loggersWriteTheSame) and not(invariant))

  // fraktor-added: the negative control breaks its invariant.
  run mutantLineLeavesOutNullTest = init
    .then(mutantLineLeavesOutNull).expect(not(everyEntryIsWritten) and not(invariant))

  // fraktor-added: the negative control breaks its invariant.
  run mutantFieldsHaveNoneTest = init
    .then(mutantFieldsHaveNone).expect(not(nullIsWrittenAsNull) and not(loggersWriteTheSame) and not(invariant))

  // fraktor-added: the negative control breaks its invariant.
  run mutantFieldsHaveSomeTest = init
    .then(mutantFieldsHaveSome).expect(not(stringIsWrittenAsItself) and not(loggersWriteTheSame) and not(invariant))
}
