// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// spec-version: 0.2.0
//
// How a `Config` from the wire is read when it has `include` statements: a well-formed one stands for an
// empty object, a malformed one fails the document, and both need the separators of an object field.
//
// Pekko hands the text to Lightbend `config` v1.4.9 with an includer that answers an empty object. The
// syntax is therefore that of its `HOCON.md` (#974). Its `config/src/main` was not read.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: actor/src/main/scala/org/apache/pekko/serialization/WireConfig.scala:61-81, remote/src/main/scala/org/apache/pekko/remote/serialization/MiscMessageSerializer.scala:553-556
// spec: remote/src/test/scala/org/apache/pekko/remote/serialization/MiscMessageSerializerSpec.scala:163-176
// Differences: none.
module config_inert_include_contract {
  // fraktor-added: `HOCON.md:921-930` of config v1.4.9, the forms of a well-formed statement.
  type Include =
    Quoted | TripleQuoted | FileName | ClasspathName | UrlName | Required | RequiredFile | NameOnNextLine

  // fraktor-added: `HOCON.md:934-960` of config v1.4.9, statements whose argument is not a resource name.
  type Malformed =
    NoName | UsedAsKey | UnquotedName | SubstitutedName | SpacedParenthesis | RequiredTwice
      | UnquotedFile | UnclosedFile | JoinedNames | InvalidUrl

  // fraktor-added: `HOCON.md:962-980` of config v1.4.9, keys in which `include` is no statement, and a plain one.
  type Key = Plain | QuotedInclude | LaterInclude | LongerWord

  // fraktor-added: the pieces that a document is put together from.
  type Piece = Statement(Include) | Broken(Malformed) | Field(Key) | Comma | Newline

  // fraktor-added: `HOCON.md:129-141` of config v1.4.9, the root object may leave out its braces, a nested one may not.
  type Scope = BareRoot | BracedRoot | Nested

  // fraktor-added: `HOCON.md:149-163` of config v1.4.9, what stands before the next piece of the object.
  type Position = AtStart | AfterStatement | AfterField | AfterNewline | AfterComma

  // fraktor-added: `HOCON.md:947-960` of config v1.4.9, why a document fails, by the rule that it breaks.
  type Reason =
    NoResourceName | NoQuotedArgument | NoClosingParenthesis | NotAUrl | NoSeparator | LeadingComma | RepeatedComma

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/serialization/MiscMessageSerializer.scala:553-556
  type Verdict = Parsed | Refused(Reason)

  // fraktor-added: what the document so far gives when it ends here. `written` has the keys of its fields.
  type State = {
    scope: Scope, position: Position, previous: Position, verdict: Verdict, fields: Set[Key], written: Set[Key],
  }

  // fraktor-added: the step that a replay plays.
  type Action = Begin | Take(Piece)

  // fraktor-added: the one state variable.
  var state: State

  // fraktor-added: names the step for the replay.
  var lastAction: Action

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/serialization/MiscMessageSerializer.scala:554
  pure def opened(scope: Scope): State = {
    scope: scope, position: AtStart, previous: AtStart, verdict: Parsed, fields: Set(), written: Set(),
  }

  // fraktor-added: `HOCON.md:942-960` of config v1.4.9, the rule that each malformed statement breaks.
  pure def reasonOf(broken: Malformed): Reason = match broken {
    | NoName => NoResourceName
    | UsedAsKey => NoResourceName
    | UnquotedName => NoResourceName
    | SubstitutedName => NoResourceName
    | SpacedParenthesis => NoResourceName
    | RequiredTwice => NoResourceName
    | UnquotedFile => NoQuotedArgument
    | UnclosedFile => NoClosingParenthesis
    | JoinedNames => NoSeparator
    | InvalidUrl => NotAUrl
  }

  // fraktor-added: a document that fails gives no `Config`, so none of its fields.
  pure def refused(s: State, why: Reason): State =
    { ...s, previous: s.position, verdict: Refused(why), fields: Set() }

  // fraktor-added: `HOCON.md:942-945` of config v1.4.9, a statement and a field need a separator before them.
  pure def isSeparated(position: Position): bool = position.in(Set(AtStart, AfterNewline, AfterComma))

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/serialization/WireConfig.scala:67-73
  pure def afterStatement(s: State): State =
    if (not(isSeparated(s.position))) refused(s, NoSeparator)
    else { ...s, previous: s.position, position: AfterStatement }

  // fraktor-added: `HOCON.md:942-960` of config v1.4.9, the separator is looked for before the statement is read.
  pure def afterBroken(s: State, broken: Malformed): State =
    if (not(isSeparated(s.position))) refused(s, NoSeparator)
    else refused(s, reasonOf(broken))

  // fraktor-added: `HOCON.md:962-980` of config v1.4.9, such a key makes a field like any other.
  pure def afterField(s: State, key: Key): State = {
    val seen = { ...s, written: s.written.union(Set(key)) }
    if (not(isSeparated(s.position))) refused(seen, NoSeparator)
    else { ...seen, previous: s.position, position: AfterField, fields: s.fields.union(Set(key)) }
  }

  // fraktor-added: `HOCON.md:149-163` of config v1.4.9, one comma after an item, none at the start and no two in a row.
  pure def afterComma(s: State): State =
    if (s.position == AtStart) refused(s, LeadingComma)
    else if (s.position == AfterComma) refused(s, RepeatedComma)
    else { ...s, previous: s.position, position: AfterComma }

  // fraktor-added: `HOCON.md:149-163` of config v1.4.9, a newline takes the place of a comma, and is ignored elsewhere.
  pure def afterNewline(s: State): State = {
    val position = if (s.position.in(Set(AfterStatement, AfterField))) AfterNewline else s.position
    { ...s, previous: s.position, position: position }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/serialization/WireConfig.scala:81
  pure def taken(s: State, piece: Piece): State = match piece {
    | Statement(_) => afterStatement(s)
    | Broken(broken) => afterBroken(s, broken)
    | Field(key) => afterField(s, key)
    | Comma => afterComma(s)
    | Newline => afterNewline(s)
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/serialization/MiscMessageSerializer.scala:553-556
  action init: bool = {
    nondet scope = Set(BareRoot, BracedRoot, Nested).oneOf()
    all { state' = opened(scope), lastAction' = Begin }
  }

  // fraktor-added: takes one piece. What follows a refused one is never read.
  action take(piece: Piece): bool = all {
    state.verdict == Parsed,
    state' = taken(state, piece),
    lastAction' = Take(piece),
  }

  // fraktor-added: a word right behind the value of a field joins that value, which is no matter of this spec.
  action takeItem(piece: Piece): bool = all { state.position != AfterField, take(piece) }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/test/scala/org/apache/pekko/remote/serialization/MiscMessageSerializerSpec.scala:163-176
  action takeStatement: bool = {
    nondet form = Set(
      Quoted, TripleQuoted, FileName, ClasspathName, UrlName, Required, RequiredFile, NameOnNextLine
    ).oneOf()
    takeItem(Statement(form))
  }

  // fraktor-added: `HOCON.md:947-960` of config v1.4.9, a statement with something else than a resource name.
  action takeBroken: bool = {
    nondet broken = Set(
      NoName, UsedAsKey, UnquotedName, SubstitutedName, SpacedParenthesis, RequiredTwice, UnquotedFile, UnclosedFile,
      JoinedNames, InvalidUrl
    ).oneOf()
    takeItem(Broken(broken))
  }

  // fraktor-added: `HOCON.md:962-980` of config v1.4.9, a field whose key may have the word `include`.
  action takeField: bool = {
    nondet key = Set(Plain, QuotedInclude, LaterInclude, LongerWord).oneOf()
    takeItem(Field(key))
  }

  // fraktor-added: `HOCON.md:149-163` of config v1.4.9, a separator.
  action takeSeparator: bool = any { take(Comma), take(Newline) }

  // fraktor-added: next-state relation of the model. `init` begins another document.
  action step: bool = any { takeStatement, takeBroken, takeField, takeSeparator, init }

  // fraktor-added: negative control, a required resource is looked for and is missing.
  action mutantFollowsRequired: bool = all {
    state.verdict == Parsed,
    isSeparated(state.position),
    state' = refused(state, NoResourceName),
    lastAction' = Take(Statement(Required)),
  }

  // fraktor-added: negative control, a statement without a resource name is dropped like a good one.
  action mutantDropsMalformed: bool = all {
    state.verdict == Parsed,
    isSeparated(state.position),
    state' = afterStatement(state),
    lastAction' = Take(Broken(NoName)),
  }

  // fraktor-added: negative control, a statement ends its item without a separator.
  action mutantNeedsNoSeparator: bool = all {
    state.verdict == Parsed,
    state.position == AfterStatement,
    state' = { ...afterField({ ...state, position: AfterNewline }, Plain), previous: AfterStatement },
    lastAction' = Take(Field(Plain)),
  }

  // fraktor-added: negative control, a statement leaves a field with the key `include`.
  action mutantKeepsTheKeyword: bool = all {
    state.verdict == Parsed,
    isSeparated(state.position),
    not(QuotedInclude.in(state.fields)),
    state' = { ...afterStatement(state), fields: state.fields.union(Set(QuotedInclude)) },
    lastAction' = Take(Statement(Quoted)),
  }

  // fraktor-added: walks with the negative control of the same name.
  action mutantStepFollowsRequired: bool = any { step, mutantFollowsRequired }

  // fraktor-added: walks with the negative control of the same name.
  action mutantStepDropsMalformed: bool = any { step, mutantDropsMalformed }

  // fraktor-added: walks with the negative control of the same name.
  action mutantStepNeedsNoSeparator: bool = any { step, mutantNeedsNoSeparator }

  // fraktor-added: walks with the negative control of the same name.
  action mutantStepKeepsTheKeyword: bool = any { step, mutantKeepsTheKeyword }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/test/scala/org/apache/pekko/remote/serialization/MiscMessageSerializerSpec.scala:174-176
  val includesAddNothing: bool = state.verdict == Parsed implies state.fields == state.written

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/serialization/WireConfig.scala:67-73
  val separatedStatementsAreInert: bool = match lastAction {
    | Begin => state.verdict == Parsed
    | Take(piece) => match piece {
      | Statement(_) => isSeparated(state.previous) implies state.verdict == Parsed
      | _ => true
    }
  }

  // fraktor-added: `HOCON.md:947-950` of config v1.4.9, an error has to be generated.
  val malformedStatementsFail: bool = match lastAction {
    | Begin => true
    | Take(piece) => match piece {
      | Broken(_) => state.verdict != Parsed
      | _ => true
    }
  }

  // fraktor-added: `HOCON.md:942-945` of config v1.4.9, an item right behind a statement fails for want of a separator.
  val itemsAreSeparated: bool = match lastAction {
    | Begin => true
    | Take(piece) =>
      (state.previous == AfterStatement and piece != Comma and piece != Newline) implies
        state.verdict == Refused(NoSeparator)
  }

  // fraktor-added: `HOCON.md:158-163` of config v1.4.9, neither a leading comma nor two in a row.
  val commasFollowItems: bool = match lastAction {
    | Begin => true
    | Take(piece) => piece == Comma implies
      (state.verdict == Parsed iff not(state.previous.in(Set(AtStart, AfterComma))))
  }

  // fraktor-added: a document that fails gives no field.
  val failuresGiveNothing: bool = state.verdict != Parsed implies state.fields == Set()

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/serialization/MiscMessageSerializer.scala:553-556
  val invariant: bool = and {
    includesAddNothing,
    separatedStatementsAreInert,
    malformedStatementsFail,
    itemsAreSeparated,
    commasFollowItems,
    failuresGiveNothing,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/test/scala/org/apache/pekko/remote/serialization/MiscMessageSerializerSpec.scala:163-176
  run includeBeforeAFieldTest = init
    .then(take(Statement(FileName))).expect(state.fields == Set() and invariant)
    .then(take(Newline))
    .then(take(Field(Plain))).expect(state.verdict == Parsed and state.fields == Set(Plain) and invariant)

  // fraktor-added: `HOCON.md:942-945` of config v1.4.9, two statements on one line.
  run statementsWithoutASeparatorTest = init
    .then(take(Statement(Quoted)))
    .then(take(Statement(Quoted))).expect(state.verdict == Refused(NoSeparator) and invariant)

  // fraktor-added: `HOCON.md:947-950` of config v1.4.9, the keyword with nothing behind it.
  run includeWithoutANameTest = init
    .then(take(Field(Plain))).then(take(Comma))
    .then(take(Broken(NoName))).expect(state.verdict == Refused(NoResourceName) and invariant)

  // fraktor-added: `HOCON.md:149-163` of config v1.4.9, a trailing comma is ignored and a second one is not.
  run commasAfterAStatementTest = init
    .then(take(Statement(Required)))
    .then(take(Comma)).expect(state.verdict == Parsed and invariant)
    .then(take(Newline))
    .then(take(Comma)).expect(state.verdict == Refused(RepeatedComma) and invariant)

  // fraktor-added: each negative control breaks the invariant.
  run mutantsBreakTheInvariantTest = init
    .then(mutantFollowsRequired).expect(not(invariant))
    .then(init).then(mutantDropsMalformed).expect(not(invariant))
    .then(init).then(mutantKeepsTheKeyword).expect(not(invariant))
    .then(init).then(take(Statement(Quoted))).then(mutantNeedsNoSeparator).expect(not(invariant))
}
