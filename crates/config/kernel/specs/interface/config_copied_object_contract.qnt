// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// spec-version: 0.2.0
//
// What a field has that copies an object with a reference, `c = ${b}`, when an entry of that object reads the copy.
//
// Pekko copies objects this way in its own configuration and hands the text to config v1.4.9. The rules are therefore
// those of its `HOCON.md` (#974). Its `config/src/main` was not read. The published jar gives the same values for every
// document of this spec.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: cluster-sharding/src/main/resources/reference.conf:370
// spec: no counterpart.
// Differences: none.
module config_copied_object_contract {
  // fraktor-added: the document of the first state, before any was resolved.
  pure val FIRST: Document = { link: Required, way: Copies, below: Nothing, reader: NoReader }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f cluster-sharding/src/main/resources/reference.conf:370
  type Link = Required | Optional

  // fraktor-added: `HOCON.md:738-746` of config v1.4.9, how the field `c` reaches the entry `b.x`. It copies the object
  // `b`, copies a field that copies `b`, or reads the entry itself.
  type Way = Copies | CopiesACopy | ReadsTheEntry

  // fraktor-added: `HOCON.md:669-678` of config v1.4.9, what the entry `b.x` has below its reference.
  type Below = Nothing | Number

  // fraktor-added: the place of another field that reads `b.x`, if the document has one. The first key is read first.
  type Reader = NoReader | ReadsBefore | ReadsAfter

  // fraktor-added: `HOCON.md:630-642` of config v1.4.9, what a field has. `Written` is the value that `c.x` is given.
  type Reading = Unread | Written | LeftOut

  // fraktor-added: the document `b.x = ${?c.x}, c = ${b}, c.x = {z = 3}` in all its forms.
  type Document = { link: Link, way: Way, below: Below, reader: Reader }

  // fraktor-added: the document that was resolved last, and what its fields have.
  type State = { document: Document, entry: Reading, copy: Reading, reader: Reading }

  // fraktor-added: the step that a replay plays.
  type Action = Begin | Resolve(Document)

  // fraktor-added: the one state variable.
  var state: State

  // fraktor-added: names the step for the replay.
  var lastAction: Action

  // fraktor-added: `HOCON.md:669-678,714-717,849-853` of config v1.4.9. A copy of `b` has the entry `b.x`, so `${?c.x}` in
  // that entry leads back to it. Looking back comes first. With nothing below, the reference refers to itself, and an
  // optional one is missing then. A field that reads the entry alone, `c.x = ${?b.x}`, has a value of its own above the
  // reference, and `${?c.x}` reads that value.
  pure def entryOf(document: Document): Reading =
    if (document.way != ReadsTheEntry and document.below == Nothing) LeftOut else Written

  // fraktor-added: every reader of a field has the value of that field.
  pure def resolvedBy(document: Document): State = {
    document: document,
    entry: entryOf(document),
    copy: Written,
    reader: if (document.reader == NoReader) Unread else entryOf(document),
  }

  // fraktor-added: nothing was resolved yet.
  action init: bool = all {
    state' = { document: FIRST, entry: Unread, copy: Unread, reader: Unread },
    lastAction' = Begin,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f cluster-sharding/src/main/resources/reference.conf:370
  action resolve(document: Document): bool = all {
    // `c.x = ${b.x}` makes the loop a required one, which fails.
    document.way == ReadsTheEntry implies document.link == Optional,
    state' = resolvedBy(document),
    lastAction' = Resolve(document),
  }

  // fraktor-added: any document of this spec.
  action resolveAny: bool = {
    nondet link = Set(Required, Optional).oneOf()
    nondet way = Set(Copies, CopiesACopy, ReadsTheEntry).oneOf()
    nondet below = Set(Nothing, Number).oneOf()
    nondet reader = Set(NoReader, ReadsBefore, ReadsAfter).oneOf()
    resolve({ link: if (way == ReadsTheEntry) Optional else link, way: way, below: below, reader: reader })
  }

  // fraktor-added: next-state relation of the model.
  action step: bool = resolveAny

  // fraktor-added: negative control, the entry reads what its copy has, though it leads back to the entry (#3632).
  action mutantReadsItsOwnCopy: bool = all {
    state' = { ...resolvedBy(FIRST), entry: Written },
    lastAction' = Resolve(FIRST),
  }

  // fraktor-added: walks with the negative control of the same name.
  action mutantStepReadsItsOwnCopy: bool = any { step, mutantReadsItsOwnCopy }

  // fraktor-added: `HOCON.md:714-717,849-853` of config v1.4.9, an optional reference to itself is missing.
  val selfReferenceIsMissing: bool = (
    state.entry != Unread and state.document.way != ReadsTheEntry and state.document.below == Nothing
  ) implies state.entry == LeftOut

  // fraktor-added: `HOCON.md:669-678` of config v1.4.9, a reference with a layer to look back to is not missing.
  val lookBackComesFirst: bool =
    (state.entry != Unread and state.document.below == Number) implies state.entry == Written

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f cluster-sharding/src/main/resources/reference.conf:370
  val copyKeepsItsOwnValue: bool = state.copy.in(Set(Unread, Written))

  // fraktor-added: a reader has what the field has, before all other keys and after them.
  val readersAgree: bool = state.reader != Unread implies state.reader == state.entry

  // fraktor-added: all rules of this spec.
  val invariant: bool = and {
    selfReferenceIsMissing,
    lookBackComesFirst,
    copyKeepsItsOwnValue,
    readersAgree,
  }

  // fraktor-added: `b = {x = ${?c.x}}, c = ${b}, c = {x = {z = 3}}`.
  run entryThatReadsItsCopyIsMissingTest = init
    .then(resolve(FIRST)).expect(state.entry == LeftOut and state.copy == Written and invariant)
    .then(resolve({ ...FIRST, way: CopiesACopy, reader: ReadsBefore }))
    .expect(state.reader == LeftOut and invariant)

  // fraktor-added: `b.x = 1, b = {x = ${?c.x}}, c = ${b}, c = {x = {z = 3}}`, and `c.x = ${?b.x}` in place of the copy.
  run entryWithALayerBelowReadsItsCopyTest = init
    .then(resolve({ ...FIRST, below: Number })).expect(state.entry == Written and invariant)
    .then(resolve({ ...FIRST, link: Optional, way: ReadsTheEntry })).expect(state.entry == Written and invariant)

  // fraktor-added: each negative control breaks the invariant.
  run mutantsBreakTheInvariantTest = init.then(mutantReadsItsOwnCopy).expect(not(invariant))
}
