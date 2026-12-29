// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// spec-version: 0.2.0
//
// What a field has whose references lead back to it, when some values of its document come late.
//
// Pekko lets `reference.conf` read values that another file brings, and hands the text to config v1.4.9. The rules are
// therefore those of its `HOCON.md` (#974). Its `config/src/main` was not read. The published jar gives the same values
// for every document of this spec, in each of the three modes.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: cluster-sharding/src/main/resources/reference.conf:370, actor/src/main/scala/org/apache/pekko/actor/ActorSystem.scala:857
// spec: no counterpart.
// Differences: none.
module config_copied_reading_contract {
  // fraktor-added: the document of the first state, before any was resolved.
  pure val FIRST: Document = { loop: CopiesItsCopy, late: LateNumber, mode: Direct }

  // fraktor-added: `HOCON.md:669-678,849-853` of config v1.4.9, how the references of a document lead back.
  // `ReadsItsEntry` is `b = ${?c}, b = ${late} {x = ${?b.x}}, c = ${?b}`, where an entry reads itself beside `late`, and
  // `late` has it.
  // `CopiesItsCopy` is `c = {x = ${late}}, a = ${c}, c = ${?a}, a = {x = 1} ${a}`, where two fields copy each other.
  // `JoinsItsCopy` is `a = {x = ${?c.x}[2]}, b.x = ${a}, a = ${?a}, c = ${?b}, b.x = ${?a.x}, c = ${?c.x}`, where an
  // optional operand leads back to its own list (#3649).
  type Loop = ReadsItsEntry | CopiesItsCopy | JoinsItsCopy

  // fraktor-added: what `late` has.
  type Late = LateNumber | LateList | LateObject

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorSystem.scala:857
  // `late` is there when the document is resolved, or it comes as a fallback after a first pass that leaves references
  // behind, or it comes after the text of that first pass was read again.
  type Mode = Direct | TwoPasses | Text

  // fraktor-added: what a field has. `Given` is the value that the document gives it.
  type Reading = Unread | Given | Failed

  // fraktor-added: one document, and the way it is resolved.
  type Document = { loop: Loop, late: Late, mode: Mode }

  // fraktor-added: the document that was resolved last, and what the field and the field that copies it have.
  type State = { document: Document, field: Reading, copy: Reading }

  // fraktor-added: the step that a replay plays.
  type Action = Begin | Resolve(Document)

  // fraktor-added: the one state variable.
  var state: State

  // fraktor-added: names the step for the replay.
  var lastAction: Action

  // fraktor-added: `HOCON.md:714-717,849-853` of config v1.4.9. An optional reference that leads back to itself is
  // missing, so the field keeps what is written beside it. When `late` arrives says nothing about that.
  pure def resolvedBy(document: Document): State = { document: document, field: Given, copy: Given }

  // fraktor-added: nothing was resolved yet.
  action init: bool = all {
    state' = { document: FIRST, field: Unread, copy: Unread },
    lastAction' = Begin,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorSystem.scala:857
  action resolve(document: Document): bool = all {
    state' = resolvedBy(document),
    lastAction' = Resolve(document),
  }

  // fraktor-added: any document of this spec.
  action resolveAny: bool = {
    nondet loop = Set(ReadsItsEntry, CopiesItsCopy, JoinsItsCopy).oneOf()
    nondet late = Set(LateNumber, LateList, LateObject).oneOf()
    nondet mode = Set(Direct, TwoPasses, Text).oneOf()
    resolve({ loop: loop, late: late, mode: mode })
  }

  // fraktor-added: next-state relation of the model.
  action step: bool = resolveAny

  // fraktor-added: negative control, the second pass takes an optional reference for a required one (#3649).
  action mutantForgetsTheReading: bool = {
    val document = { ...FIRST, loop: JoinsItsCopy, mode: TwoPasses }
    all {
      state' = { ...resolvedBy(document), field: Failed, copy: Failed },
      lastAction' = Resolve(document),
    }
  }

  // fraktor-added: negative control, the text has the value of an operand that leads back to the field (#3631).
  action mutantOpensTheReference: bool = {
    val document = { ...FIRST, mode: Text }
    all {
      state' = { ...resolvedBy(document), field: Failed, copy: Failed },
      lastAction' = Resolve(document),
    }
  }

  // fraktor-added: walks with the negative control of the same name.
  action mutantStepForgetsTheReading: bool = any { step, mutantForgetsTheReading }

  // fraktor-added: walks with the negative control of the same name.
  action mutantStepOpensTheReference: bool = any { step, mutantOpensTheReference }

  // fraktor-added: `HOCON.md:714-717,849-853` of config v1.4.9, a loop of optional references does not fail.
  val optionalLoopEnds: bool = state.document.mode == Direct implies state.field.in(Set(Unread, Given))

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorSystem.scala:857
  val modesAgree: bool = state.field.in(Set(Unread, resolvedBy({ ...state.document, mode: Direct }).field))

  // fraktor-added: `HOCON.md:738-746` of config v1.4.9, a field that copies another one has the same value.
  val copiesAgree: bool = state.copy == state.field

  // fraktor-added: all rules of this spec.
  val invariant: bool = and {
    optionalLoopEnds,
    modesAgree,
    copiesAgree,
  }

  // fraktor-added: the document of #3649 with one pass, with two, and through its text.
  run secondPassReadsAsTheFirstTest = init
    .then(resolve({ ...FIRST, loop: JoinsItsCopy })).expect(state.field == Given and invariant)
    .then(resolve({ ...FIRST, loop: JoinsItsCopy, mode: TwoPasses })).expect(state.field == Given and invariant)
    .then(resolve({ ...FIRST, loop: JoinsItsCopy, mode: Text })).expect(state.field == Given and invariant)

  // fraktor-added: the third document of #3631, and the shortest one with the same defect.
  run textReadsAsTheConfigTest = init
    .then(resolve({ ...FIRST, mode: Text })).expect(state.field == Given and invariant)
    .then(resolve({ ...FIRST, loop: ReadsItsEntry, mode: Text })).expect(state.field == Given and invariant)

  // fraktor-added: each negative control breaks the invariant.
  run mutantsBreakTheInvariantTest = init
    .then(mutantForgetsTheReading).expect(not(invariant))
    .then(mutantOpensTheReference).expect(not(invariant))
}
