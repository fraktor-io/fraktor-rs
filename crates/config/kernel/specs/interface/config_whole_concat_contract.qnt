// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// spec-version: 0.2.0
//
// What a field has whose reference leads through a concatenation, `b = {y = 1} ${?a}`, back to an object around it.
//
// Pekko joins an object and a reference this way in its own configuration and hands the text to config v1.4.9. The
// rules are therefore those of its `HOCON.md` (#974). Its `config/src/main` was not read. The published jar gives the
// same values for every document of this spec, in one pass, in two passes, and from the text of the first pass.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: cluster-sharding/src/main/resources/reference.conf:370
// spec: no counterpart.
// Differences: none.
module config_whole_concat_contract {
  // fraktor-added: the document of the first state, before any was resolved.
  pure val FIRST: Document = { reads: Joined, by: Optional, way: Whole, back: Optional, begin: WithReader }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f cluster-sharding/src/main/resources/reference.conf:370
  type Link = Required | Optional

  // fraktor-added: the entry of `b` that `a.o.z` reads. `b.y` stands beside the reference to `a`, `b.w` stands in a
  // definition above it, and `b.o.x` comes from `a`. `b.o` is the object around `a.o.z` itself.
  type Entry = Own | Above | Joined | Around

  // fraktor-added: `HOCON.md:197-205,331-346` of config v1.4.9, how `b` has both objects. `Whole` is the concatenation
  // `b = {y = 1} ${?a}`, and `Layers` are the two definitions `b = {y = 1}, b = ${?a}`.
  type Way = Whole | Layers

  // fraktor-added: the field that is resolved first. `0 = ${?b}` in front of the document makes it `b`.
  type Start = WithReader | WithTarget

  // fraktor-added: `HOCON.md:714-717` of config v1.4.9, how a resolve ends.
  type Outcome = Pending | Resolved | Failed

  // fraktor-added: `HOCON.md:630-642` of config v1.4.9, what a field has. `Written` is the value 1.
  type Reading = Unread | Written | LeftOut

  // fraktor-added: the document `a = {o = {x = 1, z = ${?b.o.x}}}, b = {y = 1} ${?a}` in all its forms. `by` is the
  // reference in `a.o.z`, and `back` is the one in `b`.
  type Document = { reads: Entry, by: Link, way: Way, back: Link, begin: Start }

  // fraktor-added: the document that was resolved last, how that ended, and what `a.o.z` and `b.o.x` have.
  type State = { document: Document, outcome: Outcome, reader: Reading, joined: Reading }

  // fraktor-added: the step that a replay plays.
  type Action = Begin | Resolve(Document)

  // fraktor-added: the one state variable.
  var state: State

  // fraktor-added: names the step for the replay.
  var lastAction: Action

  // fraktor-added: `HOCON.md:714-717,849-853` of config v1.4.9, whether `${?a}` in `b` closes a cycle. A concatenation
  // has a value only as a whole, so `a.o.z` waits for all of `b`, and with it for the object around itself.
  pure def leadsBackToTheReader(document: Document): bool =
    document.way == Whole and document.begin == WithReader

  // fraktor-added: `HOCON.md:714-717,849-853` of config v1.4.9, whether the reference in `a.o.z` closes a cycle. `b`
  // waits for `a` then, and `a.o.z` waits for all of `b`. The object around `a.o.z` waits for it in every document.
  pure def leadsBackToTheTarget(document: Document): bool = or {
    document.way == Whole and document.begin == WithTarget,
    document.reads == Around,
  }

  // fraktor-added: `HOCON.md:714-717` of config v1.4.9, whether `a.o.z` finds a value. Nothing of `a` is in `b` when
  // `${?a}` is missing.
  pure def isFound(document: Document): bool =
    not(leadsBackToTheTarget(document)) and (leadsBackToTheReader(document) implies document.reads != Joined)

  // fraktor-added: `HOCON.md:714-717` of config v1.4.9, a required reference without a value is an error.
  pure def isRefused(document: Document): bool = or {
    leadsBackToTheReader(document) and document.back == Required,
    not(isFound(document)) and document.by == Required,
  }

  // fraktor-added: `HOCON.md:630-642,714-717` of config v1.4.9, a field with a missing reference is left out.
  pure def resolvedBy(document: Document): State =
    if (isRefused(document)) { document: document, outcome: Failed, reader: Unread, joined: Unread }
    else {
      document: document,
      outcome: Resolved,
      reader: if (isFound(document)) Written else LeftOut,
      joined: if (leadsBackToTheReader(document)) LeftOut else Written,
    }

  // fraktor-added: with `0 = ${?b}` in front, two kinds of documents are out of the scope of this spec. One reads `b.w`
  // or `b.o.x` from two definitions, and the other one reads `b.w` with a required reference. The published jar refuses
  // `z = ${b.w}` there in one pass, and gives it a value in two passes.
  pure def isCovered(document: Document): bool = document.begin == WithTarget implies and {
    document.way == Layers implies document.reads.in(Set(Own, Around)),
    document.reads == Above implies document.by == Optional,
  }

  // fraktor-added: every document of this spec.
  pure def documents: Set[Document] = tuples(
    Set(Own, Above, Joined, Around), Set(Required, Optional), Set(Whole, Layers), Set(Required, Optional),
    Set(WithReader, WithTarget)
  ).map(((reads, by, way, back, begin)) => { reads: reads, by: by, way: way, back: back, begin: begin })
    .filter(isCovered)

  // fraktor-added: nothing was resolved yet.
  action init: bool = all {
    state' = { document: FIRST, outcome: Pending, reader: Unread, joined: Unread },
    lastAction' = Begin,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f cluster-sharding/src/main/resources/reference.conf:370
  action resolve(document: Document): bool = all {
    isCovered(document),
    state' = resolvedBy(document),
    lastAction' = Resolve(document),
  }

  // fraktor-added: any document of this spec.
  action resolveAny: bool = {
    nondet document = documents.oneOf()
    resolve(document)
  }

  // fraktor-added: next-state relation of the model.
  action step: bool = resolveAny

  // fraktor-added: negative control, `a.o.z` reads `b` entry by entry and finds `o.x` behind `${?a}` (#3668).
  action mutantReadsEntryByEntry: bool = all {
    state' = { document: FIRST, outcome: Resolved, reader: Written, joined: Written },
    lastAction' = Resolve(FIRST),
  }

  // fraktor-added: negative control, a required reference back to the object around the reader is missing.
  action mutantTakesRequiredAsMissing: bool = {
    val document = { ...FIRST, back: Required }
    all {
      state' = { document: document, outcome: Resolved, reader: LeftOut, joined: LeftOut },
      lastAction' = Resolve(document),
    }
  }

  // fraktor-added: negative control, `${?b.o}` fails since `b = ${a}` on its way is required.
  action mutantBlamesTheWay: bool = {
    val document = { ...FIRST, reads: Around, way: Layers, back: Required }
    all {
      state' = { document: document, outcome: Failed, reader: Unread, joined: Unread },
      lastAction' = Resolve(document),
    }
  }

  // fraktor-added: walks with the negative control of the same name.
  action mutantStepReadsEntryByEntry: bool = any { step, mutantReadsEntryByEntry }

  // fraktor-added: walks with the negative control of the same name.
  action mutantStepTakesRequiredAsMissing: bool = any { step, mutantTakesRequiredAsMissing }

  // fraktor-added: walks with the negative control of the same name.
  action mutantStepBlamesTheWay: bool = any { step, mutantBlamesTheWay }

  // fraktor-added: `HOCON.md:714-717,849-853` of config v1.4.9, the optional reference that closes the cycle is
  // missing. It is the one in `b` when the reader is resolved first, and the one in `a` when `b` is.
  val optionalCycleIsMissing: bool = (state.outcome == Resolved and state.document.way == Whole) implies
    if (state.document.begin == WithReader) state.joined == LeftOut else state.reader == LeftOut

  // fraktor-added: `HOCON.md:714-717` of config v1.4.9, the required reference that closes the cycle is an error, and
  // an optional one further out does not change that.
  val requiredCycleIsAnError: bool = (
    state.outcome != Pending and state.document.way == Whole and
      (if (state.document.begin == WithReader) state.document.back else state.document.by) == Required
  ) implies state.outcome == Failed

  // fraktor-added: `HOCON.md:738-746` of config v1.4.9, without a concatenation a path merges to the one entry that it
  // names, and no cycle is closed unless that entry is the object around the reader.
  val layersCloseNoCycle: bool =
    (state.outcome != Pending and state.document.way == Layers and state.document.reads != Around) implies
      (state.outcome == Resolved and state.reader == Written and state.joined == Written)

  // fraktor-added: `HOCON.md:714-717,849-853` of config v1.4.9, a reference to the object around itself has no value.
  // With two definitions of `b`, the reference in `a` alone decides whether that is an error.
  val objectAroundIsNeverRead: bool = (state.outcome != Pending and state.document.reads == Around) implies and {
    state.reader != Written,
    state.document.way == Layers implies (state.outcome == Failed iff state.document.by == Required),
  }

  // fraktor-added: `HOCON.md:714-717` of config v1.4.9, a field with a required reference is never left out.
  val requiredIsNeverLeftOut: bool = state.document.by == Required implies state.reader != LeftOut

  // fraktor-added: all rules of this spec.
  val invariant: bool = and {
    optionalCycleIsMissing,
    requiredCycleIsAnError,
    layersCloseNoCycle,
    objectAroundIsNeverRead,
    requiredIsNeverLeftOut,
  }

  // fraktor-added: `a = {o = {x = 1, z = ${?b.o.x}}}, b = {y = 1} ${?a}`, the same with `b.y`,
  // with `b.w`, and with `0 = ${?b}` in front.
  run optionalReferenceBackIsMissingTest = init
    .then(resolve(FIRST)).expect(state.reader == LeftOut and state.joined == LeftOut and invariant)
    .then(resolve({ ...FIRST, reads: Own })).expect(state.reader == Written and state.joined == LeftOut and invariant)
    .then(resolve({ ...FIRST, reads: Above })).expect(state.reader == Written and state.joined == LeftOut and invariant)
    .then(resolve({ ...FIRST, reads: Above, begin: WithTarget }))
    .expect(state.reader == LeftOut and state.joined == Written and invariant)

  // fraktor-added: `b = {y = 1} ${a}` with `z = ${?b.y}`, and `z = ${b.x}` with an optional reference in `b`.
  run requiredReferenceBackFailsTest = init
    .then(resolve({ ...FIRST, reads: Own, back: Required })).expect(state.outcome == Failed and invariant)
    .then(resolve({ ...FIRST, by: Required })).expect(state.outcome == Failed and invariant)

  // fraktor-added: `b = {y = 1}, b = ${a}`.
  run layersAreReadEntryByEntryTest = init
    .then(resolve({ ...FIRST, way: Layers, back: Required }))
    .expect(state.reader == Written and state.joined == Written and invariant)

  // fraktor-added: `a = {o = {x = 1, z = ${?b.o}}}, b = {y = 1}, b = ${a}`.
  run objectAroundTheReaderIsMissingTest = init
    .then(resolve({ ...FIRST, reads: Around, way: Layers, back: Required }))
    .expect(state.reader == LeftOut and state.joined == Written and invariant)

  // fraktor-added: each negative control breaks the invariant.
  run mutantsBreakTheInvariantTest = init
    .then(mutantReadsEntryByEntry).expect(not(invariant))
    .then(mutantTakesRequiredAsMissing).expect(not(invariant))
    .then(mutantBlamesTheWay).expect(not(invariant))
}
