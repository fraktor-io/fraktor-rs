// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// spec-version: 0.2.0
//
// How a load follows `include` statements: a document is read where its statement stands, a missing one is an empty
// object unless it is required, and a cycle, too many open documents, or a path outside the base root fails the load.
//
// Pekko hands its configuration files to Lightbend `config` v1.4.9, so the rules are those of its `HOCON.md`, and of
// `ConfParserTest.includeRequired*`, `PublicApiTest.detectIncludeCycle` and `ConfigTest.test03Includes` (#974). Its
// `config/src/main` was not read. The path policy is OD-12 of `docs/design/config-hocon-architecture.md`. The limit on
// open includes is 50 in v1.4.9, as observed on the published jar, and 2 here.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: actor/src/main/resources/reference.conf:11, actor/src/main/scala/org/apache/pekko/serialization/WireConfig.scala:61-73
// spec: no counterpart.
// Differences: none.
module config_include_contract {
  // fraktor-added: bound of the open includes. The document that is loaded itself does not count.
  pure val MAX_DEPTH = 2

  // fraktor-added: no load reads more documents than there are.
  pure val DOCUMENTS = 4

  // fraktor-added: the documents. `Outside` lies above the base root.
  type Doc = Root | First | Second | Outside

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/resources/reference.conf:11
  type Target = Present(Doc) | Missing | AboveRoot | Absolute

  // fraktor-added: `HOCON.md:1000-1006` of config v1.4.9, where the field `k` of a document stands.
  type Place = BeforeInclude | AfterInclude

  // fraktor-added: a document has one include statement, the field `k`, and a field with its own name.
  type Document = { target: Target, required: bool, place: Place }

  // fraktor-added: why a load fails, by the rule that stops it.
  type Reason = RequiredMissing | IncludeCycle | DepthExceeded | PathAboveRoot | PathAbsolute

  // fraktor-added: what the load gives.
  type Outcome = Loading | Loaded | Failed(Reason)

  // fraktor-added: a document, or none.
  type MaybeDoc = NoDoc | OneDoc(Doc)

  // fraktor-added: `opened` has the documents in the order in which they were read, `open` those that are not
  // finished. `unread` tells whether the include of the innermost one comes next, `asked` counts the requests to the
  // resolver, and `winner` has the last `k`.
  type State = {
    documents: Doc -> Document, optIn: bool, opened: List[Doc], open: List[Doc], unread: bool, asked: int,
    winner: MaybeDoc, outcome: Outcome,
  }

  // fraktor-added: the step that a replay plays.
  type Action = Begin | Follow | Close

  // fraktor-added: the one state variable.
  var state: State

  // fraktor-added: names the step for the replay.
  var lastAction: Action

  // fraktor-added: whether `docs` has `doc`.
  pure def has(docs: List[Doc], doc: Doc): bool = docs.select(d => d == doc).length() > 0

  // fraktor-added: the last one of `docs`, which is not empty.
  pure def lastOf(docs: List[Doc]): Doc = docs.nth(docs.length() - 1)

  // fraktor-added: `HOCON.md:995-1003` of config v1.4.9, a document is read where its statement stands, and a field
  // above its own include is read before that include.
  pure def entered(s: State, doc: Doc): State = {
    ...s,
    opened: s.opened.append(doc),
    open: s.open.append(doc),
    unread: true,
    winner: if (s.documents.get(doc).place == BeforeInclude) OneDoc(doc) else s.winner,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/resources/reference.conf:11
  pure def begun(documents: Doc -> Document, optIn: bool): State = entered({
    documents: documents, optIn: optIn, opened: List(), open: List(), unread: true, asked: 0, winner: NoDoc,
    outcome: Loading,
  }, Root)

  // fraktor-added: a load that fails gives no `Config`.
  pure def failed(s: State, why: Reason): State = { ...s, outcome: Failed(why) }

  // fraktor-added: `PublicApiTest.detectIncludeCycle` of config v1.4.9, a document cannot be read inside itself.
  pure def opening(s: State, doc: Doc): State = {
    val asking = { ...s, asked: s.asked + 1 }
    if (has(s.open, doc)) failed(asking, IncludeCycle)
    else if (s.open.length() > MAX_DEPTH) failed(asking, DepthExceeded)
    else entered(asking, doc)
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/serialization/WireConfig.scala:67-73
  pure def withoutTarget(s: State): State = { ...s, asked: s.asked + 1, unread: false }

  // fraktor-added: `HOCON.md:1053-1059` of config v1.4.9, and OD-12 of the design: the path is judged first.
  pure def followed(s: State): State = {
    val document = s.documents.get(lastOf(s.open))
    match document.target {
      | Present(doc) => opening(s, doc)
      | Missing =>
        if (document.required) failed(withoutTarget(s), RequiredMissing) else withoutTarget(s)
      | AboveRoot => if (s.optIn) opening(s, Outside) else failed(s, PathAboveRoot)
      | Absolute => if (s.optIn) opening(s, Outside) else failed(s, PathAbsolute)
    }
  }

  // fraktor-added: `HOCON.md:1004-1006` of config v1.4.9, a field below the include overrides the included one.
  pure def closed(s: State): State = {
    val doc = lastOf(s.open)
    {
      ...s,
      open: s.open.slice(0, s.open.length() - 1),
      unread: false,
      winner: if (s.documents.get(doc).place == AfterInclude) OneDoc(doc) else s.winner,
      outcome: if (s.open.length() == 1) Loaded else Loading,
    }
  }

  // fraktor-added: what `doc` includes when nothing stops the load.
  pure def includedBy(s: State, doc: Doc): MaybeDoc = match s.documents.get(doc).target {
    | Present(target) => OneDoc(target)
    | Missing => NoDoc
    | AboveRoot => if (s.optIn) OneDoc(Outside) else NoDoc
    | Absolute => if (s.optIn) OneDoc(Outside) else NoDoc
  }

  // fraktor-added: the documents that the statements lead to from the root, each one once.
  pure def reachable(s: State): List[Doc] = range(1, DOCUMENTS).foldl(List(Root), (docs, _) =>
    match includedBy(s, lastOf(docs)) {
      | NoDoc => docs
      | OneDoc(doc) => if (has(docs, doc)) docs else docs.append(doc)
    })

  // fraktor-added: a document of the scenarios below.
  pure def document(target: Target, required: bool, place: Place): Document =
    { target: target, required: required, place: place }

  // fraktor-added: any documents with any policy. What lies outside the root includes nothing.
  action init: bool = {
    nondet rootTarget = Set(Present(Root), Present(First), Present(Second), Missing, AboveRoot, Absolute).oneOf()
    nondet firstTarget = Set(Present(Root), Present(First), Present(Second), Missing, AboveRoot, Absolute).oneOf()
    nondet secondTarget = Set(Present(Root), Present(First), Present(Second), Missing, AboveRoot, Absolute).oneOf()
    nondet required = Set(Root, First, Second, Outside).setOfMaps(Set(true, false)).oneOf()
    nondet place = Set(Root, First, Second, Outside).setOfMaps(Set(BeforeInclude, AfterInclude)).oneOf()
    nondet optIn = Set(true, false).oneOf()
    val documents = Map(
      Root -> { target: rootTarget, required: required.get(Root), place: place.get(Root) },
      First -> { target: firstTarget, required: required.get(First), place: place.get(First) },
      Second -> { target: secondTarget, required: required.get(Second), place: place.get(Second) },
      Outside -> { target: Missing, required: false, place: place.get(Outside) },
    )
    all { state' = begun(documents, optIn), lastAction' = Begin }
  }

  // fraktor-added: begins a load of the scenarios below.
  action load(root: Document, first: Document, second: Document, optIn: bool): bool = all {
    state' = begun(Map(
      Root -> root, First -> first, Second -> second, Outside -> document(Missing, false, BeforeInclude)), optIn),
    lastAction' = Begin,
  }

  // fraktor-added: reads the include statement of the innermost document.
  action follow: bool = all {
    state.outcome == Loading,
    state.unread,
    state' = followed(state),
    lastAction' = Follow,
  }

  // fraktor-added: reads the rest of the innermost document.
  action close: bool = all {
    state.outcome == Loading,
    not(state.unread),
    state' = closed(state),
    lastAction' = Close,
  }

  // fraktor-added: next-state relation of the model. A load that is over is followed by another one.
  action step: bool = any { follow, close, all { state.outcome != Loading, init } }

  // fraktor-added: negative control, a path above the root is read though nobody opted in.
  action mutantAcceptEscapeByDefault: bool = all {
    state.outcome == Loading,
    state.unread,
    not(state.optIn),
    state.documents.get(lastOf(state.open)).target == AboveRoot,
    state' = opening(state, Outside),
    lastAction' = Follow,
  }

  // fraktor-added: negative control, a required document that is missing is an empty object.
  action mutantIgnoreRequired: bool = all {
    state.outcome == Loading,
    state.unread,
    state.documents.get(lastOf(state.open)).target == Missing,
    state.documents.get(lastOf(state.open)).required,
    state' = withoutTarget(state),
    lastAction' = Follow,
  }

  // fraktor-added: negative control, a document is read inside itself.
  action mutantNoCycleCheck: bool = all {
    state.outcome == Loading,
    state.unread,
    state.documents.get(lastOf(state.open)).target == Present(Root),
    state.open.length() <= MAX_DEPTH,
    state' = entered({ ...state, asked: state.asked + 1 }, Root),
    lastAction' = Follow,
  }

  // fraktor-added: negative control, the field of the included document stays.
  action mutantIncludedOverridesIncluder: bool = all {
    state.outcome == Loading,
    not(state.unread),
    state.documents.get(lastOf(state.open)).place == AfterInclude,
    state.winner != NoDoc,
    state' = { ...closed(state), winner: state.winner },
    lastAction' = Close,
  }

  // fraktor-added: walks with the negative control of the same name.
  action mutantStepAcceptEscapeByDefault: bool = any { step, mutantAcceptEscapeByDefault }

  // fraktor-added: walks with the negative control of the same name.
  action mutantStepIgnoreRequired: bool = any { step, mutantIgnoreRequired }

  // fraktor-added: OD-12 of the design, the limit holds for every document that is open at once.
  val depthBound: bool = and {
    state.open.length() <= MAX_DEPTH + 1,
    state.outcome == Failed(DepthExceeded) implies reachable(state).length() > MAX_DEPTH + 1,
  }

  // fraktor-added: `PublicApiTest.detectIncludeCycle` of config v1.4.9. No document is open inside itself, and a load
  // that is over failed for a cycle exactly when the statements lead back to a document.
  val cycleReported: bool = and {
    Set(Root, First, Second, Outside).forall(doc => state.open.select(d => d == doc).length() <= 1),
    state.outcome != Loading implies {
      val leadsBack = includedBy(state, lastOf(reachable(state))) != NoDoc and reachable(state).length() < DOCUMENTS
      (state.outcome == Failed(IncludeCycle)) iff leadsBack
    },
  }

  // fraktor-added: OD-12 of the design, nothing outside the root is read without the opt-in, and it is refused.
  val escapeRejectedUnlessOptIn: bool = if (state.optIn) and {
    state.outcome != Failed(PathAboveRoot),
    state.outcome != Failed(PathAbsolute),
  } else and {
    not(has(state.opened, Outside)),
    state.outcome != Loading implies (
      (state.outcome == Failed(PathAboveRoot)
        iff state.opened.select(doc => state.documents.get(doc).target == AboveRoot).length() > 0)
      and (state.outcome == Failed(PathAbsolute)
        iff state.opened.select(doc => state.documents.get(doc).target == Absolute).length() > 0)),
  }

  // fraktor-added: `HOCON.md:1057-1059` of config v1.4.9, a required document that was looked for has to exist.
  val requiredMissingFails: bool = state.outcome != Loading implies (
    state.outcome == Failed(RequiredMissing) iff state.opened.select(doc =>
      state.documents.get(doc).target == Missing and state.documents.get(doc).required).length() > 0)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/serialization/WireConfig.scala:61-73
  val optionalMissingEmpty: bool = state.outcome != Loading implies (
    state.opened.select(doc =>
      state.documents.get(doc).target == Missing and not(state.documents.get(doc).required)).length() > 0
      implies (state.outcome == Loaded and state.opened == reachable(state)))

  // fraktor-added: `HOCON.md:1000-1006` of config v1.4.9. The outermost document with its field below the include
  // wins, and without one the innermost document does.
  val includerOverridesIncluded: bool = state.outcome == Loaded implies {
    val below = state.opened.select(doc => state.documents.get(doc).place == AfterInclude)
    state.winner == OneDoc(if (below.length() > 0) below.nth(0) else lastOf(state.opened))
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/resources/reference.conf:11
  val invariant: bool = and {
    depthBound,
    cycleReported,
    escapeRejectedUnlessOptIn,
    requiredMissingFails,
    optionalMissingEmpty,
    includerOverridesIncluded,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/resources/reference.conf:11
  run includedFieldsMergeInPlaceTest =
    load(document(Present(First), false, BeforeInclude), document(Missing, false, BeforeInclude),
      document(Missing, false, BeforeInclude), false)
      .then(follow).then(follow).expect(state.winner == OneDoc(First))
      .then(close).then(close).expect(state.outcome == Loaded and state.winner == OneDoc(First) and invariant)

  // fraktor-added: `HOCON.md:1004-1006` of config v1.4.9, the field below the include wins.
  run includerOverridesTest =
    load(document(Present(First), true, AfterInclude), document(Present(Second), false, AfterInclude),
      document(Missing, false, BeforeInclude), false)
      .then(3.reps(_ => follow)).then(3.reps(_ => close))
      .expect(state.outcome == Loaded and state.winner == OneDoc(Root) and state.asked == 3 and invariant)

  // fraktor-added: `ConfParserTest.includeRequiredMissing` of config v1.4.9, also below an optional include.
  run nestedRequiredMissingTest =
    load(document(Present(First), false, BeforeInclude), document(Missing, true, BeforeInclude),
      document(Missing, false, BeforeInclude), false)
      .then(2.reps(_ => follow)).expect(state.outcome == Failed(RequiredMissing) and invariant)

  // fraktor-added: `PublicApiTest.detectIncludeCycle` of config v1.4.9, with a document in between.
  run cycleTest =
    load(document(Present(First), false, BeforeInclude), document(Present(Root), false, BeforeInclude),
      document(Missing, false, BeforeInclude), false)
      .then(2.reps(_ => follow)).expect(state.outcome == Failed(IncludeCycle) and invariant)

  // fraktor-added: OD-12 of the design, one document more than the limit.
  run depthTest =
    load(document(Present(First), false, BeforeInclude), document(Present(Second), false, BeforeInclude),
      document(Absolute, false, BeforeInclude), true)
      .then(3.reps(_ => follow)).expect(state.outcome == Failed(DepthExceeded) and invariant)

  // fraktor-added: OD-12 of the design, the same document with and without the opt-in.
  run escapeTest =
    load(document(AboveRoot, false, BeforeInclude), document(Missing, false, BeforeInclude),
      document(Missing, false, BeforeInclude), false)
      .then(follow).expect(state.outcome == Failed(PathAboveRoot) and state.asked == 0 and invariant)
      .then(load(document(AboveRoot, false, BeforeInclude), document(Missing, false, BeforeInclude),
        document(Missing, false, BeforeInclude), true))
      .then(follow).then(follow).then(close).then(close)
      .expect(state.outcome == Loaded and state.winner == OneDoc(Outside) and invariant)

  // fraktor-added: each negative control breaks its invariant.
  run mutantsBreakTheInvariantTest =
    load(document(AboveRoot, false, BeforeInclude), document(Missing, true, BeforeInclude),
      document(Missing, false, BeforeInclude), false)
      .then(mutantAcceptEscapeByDefault).expect(not(escapeRejectedUnlessOptIn))
      .then(load(document(Missing, true, BeforeInclude), document(Missing, false, BeforeInclude),
        document(Missing, false, BeforeInclude), false))
      .then(mutantIgnoreRequired).then(close).expect(not(requiredMissingFails))
      .then(load(document(Present(Root), false, BeforeInclude), document(Missing, false, BeforeInclude),
        document(Missing, false, BeforeInclude), false))
      .then(mutantNoCycleCheck).expect(not(cycleReported))
      .then(load(document(Present(First), false, AfterInclude), document(Missing, false, BeforeInclude),
        document(Missing, false, BeforeInclude), false))
      .then(2.reps(_ => follow)).then(close).then(mutantIncludedOverridesIncluder)
      .expect(not(includerOverridesIncluded))
}
