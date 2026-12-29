// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// spec-version: 0.2.0
//
// How a load follows `include` statements: a document is read where its statement stands, a missing one is an empty
// object unless it is required, and a cycle, too many open documents, or a path outside the base root fails the load.
// A substitution in a document is looked up beside its include statement first, and from the root second.
//
// Pekko hands its configuration files to Lightbend `config` v1.4.9, so the rules are those of its `HOCON.md`, of
// `ConfParserTest.includeRequired*`, `PublicApiTest.detectIncludeCycle` and `ConfigTest.test03Includes` (#974), and
// `ConfigSubstitutionTest.useRelativeTo*WhenRelativized` (#1021). Its `config/src/main` was not read. The path policy
// is OD-12 of `docs/design/config-hocon-architecture.md`. The limit on open includes is 50 in v1.4.9, as observed on
// the published jar, and 2 here.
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

  // fraktor-added: a document has a field with its own name, the field `k`, a reference to `x`, and the field `x` when
  // `hasX` holds. Its include statement stands in an object of its own when `nested` holds.
  type Document = { target: Target, required: bool, place: Place, nested: bool, hasX: bool }

  // fraktor-added: why a load fails, by the rule that stops it.
  type Reason = RequiredMissing | IncludeCycle | DepthExceeded | PathAboveRoot | PathAbsolute

  // fraktor-added: what the load gives.
  type Outcome = Loading | Loaded | Failed(Reason)

  // fraktor-added: a document, or none.
  type MaybeDoc = NoDoc | OneDoc(Doc)

  // fraktor-added: `HOCON.md:1008-1049` of config v1.4.9, whose `x` the reference of a document reads.
  type Read = NotYet | AtInclude(Doc) | AtRoot(Doc) | Nowhere

  // fraktor-added: `opened` has the documents in the order in which they were read, `open` those that are not
  // finished. `unread` tells whether the include of the innermost one comes next, `asked` counts the requests to the
  // resolver, `winner` has the last `k` of the root, `at` the objects around a document, and `reads` its reference.
  type State = {
    documents: Doc -> Document, optIn: bool, opened: List[Doc], open: List[Doc], unread: bool, asked: int,
    winner: MaybeDoc, outcome: Outcome, at: Doc -> List[Doc], reads: Doc -> Read,
  }

  // fraktor-added: the step that a replay plays.
  type Action = Begin | Follow | Close

  // fraktor-added: the one state variable.
  var state: State

  // fraktor-added: names the step for the replay.
  var lastAction: Action

  // fraktor-added: whether a document in the list satisfies the predicate.
  pure def anyDoc(docs: List[Doc], matches: Doc => bool): bool =
    docs.foldl(false, (found, doc) => found or matches(doc))

  // fraktor-added: whether `docs` has `doc`.
  pure def has(docs: List[Doc], doc: Doc): bool = anyDoc(docs, d => d == doc)

  // fraktor-added: the last one of `docs`, which is not empty.
  pure def lastOf(docs: List[Doc]): Doc = docs.nth(docs.length() - 1)

  // fraktor-added: `HOCON.md:995-1003` of config v1.4.9, a document is read where its statement stands, and a field
  // above its own include is read before that include.
  pure def entered(s: State, doc: Doc): State = {
    val around = if (s.open == List()) List() else {
      val includer = lastOf(s.open)
      if (s.documents.get(includer).nested) s.at.get(includer).append(includer) else s.at.get(includer)
    }
    {
      ...s,
      opened: s.opened.append(doc),
      open: s.open.append(doc),
      unread: true,
      winner: if (s.documents.get(doc).place == BeforeInclude and around == List()) OneDoc(doc) else s.winner,
      at: s.at.set(doc, around),
    }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/resources/reference.conf:11
  pure def begun(documents: Doc -> Document, optIn: bool): State = entered({
    documents: documents, optIn: optIn, opened: List(), open: List(), unread: true, asked: 0, winner: NoDoc,
    outcome: Loading, at: documents.keys().mapBy(_ => List()), reads: documents.keys().mapBy(_ => NotYet),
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

  // fraktor-added: `HOCON.md:1000-1003` of config v1.4.9, the `x` in the object `around`. Each one stands above the
  // include of its document, so the last one that was read is left.
  pure def xIn(s: State, around: List[Doc]): MaybeDoc = s.opened.foldl(NoDoc, (last, doc) =>
    if (s.at.get(doc) == around and s.documents.get(doc).hasX) OneDoc(doc) else last)

  // fraktor-added: `HOCON.md:1008-1011` of config v1.4.9, the second place where a reference is looked up.
  pure def readAtRoot(s: State): Read = match xIn(s, List()) {
    | OneDoc(owner) => AtRoot(owner)
    | NoDoc => Nowhere
  }

  // fraktor-added: `HOCON.md:1008-1011` of config v1.4.9, a reference looks beside the include statement first.
  pure def readOf(s: State, doc: Doc): Read = match xIn(s, s.at.get(doc)) {
    | OneDoc(owner) => AtInclude(owner)
    | NoDoc => readAtRoot(s)
  }

  // fraktor-added: what the references of the documents read, and `NotYet` for a document that was not read.
  pure def readsBy(s: State, read: Doc => Read): Doc -> Read =
    s.reads.keys().mapBy(doc => if (has(s.opened, doc)) read(doc) else NotYet)

  // fraktor-added: `HOCON.md:1004-1006,1013-1015` of config v1.4.9, a field below the include overrides the included
  // one, and the references are resolved once everything is loaded.
  pure def closed(s: State): State = {
    val doc = lastOf(s.open)
    val isLast = s.open.length() == 1
    {
      ...s,
      open: s.open.slice(0, s.open.length() - 1),
      unread: false,
      winner: if (s.documents.get(doc).place == AfterInclude and s.at.get(doc) == List()) OneDoc(doc) else s.winner,
      outcome: if (isLast) Loaded else Loading,
      reads: if (isLast) readsBy(s, d => readOf(s, d)) else s.reads,
    }
  }

  // fraktor-added: whether the last document ends now, and a look beside the include statements makes a difference.
  pure def endsWithRelativeRead(s: State): bool = and {
    s.outcome == Loading,
    not(s.unread),
    s.open.length() == 1,
    anyDoc(s.opened, doc => s.at.get(doc) != List() and readOf(s, doc) != readAtRoot(s)),
  }

  // fraktor-added: what `doc` includes when nothing stops the load.
  pure def includedBy(s: State, doc: Doc): MaybeDoc = match s.documents.get(doc).target {
    | Present(target) => OneDoc(target)
    | Missing => NoDoc
    | AboveRoot => if (s.optIn) OneDoc(Outside) else NoDoc
    | Absolute => if (s.optIn) OneDoc(Outside) else NoDoc
  }

  // fraktor-added: follow a fixed number of statements from the root. A missing target ends the walk.
  // With one target per document, a walk still going after DOCUMENTS edges must have repeated a document.
  pure def afterIncludes(s: State, count: int): MaybeDoc =
    range(0, count).foldl(OneDoc(Root), (current, _) => match current {
      | NoDoc => NoDoc
      | OneDoc(doc) => includedBy(s, doc)
    })

  // fraktor-added: the complete path starts at the root, follows every edge in order and ends without a target.
  pure def completePath(s: State): bool = and {
    s.opened.head() == Root,
    s.opened.indices().forall(i => {
      val successor = if (i + 1 < s.opened.length()) OneDoc(s.opened.nth(i + 1)) else NoDoc
      includedBy(s, s.opened.nth(i)) == successor
    }),
  }

  // fraktor-added: a document of the scenarios below, which includes its target in place and has no `x`.
  pure def document(target: Target, required: bool, place: Place): Document =
    { target: target, required: required, place: place, nested: false, hasX: false }

  // fraktor-added: a document of the scenarios of references.
  pure def referring(target: Target, nested: bool, hasX: bool): Document =
    { target: target, required: false, place: BeforeInclude, nested: nested, hasX: hasX }

  // fraktor-added: any documents with any policy. What lies outside the root includes nothing.
  action init: bool = {
    nondet rootTarget = Set(Present(Root), Present(First), Present(Second), Missing, AboveRoot, Absolute).oneOf()
    nondet firstTarget = Set(Present(Root), Present(First), Present(Second), Missing, AboveRoot, Absolute).oneOf()
    nondet secondTarget = Set(Present(Root), Present(First), Present(Second), Missing, AboveRoot, Absolute).oneOf()
    nondet required = Set(Root, First, Second, Outside).setOfMaps(Set(true, false)).oneOf()
    nondet place = Set(Root, First, Second, Outside).setOfMaps(Set(BeforeInclude, AfterInclude)).oneOf()
    nondet nested = Set(Root, First, Second, Outside).setOfMaps(Set(true, false)).oneOf()
    nondet hasX = Set(Root, First, Second, Outside).setOfMaps(Set(true, false)).oneOf()
    nondet optIn = Set(true, false).oneOf()
    val targets = Map(Root -> rootTarget, First -> firstTarget, Second -> secondTarget, Outside -> Missing)
    val documents = targets.keys().mapBy(doc => {
      target: targets.get(doc),
      required: required.get(doc) and doc != Outside,
      place: place.get(doc),
      nested: nested.get(doc),
      hasX: hasX.get(doc),
    })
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

  // fraktor-added: reads the rest of the innermost document. After the last one, the references are resolved.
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

  // fraktor-added: negative control, a reference never looks beside its include statement.
  action mutantRootOnlyLookup: bool = all {
    endsWithRelativeRead(state),
    state' = {
      ...closed(state),
      reads: readsBy(state, doc => if (state.at.get(doc) == List()) readOf(state, doc) else readAtRoot(state)),
    },
    lastAction' = Close,
  }

  // fraktor-added: walks with the negative control of the same name.
  action mutantStepAcceptEscapeByDefault: bool = any { step, mutantAcceptEscapeByDefault }

  // fraktor-added: walks with the negative control of the same name.
  action mutantStepIgnoreRequired: bool = any { step, mutantIgnoreRequired }

  // fraktor-added: walks with the negative control of the same name, which few loads give a chance to.
  action mutantStepRootOnlyLookup: bool = if (endsWithRelativeRead(state)) mutantRootOnlyLookup else step

  // fraktor-added: OD-12 of the design. One more include than the limit visits all four documents.
  // The fourth must be Outside, which has no target. A repeating walk is a cycle instead.
  val depthBound: bool = and {
    state.open.length() <= MAX_DEPTH + 1,
    state.outcome == Failed(DepthExceeded) implies
      (afterIncludes(state, MAX_DEPTH + 1) != NoDoc and afterIncludes(state, DOCUMENTS) == NoDoc),
  }

  // fraktor-added: `PublicApiTest.detectIncludeCycle` of config v1.4.9. No document is open inside itself, and a load
  // that is over failed for a cycle exactly when the statements lead back to a document.
  val cycleReported: bool = and {
    Set(Root, First, Second, Outside).forall(doc =>
      state.open.foldl(0, (count, d) => if (d == doc) count + 1 else count) <= 1),
    state.outcome != Loading implies
      ((state.outcome == Failed(IncludeCycle)) iff (afterIncludes(state, DOCUMENTS) != NoDoc)),
  }

  // fraktor-added: OD-12 of the design, nothing outside the root is read without the opt-in, and it is refused.
  val escapeRejectedUnlessOptIn: bool = if (state.optIn) and {
    state.outcome != Failed(PathAboveRoot),
    state.outcome != Failed(PathAbsolute),
  } else and {
    not(has(state.opened, Outside)),
    state.outcome != Loading implies (
      (state.outcome == Failed(PathAboveRoot)
        iff anyDoc(state.opened, doc => state.documents.get(doc).target == AboveRoot))
      and (state.outcome == Failed(PathAbsolute)
        iff anyDoc(state.opened, doc => state.documents.get(doc).target == Absolute))),
  }

  // fraktor-added: `HOCON.md:1057-1059` of config v1.4.9, a required document that was looked for has to exist.
  val requiredMissingFails: bool = state.outcome != Loading implies (
    state.outcome == Failed(RequiredMissing) iff anyDoc(state.opened, doc =>
      state.documents.get(doc).target == Missing and state.documents.get(doc).required))

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/serialization/WireConfig.scala:61-73
  val optionalMissingEmpty: bool = state.outcome != Loading implies (
    anyDoc(state.opened, doc =>
      state.documents.get(doc).target == Missing and not(state.documents.get(doc).required))
      implies (state.outcome == Loaded and completePath(state)))

  // fraktor-added: `HOCON.md:1000-1006` of config v1.4.9. Of the documents without an object around them, the
  // outermost one with its field below the include wins, and without one the innermost document does.
  val includerOverridesIncluded: bool = state.outcome == Loaded implies {
    val same = state.opened.select(doc => state.at.get(doc) == List())
    val below = same.select(doc => state.documents.get(doc).place == AfterInclude)
    state.winner == OneDoc(if (below.length() > 0) below.nth(0) else lastOf(same))
  }

  // fraktor-added: `HOCON.md:1008-1011` of config v1.4.9. A reference reads the root only when no `x` stands beside its
  // include statement, reads nothing only when the root has no `x` either, and reads no `x` that another one overrides.
  val includedSubstitutionRelativized: bool = state.outcome == Loaded implies {
    val atRoot = state.opened.select(doc => state.documents.get(doc).hasX and state.at.get(doc) == List())
    Set(Root, First, Second, Outside).forall(doc => has(state.opened, doc) implies {
      val around = state.at.get(doc)
      val beside = state.opened.select(d => state.documents.get(d).hasX and state.at.get(d) == around)
      match state.reads.get(doc) {
        | NotYet => false
        | AtInclude(owner) => beside != List() and owner == lastOf(beside)
        | AtRoot(owner) => beside == List() and atRoot != List() and owner == lastOf(atRoot)
        | Nowhere => beside == List() and atRoot == List()
      }
    })
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/resources/reference.conf:11
  val invariant: bool = and {
    depthBound,
    cycleReported,
    escapeRejectedUnlessOptIn,
    requiredMissingFails,
    optionalMissingEmpty,
    includerOverridesIncluded,
    includedSubstitutionRelativized,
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

  // fraktor-added: `ConfigSubstitutionTest.useRelativeToSameFileWhenRelativized` of config v1.4.9.
  run besideTheIncludeFirstTest =
    load(referring(Present(First), true, true), referring(Missing, false, true),
      document(Missing, false, BeforeInclude), false)
      .then(2.reps(_ => follow)).then(2.reps(_ => close))
      .expect(state.reads.get(First) == AtInclude(First) and state.reads.get(Root) == AtInclude(Root) and invariant)

  // fraktor-added: `ConfigSubstitutionTest.useRelativeToRootWhenRelativized` of config v1.4.9. The object in between,
  // which has an `x` as well, is not asked.
  run rootSecondTest =
    load(referring(Present(First), true, true), referring(Present(Second), true, true),
      referring(Missing, false, false), false)
      .then(3.reps(_ => follow)).then(3.reps(_ => close))
      .expect(state.reads.get(Second) == AtRoot(Root) and state.reads.get(First) == AtInclude(First) and invariant)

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
      .then(load(referring(Present(First), true, true), referring(Missing, false, true),
        document(Missing, false, BeforeInclude), false))
      .then(2.reps(_ => follow)).then(close).then(mutantRootOnlyLookup)
      .expect(not(includedSubstitutionRelativized))
}
