// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// spec-version: 0.2.0
//
// What the field `y` of an included document reads when it refers to `x`, and `x` has the layer `${?y}` in its merge
// stack. While `x` is evaluated, `y` reads only what stands below that layer. When nothing stands there, `y` has no
// value for `x`, and once `x` has its value, `y` reads it. A reference that needs a value fails the first time.
//
// Pekko hands its configuration files to Lightbend `config` v1.4.9, so the rules are those of its `HOCON.md`
// ("Self-Referential Substitutions" and "Include semantics: substitution", #974). Its `config/src/main` was not read.
// The jar gave the same results as this spec for every document that it can start with. One document is left out:
// `x = ${?y}, x = { k = 1 }, y = ${x}` without an object around its include statement is refused by the jar.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: actor/src/main/resources/reference.conf:11, actor/src/main/scala/org/apache/pekko/serialization/WireConfig.scala:61-73
// spec: no counterpart.
// Differences: none.
module config_include_cycle_contract {
  // fraktor-added: `HOCON.md:1008-1011` of config v1.4.9, whether an object has the include statement.
  type Site = AtRoot | InObject

  // fraktor-added: the definitions of `x` in their order: `x = ${?y}` alone, before `x = { k = 1 }`, or after it.
  type Stack = LinkOnly | LinkThenObject | ObjectThenLink

  // fraktor-added: whether `y` refers to `x` or to `x.k`.
  type Target = Whole | Member

  // fraktor-added: `HOCON.md:849-853` of config v1.4.9, `${?x}` and `${x}`.
  type Need = Optional | Required

  // fraktor-added: the entry `k = 1` of the included document, and `r = 2` of the `x` at the root.
  type Entry = Included | FromRoot

  // fraktor-added: no value, an object with some of the entries, or the number of `k`.
  type Value = Nothing | Object(Set[Entry]) | Number

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/resources/reference.conf:11
  type Phase = Loaded | InsideX | XDone | Resolved | Refused

  // fraktor-added: `inside` is what `y` gave while `x` was evaluated.
  type State = {
    site: Site, stack: Stack, target: Target, need: Need, rootHasX: bool, phase: Phase, inside: Value, x: Value,
    y: Value,
  }

  // fraktor-added: the step that a replay plays.
  type Action = Load | ReadInsideX | FinishX | ReadY

  // fraktor-added: the one state variable.
  var state: State

  // fraktor-added: names the step for the replay.
  var lastAction: Action

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/resources/reference.conf:11
  pure def loaded(site: Site, stack: Stack, target: Target, need: Need, rootHasX: bool): State = {
    site: site, stack: stack, target: target, need: need, rootHasX: rootHasX, phase: Loaded, inside: Nothing,
    x: Nothing, y: Nothing,
  }

  // fraktor-added: what the path of the reference finds when `x` has the value.
  pure def at(target: Target, value: Value): Value = match target {
    | Whole => value
    | Member => match value {
      | Object(entries) => if (entries.contains(Included)) Number else Nothing
      | Nothing => Nothing
      | Number => Nothing
    }
  }

  // fraktor-added: `HOCON.md:738-746` of config v1.4.9, what stands below the layer `${?y}` of `x`.
  pure def belowLink(s: State): Value =
    if (s.stack == ObjectThenLink) Object(Set(Included)) else Nothing

  // fraktor-added: `HOCON.md:1008-1011` of config v1.4.9, the second place of a reference. Without another
  // definition of `x` in the document there is no stack to look back in, and the jar does not go on to the root.
  pure def atRoot(s: State): Value =
    if (s.site == InObject and s.rootHasX and s.stack != LinkOnly) Object(Set(FromRoot)) else Nothing

  // fraktor-added: `HOCON.md:839-853` of config v1.4.9, a cycle is resolved by looking back in the merge stack.
  pure def readInside(s: State): Value = {
    val beside = at(s.target, belowLink(s))
    if (beside != Nothing) beside else at(s.target, atRoot(s))
  }

  // fraktor-added: `HOCON.md:849-853` of config v1.4.9, a reference without a value is an error unless it is optional.
  pure def enteredX(s: State): State = {
    val found = readInside(s)
    if (found == Nothing and s.need == Required) { ...s, phase: Refused }
    else { ...s, phase: InsideX, inside: found }
  }

  // fraktor-added: `HOCON.md:197-205` of config v1.4.9, a later object is merged over an earlier one, and any other
  // value hides what stands before it.
  pure def merged(later: Value, earlier: Value): Value = match later {
    | Nothing => earlier
    | Number => Number
    | Object(entries) => match earlier {
      | Object(others) => Object(entries.union(others))
      | Nothing => later
      | Number => later
    }
  }

  // fraktor-added: `HOCON.md:197-205` of config v1.4.9, the value of `x` out of its stack.
  pure def valueOfX(s: State): Value = match s.stack {
    | LinkOnly => s.inside
    | LinkThenObject => merged(Object(Set(Included)), s.inside)
    | ObjectThenLink => merged(s.inside, Object(Set(Included)))
  }

  // fraktor-added: `HOCON.md:714-716` of config v1.4.9, a missing value of a cycle holds for that cycle only.
  pure def valueOfY(s: State): Value = if (s.inside != Nothing) s.inside else at(s.target, s.x)

  // fraktor-added: whether the spec speaks about the document. Only an included one has a second place.
  pure def isCovered(site: Site, stack: Stack, target: Target, need: Need, rootHasX: bool): bool = and {
    site == AtRoot implies not(rootHasX),
    not(site == AtRoot and stack == LinkThenObject and target == Whole and need == Required),
  }

  // fraktor-added: whether the document is over.
  pure def isOver(s: State): bool = s.phase == Resolved or s.phase == Refused

  // fraktor-added: any document that the spec speaks about.
  action init: bool = {
    nondet site = Set(AtRoot, InObject).oneOf()
    nondet stack = Set(LinkOnly, LinkThenObject, ObjectThenLink).oneOf()
    nondet target = Set(Whole, Member).oneOf()
    nondet need = Set(Optional, Required).oneOf()
    nondet rootHasX = Set(true, false).oneOf()
    all { isCovered(site, stack, target, need, rootHasX), begin(site, stack, target, need, rootHasX) }
  }

  // fraktor-added: loads one document.
  action begin(site: Site, stack: Stack, target: Target, need: Need, rootHasX: bool): bool =
    all { state' = loaded(site, stack, target, need, rootHasX), lastAction' = Load }

  // fraktor-added: evaluates `y` for the layer `${?y}` of `x`.
  action readInsideX: bool =
    all { state.phase == Loaded, state' = enteredX(state), lastAction' = ReadInsideX }

  // fraktor-added: merges the stack of `x`.
  action finishX: bool =
    all { state.phase == InsideX, state' = { ...state, phase: XDone, x: valueOfX(state) }, lastAction' = FinishX }

  // fraktor-added: evaluates `y` for itself.
  action readY: bool =
    all { state.phase == XDone, state' = { ...state, phase: Resolved, y: valueOfY(state) }, lastAction' = ReadY }

  // fraktor-added: the next document.
  action loadNext: bool = {
    nondet site = Set(AtRoot, InObject).oneOf()
    nondet stack = Set(LinkOnly, LinkThenObject, ObjectThenLink).oneOf()
    nondet target = Set(Whole, Member).oneOf()
    nondet need = Set(Optional, Required).oneOf()
    nondet rootHasX = Set(true, false).oneOf()
    all {
      isOver(state),
      isCovered(site, stack, target, need, rootHasX),
      begin(site, stack, target, need, rootHasX),
    }
  }

  // fraktor-added: next-state relation of the model.
  action step: bool = any { readInsideX, finishX, readY, loadNext }

  // fraktor-added: negative control, the missing value that `y` had inside of `x` is kept as its final one (#3636).
  action mutantKeepOmission: bool = all {
    state.phase == XDone,
    state.inside == Nothing,
    at(state.target, state.x) != Nothing,
    state' = { ...state, phase: Resolved, y: Nothing },
    lastAction' = ReadY,
  }

  // fraktor-added: negative control, a reference that needs a value goes without one.
  action mutantForgiveRequired: bool = all {
    state.phase == Loaded,
    state.need == Required,
    readInside(state) == Nothing,
    state' = { ...state, phase: InsideX },
    lastAction' = ReadInsideX,
  }

  // fraktor-added: walks with the negative control of the same name wherever it can act.
  action mutantStepKeepOmission: bool =
    if (state.phase == XDone and state.inside == Nothing and at(state.target, state.x) != Nothing) mutantKeepOmission
    else step

  // fraktor-added: walks with the negative control of the same name wherever it can act.
  action mutantStepForgiveRequired: bool =
    if (state.phase == Loaded and state.need == Required and readInside(state) == Nothing) mutantForgiveRequired
    else step

  // fraktor-added: `HOCON.md:714-716` of config v1.4.9. An object in the stack of `x` reaches `y`, which has a value
  // of its own then, as the object or as its number.
  val objectReachesReference: bool =
    (state.phase == Resolved and state.stack != LinkOnly) implies and {
      state.x != Nothing,
      state.y != Nothing,
      state.target == Member implies state.y == Number,
    }

  // fraktor-added: `HOCON.md:849-853` of config v1.4.9. Only a reference that needs a value fails, and it fails unless
  // the object stands before the link or the root supplies the whole `x`.
  val requiredNeedsValueInside: bool = isOver(state) implies (
    (state.phase == Refused) iff and {
      state.need == Required,
      state.stack != ObjectThenLink,
      not(state.stack == LinkThenObject and state.target == Whole and state.rootHasX),
    })

  // fraktor-added: `HOCON.md:1008-1011` of config v1.4.9. An entry of the root comes in only through an included
  // reference to the whole `x` that found nothing beside its statement.
  val rootComesSecond: bool = state.phase == Resolved implies (
    state.y == Object(Set(FromRoot)) iff and {
      state.site == InObject,
      state.rootHasX,
      state.target == Whole,
      state.stack == LinkThenObject,
    })

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/resources/reference.conf:11
  val invariant: bool = and { objectReachesReference, requiredNeedsValueInside, rootComesSecond }

  // fraktor-added: the document of #3636 with an optional reference.
  run optionalReferenceReadsTheObjectTest =
    begin(InObject, LinkThenObject, Whole, Optional, false)
      .then(readInsideX).expect(state.inside == Nothing)
      .then(finishX).then(readY)
      .expect(state.x == Object(Set(Included)) and state.y == Object(Set(Included)) and invariant)

  // fraktor-added: the same document with a reference that needs a value.
  run requiredReferenceIsRefusedTest =
    begin(InObject, LinkThenObject, Whole, Required, false)
      .then(readInsideX).expect(state.phase == Refused and invariant)

  // fraktor-added: with an `x` at the root, both forms read that one.
  run rootValueStaysTest =
    begin(InObject, LinkThenObject, Whole, Required, true)
      .then(readInsideX).then(finishX).then(readY)
      .expect(state.x == Object(Set(Included, FromRoot)) and state.y == Object(Set(FromRoot)) and invariant)

  // fraktor-added: an object before the link is what the link reads.
  run objectBelowTheLinkTest =
    begin(InObject, ObjectThenLink, Member, Required, true)
      .then(readInsideX).then(finishX).then(readY)
      .expect(state.x == Number and state.y == Number and invariant)

  // fraktor-added: each negative control breaks its invariant.
  run cycleMutantsBreakTheInvariantTest =
    begin(InObject, LinkThenObject, Member, Optional, false)
      .then(readInsideX).then(finishX).then(mutantKeepOmission).expect(not(objectReachesReference))
      .then(begin(InObject, LinkThenObject, Whole, Required, false))
      .then(mutantForgiveRequired).then(finishX).then(readY).expect(not(requiredNeedsValueInside))
}
