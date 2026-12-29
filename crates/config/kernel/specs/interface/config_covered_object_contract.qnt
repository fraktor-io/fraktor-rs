// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// spec-version: 0.2.0
//
// What an object merges with that a reference copies, when a value of another kind stands below the object.
//
// Pekko copies objects this way in its own configuration and hands the text to config v1.4.9. The rules are therefore
// those of its `HOCON.md` (#974). Its `config/src/main` was not read. The published jar gives the same values for every
// document of this spec.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: cluster-sharding/src/main/resources/reference.conf:370, actor/src/main/scala/org/apache/pekko/actor/ActorSystem.scala:857
// spec: no counterpart.
// Differences: none.
module config_covered_object_contract {
  // fraktor-added: the document of the first state, before any was resolved.
  pure val FIRST: Document = { below: OneList, place: Beside, mode: Direct }

  // fraktor-added: `HOCON.md:207-212,228-238` of config v1.4.9, what stands below `a.x = ${late}`, which
  // `late = {z = 3}` makes an object. `OneList` is `a.x = [1]`. `ListAround` is `a = [1]`, below the whole object `a`.
  type Below = Nothing | OneList | ListAround

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f cluster-sharding/src/main/resources/reference.conf:370
  // How `${a}` meets the object `{x = {x = 2}}`: `Beside` it in the field `b`, as a layer `Above` it in `b`, or beside
  // it in the field `a` itself (`Itself`). `EntryAbove` is `b.x = {x = 2}, b.x = ${a.x}`, which copies the entry alone.
  type Place = Beside | Above | Itself | EntryAbove

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorSystem.scala:857
  // `late` is there when the document is resolved, or it comes as a fallback after a first pass that leaves references
  // behind, or it comes after the text of that first pass was read again.
  type Mode = Direct | TwoPasses | Text

  // fraktor-added: one document, and the way it is resolved.
  type Document = { below: Below, place: Place, mode: Mode }

  // fraktor-added: what the field that has the copy ends with. `Merged` is `{x = 2, z = 3}`, and `Alone` is `{z = 3}`.
  type Reading = Unread | Merged | Alone

  // fraktor-added: the document that was resolved last, and what the copy has.
  type State = { document: Document, copy: Reading }

  // fraktor-added: the step that a replay plays.
  type Action = Begin | Resolve(Document)

  // fraktor-added: the one state variable.
  var state: State

  // fraktor-added: names the step for the replay.
  var lastAction: Action

  // fraktor-added: `HOCON.md:207-212,228-238` of config v1.4.9. An object replaces a value of another kind, and nothing
  // below that value is merged with the object. A copy is the same value, so it replaces what it meets as well. What
  // the object `a` has replaced says nothing about its entry `a.x`.
  pure def copyOf(document: Document): Reading =
    match document.below {
      | Nothing => Merged
      | OneList => Alone
      | ListAround => if (document.place == EntryAbove) Merged else Alone
    }

  // fraktor-added: nothing was resolved yet.
  action init: bool = all {
    state' = { document: FIRST, copy: Unread },
    lastAction' = Begin,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f cluster-sharding/src/main/resources/reference.conf:370
  action resolve(document: Document): bool = all {
    state' = { document: document, copy: copyOf(document) },
    lastAction' = Resolve(document),
  }

  // fraktor-added: any document of this spec.
  action resolveAny: bool = {
    nondet below = Set(Nothing, OneList, ListAround).oneOf()
    nondet place = Set(Beside, Above, Itself, EntryAbove).oneOf()
    nondet mode = Set(Direct, TwoPasses, Text).oneOf()
    resolve({ below: below, place: place, mode: mode })
  }

  // fraktor-added: next-state relation of the model.
  action step: bool = resolveAny

  // fraktor-added: negative control, a copy forgets that its object has replaced a value (#3631).
  action mutantOpensTheCopy: bool = all {
    state' = { document: FIRST, copy: Merged },
    lastAction' = Resolve(FIRST),
  }

  // fraktor-added: negative control, the entry of an object that has replaced a value counts as such an object.
  action mutantClosesTheEntry: bool = {
    val document = { ...FIRST, below: ListAround, place: EntryAbove }
    all {
      state' = { document: document, copy: Alone },
      lastAction' = Resolve(document),
    }
  }

  // fraktor-added: walks with the negative control of the same name.
  action mutantStepClosesTheEntry: bool = any { step, mutantClosesTheEntry }

  // fraktor-added: walks with the negative control of the same name.
  action mutantStepOpensTheCopy: bool = any { step, mutantOpensTheCopy }

  // fraktor-added: `HOCON.md:207-212,228-238` of config v1.4.9, an object that has replaced a value takes nothing from below.
  val replacedValueEndsTheMerge: bool = (state.document.below == OneList) implies state.copy.in(Set(Unread, Alone))

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f cluster-sharding/src/main/resources/reference.conf:370
  val copiesMerge: bool = (state.document.below == Nothing) implies state.copy.in(Set(Unread, Merged))

  // fraktor-added: `HOCON.md:207-212` of config v1.4.9, an entry merges though the object around it has replaced a value.
  val entriesMergeForThemselves: bool = (
    state.document.below == ListAround and state.document.place == EntryAbove
  ) implies state.copy.in(Set(Unread, Merged))

  // fraktor-added: all rules of this spec.
  val invariant: bool = and {
    replacedValueEndsTheMerge,
    copiesMerge,
    entriesMergeForThemselves,
  }

  // fraktor-added: the second document of #3631 in every mode, `a.x = [1], a.x = ${late}, a = {x = {x = 2}} ${a}`.
  run replacedValueEndsTheMergeTest = init
    .then(resolve({ ...FIRST, place: Itself })).expect(state.copy == Alone and invariant)
    .then(resolve({ ...FIRST, place: Itself, mode: TwoPasses })).expect(state.copy == Alone and invariant)
    .then(resolve({ ...FIRST, place: Itself, mode: Text })).expect(state.copy == Alone and invariant)

  // fraktor-added: the same document without the list, and a copy that is a layer.
  run copiesMergeTest = init
    .then(resolve({ ...FIRST, below: Nothing, place: Itself })).expect(state.copy == Merged and invariant)
    .then(resolve({ ...FIRST, below: Nothing, place: Above })).expect(state.copy == Merged and invariant)

  // fraktor-added: each negative control breaks the invariant.
  run mutantsBreakTheInvariantTest = init
    .then(mutantOpensTheCopy).expect(not(invariant))
    .then(mutantClosesTheEntry).expect(not(invariant))
}
