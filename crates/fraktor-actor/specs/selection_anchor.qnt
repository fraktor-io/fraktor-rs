// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
//
// selection_anchor: anchor and delivery rules for `actorSelection(String)`
// and `actorSelection(ActorPath)` (Issue #166, Pekko v2.0.0
// actor/ActorRefProvider.scala:262-278,561-563; actor/ActorSelection.scala:195-275).
//
// `ActorRefFactory.actorSelection(String)` resolves:
// - `RelativeActorPath(Nil)` -> `ActorSelection(provider.deadLetters, "")`
// - `RelativeActorPath("" :: tail)` -> `ActorSelection(provider.rootGuardian, tail)`
// - `RelativeActorPath(head :: tail)` -> `ActorSelection(lookupRoot, elems)`
// - `ActorPathExtractor(address, elems)` -> `ActorSelection(provider.rootGuardianAt(address), elems)`
// - `case _` (unparseable) -> `ActorSelection(provider.deadLetters, "")`
//
// `LocalActorRefProvider.rootGuardianAt(address)` returns `rootGuardian` only
// when `address == rootPath.address`, and `deadLetters` otherwise.
//
// Rust-specific 3-point checklist (testing-and-verification.md §4.1):
// 1. in-flight / deferred callback: selection construction is pure and
//    synchronous without deferred callbacks.
// 2. Drop before completion: no queued state is owned by `SelectionAnchor`.
// 3. callback re-entry: `deadLetters` anchor sends directly to `deadLetters`
//    without walking actor cells or invoking user callbacks.
//
// Broken shape before #166:
// - `executor.actor_selection(path)` anchored every absolute `ActorPath` at
//   `root_guardian` instead of `rootGuardianAt(address)`, and `send_message`
//   routed foreign roots through `post_unresolved` with a synthetic empty
//   reference under the foreign address rather than `deadLetters`.
module selection_anchor {
  var anchor: str
  var elements: str
  var delivered: str
  var lastAction: str

  action init = all {
    anchor' = "none",
    elements' = "",
    delivered' = "none",
    lastAction' = "init",
  }

  action selectRelativeEmpty = all {
    anchor' = "deadLetters",
    elements' = "",
    delivered' = "deadLetters",
    lastAction' = "selectRelativeEmpty",
  }

  action selectRelativeRoot = all {
    anchor' = "rootGuardian",
    elements' = "user/c2",
    delivered' = "c2",
    lastAction' = "selectRelativeRoot",
  }

  action selectRelativeChild = all {
    anchor' = "lookupRoot",
    elements' = "c21",
    delivered' = "c21",
    lastAction' = "selectRelativeChild",
  }

  action selectAbsoluteLocal = all {
    anchor' = "rootGuardian",
    elements' = "user/c2",
    delivered' = "c2",
    lastAction' = "selectAbsoluteLocal",
  }

  action selectAbsoluteForeignEmpty = all {
    anchor' = "deadLetters",
    elements' = "",
    delivered' = "deadLetters",
    lastAction' = "selectAbsoluteForeignEmpty",
  }

  action selectAbsoluteForeignPath = all {
    anchor' = "deadLetters",
    elements' = "user/c2",
    delivered' = "deadLetters",
    lastAction' = "selectAbsoluteForeignPath",
  }

  action selectUnparseable = all {
    anchor' = "deadLetters",
    elements' = "",
    delivered' = "deadLetters",
    lastAction' = "selectUnparseable",
  }

  // Broken pre-#166 transition: foreign address anchored at rootGuardian.
  action bugSelectForeignAtRoot = all {
    anchor' = "rootGuardian",
    elements' = "",
    delivered' = "wrongRoot",
    lastAction' = "bugSelectForeignAtRoot",
  }

  action step = any {
    selectRelativeEmpty,
    selectRelativeRoot,
    selectRelativeChild,
    selectAbsoluteLocal,
    selectAbsoluteForeignEmpty,
    selectAbsoluteForeignPath,
    selectUnparseable,
  }

  action bugStep = any {
    step,
    bugSelectForeignAtRoot,
  }

  val invariant: bool = and {
    (lastAction == "init") implies (anchor == "none" and elements == "" and delivered == "none"),
    (lastAction == "selectRelativeEmpty") implies (anchor == "deadLetters" and elements == "" and delivered == "deadLetters"),
    (lastAction == "selectRelativeRoot") implies (anchor == "rootGuardian" and elements == "user/c2" and delivered == "c2"),
    (lastAction == "selectRelativeChild") implies (anchor == "lookupRoot" and elements == "c21" and delivered == "c21"),
    (lastAction == "selectAbsoluteLocal") implies (anchor == "rootGuardian" and elements == "user/c2" and delivered == "c2"),
    (lastAction == "selectAbsoluteForeignEmpty") implies (anchor == "deadLetters" and elements == "" and delivered == "deadLetters"),
    (lastAction == "selectAbsoluteForeignPath") implies (anchor == "deadLetters" and elements == "user/c2" and delivered == "deadLetters"),
    (lastAction == "selectUnparseable") implies (anchor == "deadLetters" and elements == "" and delivered == "deadLetters"),
    (lastAction == "bugSelectForeignAtRoot") implies (anchor == "deadLetters" and delivered == "deadLetters"),
  }

  run selectionAnchorAllCasesTest =
    init
      .then(selectRelativeEmpty).expect(invariant)
      .then(selectRelativeRoot).expect(invariant)
      .then(selectRelativeChild).expect(invariant)
      .then(selectAbsoluteLocal).expect(invariant)
      .then(selectAbsoluteForeignEmpty).expect(invariant)
      .then(selectAbsoluteForeignPath).expect(invariant)
      .then(selectUnparseable).expect(invariant)

  run bugForeignAtRootViolatesInvariantTest =
    init
      .then(bugSelectForeignAtRoot).expect(not(invariant))
}
