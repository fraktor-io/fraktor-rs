// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
//
// selection_forward_and_elements: `ActorSelection::forward`,
// `ActorSelection::from_elements`, and `ActorSelection::to_serialization_format`
// (Issue #1303, Pekko v2.0.0 actor/ActorSelection.scala:124-135, 195-275).
//
// - `forward(message, context)` delivers `message` to every matching actor with
//   the original `context.sender()`, never replacing the sender with the
//   forwarding actor.
// - `from_elements(anchor, elements)` discards empty segments and builds the
//   same selection (parent `..`, child name, wildcard `*`/`?`) as `from_path`,
//   delivering to the same actors with the same senders.
// - `to_serialization_format()` renders the anchor's full path (including
//   address) followed by `/` and the joined path elements when non-empty,
//   without duplicating a trailing `/` on the root guardian anchor.
//
// Rust-specific 3-point checklist (testing-and-verification.md §4.1):
// 1. in-flight / deferred callback: `forward` enqueues synchronously during the
//    relay's receive turn; `from_elements` and `to_serialization_format` are
//    pure synchronous operations with no deferred callbacks.
// 2. Drop before completion: `ActorSelection` holds only a `Weak<ActorTree>`,
//    so dropping a selection or actor system retains no actor tables.
// 3. callback re-entry: `forward` posts to target mailboxes or dead letters
//    without synchronously re-entering the forwarding actor's `receive`.
module selection_forward_and_elements {
  var delivered: str
  var senders: str
  var serialized: str
  var fromPathMatches: bool
  var lastAction: str

  action init = all {
    delivered' = "none",
    senders' = "none",
    serialized' = "",
    fromPathMatches' = true,
    lastAction' = "init",
  }

  action forwardEmpty = all {
    delivered' = "w1",
    senders' = "origin",
    serialized' = "fraktor://SelectionForwardSpec/user/parent/w1",
    fromPathMatches' = true,
    lastAction' = "forwardEmpty",
  }

  action forwardChildName = all {
    delivered' = "w1",
    senders' = "origin",
    serialized' = "fraktor://SelectionForwardSpec/user/parent/w1",
    fromPathMatches' = true,
    lastAction' = "forwardChildName",
  }

  action forwardWildcard = all {
    delivered' = "w1,w2",
    senders' = "origin,origin",
    serialized' = "fraktor://SelectionForwardSpec/user/parent/w*",
    fromPathMatches' = true,
    lastAction' = "forwardWildcard",
  }

  action forwardParentChild = all {
    delivered' = "other",
    senders' = "origin",
    serialized' = "fraktor://SelectionForwardSpec/user/parent/w1/../other",
    fromPathMatches' = true,
    lastAction' = "forwardParentChild",
  }

  action forwardParentWildcard = all {
    delivered' = "w1,w2",
    senders' = "origin,origin",
    serialized' = "fraktor://SelectionForwardSpec/user/parent/w1/../w*",
    fromPathMatches' = true,
    lastAction' = "forwardParentWildcard",
  }

  action forwardFromRoot = all {
    delivered' = "w1,w2",
    senders' = "origin,origin",
    serialized' = "fraktor://SelectionForwardSpec/user/parent/w?",
    fromPathMatches' = true,
    lastAction' = "forwardFromRoot",
  }

  action forwardMissing = all {
    delivered' = "deadLetters",
    senders' = "origin",
    serialized' = "fraktor://SelectionForwardSpec/user/parent/missing",
    fromPathMatches' = true,
    lastAction' = "forwardMissing",
  }

  // Negative-control defect actions (not in step): each models a broken
  // behavior that must violate `invariant` and be rejected by Rust replay.
  action bugForwardReplacesSenderWithRelay = all {
    delivered' = "w1,w2",
    senders' = "relay,relay",
    serialized' = "fraktor://SelectionForwardSpec/user/parent/w*",
    fromPathMatches' = true,
    lastAction' = "bugForwardReplacesSenderWithRelay",
  }

  action bugFromElementsDivergesFromPath = all {
    delivered' = "w1",
    senders' = "origin",
    serialized' = "fraktor://SelectionForwardSpec/user/parent/w1/../w*",
    fromPathMatches' = false,
    lastAction' = "bugFromElementsDivergesFromPath",
  }

  action bugSerializationDropsElements = all {
    delivered' = "w1,w2",
    senders' = "origin,origin",
    serialized' = "fraktor://SelectionForwardSpec/user/parent/w1",
    fromPathMatches' = true,
    lastAction' = "bugSerializationDropsElements",
  }

  action step = any {
    forwardEmpty,
    forwardChildName,
    forwardWildcard,
    forwardParentChild,
    forwardParentWildcard,
    forwardFromRoot,
    forwardMissing,
  }

  val invariant: bool = and {
    (lastAction == "init") implies (delivered == "none" and senders == "none" and serialized == "" and fromPathMatches),
    (lastAction == "forwardEmpty") implies (
      delivered == "w1"
      and senders == "origin"
      and serialized == "fraktor://SelectionForwardSpec/user/parent/w1"
      and fromPathMatches
    ),
    (lastAction == "forwardChildName") implies (
      delivered == "w1"
      and senders == "origin"
      and serialized == "fraktor://SelectionForwardSpec/user/parent/w1"
      and fromPathMatches
    ),
    (lastAction == "forwardWildcard") implies (
      delivered == "w1,w2"
      and senders == "origin,origin"
      and serialized == "fraktor://SelectionForwardSpec/user/parent/w*"
      and fromPathMatches
    ),
    (lastAction == "forwardParentChild") implies (
      delivered == "other"
      and senders == "origin"
      and serialized == "fraktor://SelectionForwardSpec/user/parent/w1/../other"
      and fromPathMatches
    ),
    (lastAction == "forwardParentWildcard") implies (
      delivered == "w1,w2"
      and senders == "origin,origin"
      and serialized == "fraktor://SelectionForwardSpec/user/parent/w1/../w*"
      and fromPathMatches
    ),
    (lastAction == "forwardFromRoot") implies (
      delivered == "w1,w2"
      and senders == "origin,origin"
      and serialized == "fraktor://SelectionForwardSpec/user/parent/w?"
      and fromPathMatches
    ),
    (lastAction == "forwardMissing") implies (
      delivered == "deadLetters"
      and senders == "origin"
      and serialized == "fraktor://SelectionForwardSpec/user/parent/missing"
      and fromPathMatches
    ),
    (lastAction == "bugForwardReplacesSenderWithRelay") implies (senders == "origin,origin"),
    (lastAction == "bugFromElementsDivergesFromPath") implies (delivered == "w1,w2" and fromPathMatches),
    (lastAction == "bugSerializationDropsElements") implies (
      serialized == "fraktor://SelectionForwardSpec/user/parent/w1/../w*"
    ),
  }

  run selectionForwardAndElementsAllCasesTest =
    init
      .then(forwardEmpty).expect(invariant)
      .then(forwardChildName).expect(invariant)
      .then(forwardWildcard).expect(invariant)
      .then(forwardParentChild).expect(invariant)
      .then(forwardParentWildcard).expect(invariant)
      .then(forwardFromRoot).expect(invariant)
      .then(forwardMissing).expect(invariant)

  run bugForwardReplacesSenderViolatesInvariantTest =
    init
      .then(bugForwardReplacesSenderWithRelay).expect(not(invariant))

  run bugFromElementsDivergesViolatesInvariantTest =
    init
      .then(bugFromElementsDivergesFromPath).expect(not(invariant))

  run bugSerializationDropsElementsViolatesInvariantTest =
    init
      .then(bugSerializationDropsElements).expect(not(invariant))
}
