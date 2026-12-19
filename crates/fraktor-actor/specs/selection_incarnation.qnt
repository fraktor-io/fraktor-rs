// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
//
// selection_incarnation: which incarnation a selection delivers to when the
// actor at a path is stopped and created again (Issues #1434, #1503, #1306
// and #1883, Pekko v2.0.0 actor/ActorSelection.scala:180-262,
// actor/dungeon/Children.scala:230-243 and ActorSelectionSpec.scala:150-435).
//
// One path `/user/anchor` holds at most one incarnation at a time; each
// incarnation `k` creates two children, `child` and `child2`, as it starts.
// Pekko's `deliverSelection` walks from the anchor's own cell, so a selection
// made by incarnation `k` (`context.actorSelection("child")`) reaches the child
// of `k` only while `k` lives; once `k` stopped, its cell has no children and
// the message goes to dead letters, even after a later incarnation took the
// path. `getSingleChild` splits a `#uid` off the element, so a string path
// `/user/anchor/child#<uid>` reaches the child only when its uid is the one
// named.
//
// `ActorSelection(anchorRef, path)` (#1306) anchors a selection at any
// handle, also one a caller kept after its incarnation stopped. Built from
// the handle of incarnation `k`, `"child"` walks from the cell of `k` as
// `context.actorSelection` does, `""` sends to `k` itself, and `".."` from
// the child of `k` goes to the parent that created it (`getParent`). Relative
// parent paths (`"../child2"`, `"../*"`) step up to `k` and then down to its
// children only while `k` lives. Anchored at `/user/anchor/missing`, a path
// that resolved to no actor (an `EmptyLocalActorRef`), `".."` does not walk:
// the empty reference takes it as a dead letter (`ActorRef.scala`
// `EmptyLocalActorRef.specialHandle`).
//
// Wildcards and `Identify` (#1883, `ActorSelectionSpec.scala:179-189, 230-275,
// 299-317, 388-433`): `"*"` matches both `child` and `child2` (2 replies),
// `"child?"` matches only `child2` (1 reply), and neither matches children of
// a later incarnation when anchored at a stopped handle. Sending `Identify` to
// a non-existing path (`/user/anchor/missing`, `/deadLetters`, a stopped
// anchor, or a single-match wildcard `"child?/missing"` where `wildcardFanOut`
// stays false) replies `ActorIdentity(None)` without publishing a `DeadLetter`.
// After a multi-child wildcard fan-out (`"*/missing"` on a live anchor, where
// `matching.size > 1` sets `wildcardFanOut = true`), unresolved branches are
// silently dropped with neither `ActorIdentity(None)` nor `DeadLetter`.
//
// `delivered` is where the last send went: 0 for dead letters, `ActorIdentity(None)`,
// or a wildcard fan-out drop; `k` for the anchor or children of incarnation `k`;
// -1 when the last action sent nothing. `deliveredCount` is how many actors
// received the last send (or answered `ActorIdentity(Some(_))`), -1 when nothing
// was sent. `identityNoneCount` and `deadLetterCount` count `ActorIdentity(None)`
// replies and `DeadLetter` publications from the last step. `named` is the
// incarnation the last send addressed by the uid a string path carried or by
// the handle of `k` it was anchored at, 0 when the last action was not such a send.
//
// A creation draws its identifier before it takes the path (#1952). When
// incarnation `k + 1` draws it on another thread before incarnation `k`
// creates its child, the child carries the larger identifier; `drewEarly`
// holds each such `k + 1`. `getParent` is the parent
// the child was created by (`ActorRef.scala:387`), so this changes nothing
// for `..`.
//
// Broken shapes before the fix: the walk looked children up by the anchor's
// path (#1434), the uid after `#` was dropped from an addressed path and
// kept in the name of a relative one (#1503), `..` from a stopped handle
// went to whatever lived at the parent's path (#1306), and then to the
// incarnation at the parent's path whose identifier was smaller than the
// child's (#1952). The `bug` actions deliver to whichever incarnation lives
// at the path, or for `bugIdOrderSendToParent` to the live one that drew
// its identifier before the child.
module selection_incarnation {
  pure val MAX_INCARNATIONS = 3

  var live: int
  var held: int
  var created: int
  var delivered: int
  var deliveredCount: int
  var identityNoneCount: int
  var deadLetterCount: int
  var named: int
  var lastAction: str
  var drewEarly: Set[int]

  action init = all {
    live' = 0,
    held' = 0,
    created' = 0,
    delivered' = -1,
    deliveredCount' = -1,
    identityNoneCount' = 0,
    deadLetterCount' = 0,
    named' = 0,
    lastAction' = "init",
    drewEarly' = Set(),
  }

  // A new incarnation takes the free path and creates its children (`child` and `child2`).
  action spawn = all {
    live == 0,
    created < MAX_INCARNATIONS,
    live' = created + 1,
    created' = created + 1,
    held' = held,
    delivered' = -1,
    deliveredCount' = -1,
    identityNoneCount' = 0,
    deadLetterCount' = 0,
    named' = 0,
    lastAction' = "spawn",
    drewEarly' = drewEarly,
  }

  // A new incarnation takes the free path, and the next one draws its
  // identifier on another thread before this one creates its children.
  action spawnDrawingNext = all {
    live == 0,
    created < MAX_INCARNATIONS,
    live' = created + 1,
    created' = created + 1,
    held' = held,
    delivered' = -1,
    deliveredCount' = -1,
    identityNoneCount' = 0,
    deadLetterCount' = 0,
    named' = 0,
    lastAction' = "spawnDrawingNext",
    drewEarly' = drewEarly.union(Set(created + 2)),
  }

  // The live incarnation stops with its children, freeing the path.
  action stop = all {
    live > 0,
    live' = 0,
    created' = created,
    held' = held,
    delivered' = -1,
    deliveredCount' = -1,
    identityNoneCount' = 0,
    deadLetterCount' = 0,
    named' = 0,
    lastAction' = "stop",
    drewEarly' = drewEarly,
  }

  // The live incarnation makes `context.actorSelection("child")` and hands
  // it out, replacing the selection held before.
  action makeSelection = all {
    live > 0,
    held' = live,
    live' = live,
    created' = created,
    delivered' = -1,
    deliveredCount' = -1,
    identityNoneCount' = 0,
    deadLetterCount' = 0,
    named' = 0,
    lastAction' = "makeSelection",
    drewEarly' = drewEarly,
  }

  // `ActorSelection(<handle of k>, "child")`, made from outside, also after
  // `k` stopped, replacing the selection held before.
  action makeSelectionFromRef(k: int): bool = all {
    k > 0,
    k <= created,
    held' = k,
    live' = live,
    created' = created,
    delivered' = -1,
    deliveredCount' = -1,
    identityNoneCount' = 0,
    deadLetterCount' = 0,
    named' = 0,
    lastAction' = "makeSelectionFromRef",
    drewEarly' = drewEarly,
  }

  action observe(target: int, count: int, idNone: int, dead: int, uid: int, name: str): bool = all {
    live' = live,
    held' = held,
    created' = created,
    delivered' = target,
    deliveredCount' = count,
    identityNoneCount' = idNone,
    deadLetterCount' = dead,
    named' = uid,
    lastAction' = name,
    drewEarly' = drewEarly,
  }

  action sendTo(target: int, uid: int, name: str): bool =
    observe(target, if (target > 0) 1 else 0, 0, if (target == 0) 1 else 0, uid, name)

  // The held selection reaches the child of its own anchor while it lives.
  action sendHeld = all {
    held > 0,
    sendTo(if (held == live) held else 0, 0, "sendHeld"),
  }

  // `/user/anchor/child#<uid of the child of k>` reaches that child only.
  action sendByUid(k: int): bool = all {
    k <= created,
    sendTo(if (k == live) k else 0, k, "sendByUid"),
  }

  // `ActorSelection(<handle of k>, "")` sends to `k` itself.
  action sendDirect(k: int): bool = all {
    k > 0,
    k <= created,
    sendTo(if (k == live) k else 0, k, "sendDirect"),
  }

  // `ActorSelection(<handle of the child of k>, "..")` goes to `k`.
  action sendToParent(k: int): bool = all {
    k > 0,
    k <= created,
    sendTo(if (k == live) k else 0, k, "sendToParent"),
  }

  // `ActorSelection(<resolved /user/anchor/missing>, "..")`.
  action sendUpFromMissing = sendTo(0, 0, "sendUpFromMissing")

  // `ActorSelection(<handle of k>, "*") ! Identify`: matches `child` and `child2`.
  action identifyWildcardAll(k: int): bool = all {
    k > 0,
    k <= created,
    if (k == live)
      observe(k, 2, 0, 0, k, "identifyWildcardAll")
    else
      observe(0, 0, 1, 0, k, "identifyWildcardAll"),
  }

  // `ActorSelection(<handle of k>, "child?") ! Identify`: matches only `child2`.
  action identifyWildcardSingle(k: int): bool = all {
    k > 0,
    k <= created,
    if (k == live)
      observe(k, 1, 0, 0, k, "identifyWildcardSingle")
    else
      observe(0, 0, 1, 0, k, "identifyWildcardSingle"),
  }

  // `ActorSelection(<handle of k>, "*/missing") ! Identify`: when `k` lives,
  // `*` fans out across 2 children (`wildcardFanOut = true`), so missing
  // descendants drop silently; when `k` stopped, 0 children match before
  // fan-out and `ActorIdentity(None)` is replied.
  action identifyWildcardFanOutMissing(k: int): bool = all {
    k > 0,
    k <= created,
    if (k == live)
      observe(0, 0, 0, 0, k, "identifyWildcardFanOutMissing")
    else
      observe(0, 0, 1, 0, k, "identifyWildcardFanOutMissing"),
  }

  // `ActorSelection(<handle of k>, "child?/missing") ! Identify`: matches 1
  // child when `k` lives (`wildcardFanOut` stays false), so missing descendant
  // replies `ActorIdentity(None)` without publishing `DeadLetter`.
  action identifyWildcardSingleMissing(k: int): bool = all {
    k > 0,
    k <= created,
    observe(0, 0, 1, 0, k, "identifyWildcardSingleMissing"),
  }

  // `ActorSelection(<handle of the child of k>, "../child2") ! Identify`.
  action identifyParentSibling(k: int): bool = all {
    k > 0,
    k <= created,
    if (k == live)
      observe(k, 1, 0, 0, k, "identifyParentSibling")
    else
      observe(0, 0, 1, 0, k, "identifyParentSibling"),
  }

  // `ActorSelection(<handle of the child of k>, "../*") ! Identify`.
  action identifyParentWildcard(k: int): bool = all {
    k > 0,
    k <= created,
    if (k == live)
      observe(k, 2, 0, 0, k, "identifyParentWildcard")
    else
      observe(0, 0, 1, 0, k, "identifyParentWildcard"),
  }

  // `system.actorSelection("/user/anchor/missing") ! Identify`.
  action identifyMissing =
    observe(0, 0, 1, 0, 0, "identifyMissing")

  // `system.actorSelection("/deadLetters") ! Identify`.
  action identifyDeadLetters =
    observe(0, 0, 1, 0, 0, "identifyDeadLetters")

  action bugSendHeld = all {
    held > 0,
    sendTo(live, 0, "bugSendHeld"),
  }

  action bugSendByUid(k: int): bool = all {
    k <= created,
    sendTo(live, k, "bugSendByUid"),
  }

  action bugSendUpFromMissing = sendTo(live, 0, "bugSendUpFromMissing")

  action bugSendToParent(k: int): bool = all {
    k > 0,
    k <= created,
    sendTo(live, k, "bugSendToParent"),
  }

  // The live incarnation takes `..` from the child of `k` when it is `k`,
  // or when it drew its identifier before that child was created.
  action bugIdOrderSendToParent(k: int): bool = all {
    k > 0,
    k <= created,
    sendTo(if (k == live or (live == k + 1 and drewEarly.contains(live))) live else 0, k, "bugIdOrderSendToParent"),
  }

  // Broken wildcard: delivers to whichever incarnation lives at the path.
  action bugIdentifyWildcardAll(k: int): bool = all {
    k > 0,
    k <= created,
    if (live > 0)
      observe(live, 2, 0, 0, k, "bugIdentifyWildcardAll")
    else
      observe(0, 0, 1, 0, k, "bugIdentifyWildcardAll"),
  }

  // Broken `?` wildcard: matches both `child` and `child2` instead of only `child2`.
  action bugIdentifyWildcardSingleMatchesTwo(k: int): bool = all {
    k > 0,
    k <= created,
    if (k == live)
      observe(k, 2, 0, 0, k, "bugIdentifyWildcardSingleMatchesTwo")
    else
      observe(0, 0, 1, 0, k, "bugIdentifyWildcardSingleMatchesTwo"),
  }

  // Broken wildcard fan-out: replies `ActorIdentity(None)` even after multi-child fan-out.
  action bugIdentifyWildcardFanOutRepliesNone(k: int): bool = all {
    k > 0,
    k <= created,
    observe(0, 0, 1, 0, k, "bugIdentifyWildcardFanOutRepliesNone"),
  }

  // Broken relative parent sibling: delivers `../child2` from stopped `k` to live incarnation.
  action bugIdentifyParentSibling(k: int): bool = all {
    k > 0,
    k <= created,
    if (live > 0)
      observe(live, 1, 0, 0, k, "bugIdentifyParentSibling")
    else
      observe(0, 0, 1, 0, k, "bugIdentifyParentSibling"),
  }

  // Broken missing `Identify`: publishes `DeadLetter` instead of replying `ActorIdentity(None)`.
  action bugIdentifyMissingPublishesDeadLetter =
    observe(0, 0, 0, 1, 0, "bugIdentifyMissingPublishesDeadLetter")

  // Broken missing `Identify`: drops silently instead of replying `ActorIdentity(None)`.
  action bugIdentifyMissingDrops =
    observe(0, 0, 0, 0, 0, "bugIdentifyMissingDrops")

  action step = {
    nondet k = 1.to(MAX_INCARNATIONS).oneOf()
    any {
      spawn,
      spawnDrawingNext,
      stop,
      makeSelection,
      makeSelectionFromRef(k),
      sendHeld,
      sendByUid(k),
      sendDirect(k),
      sendToParent(k),
      sendUpFromMissing,
      identifyWildcardAll(k),
      identifyWildcardSingle(k),
      identifyWildcardFanOutMissing(k),
      identifyWildcardSingleMissing(k),
      identifyParentSibling(k),
      identifyParentWildcard(k),
      identifyMissing,
      identifyDeadLetters,
    }
  }

  action stepBugHeld = {
    nondet k = 1.to(MAX_INCARNATIONS).oneOf()
    any { spawn, spawnDrawingNext, stop, makeSelection, makeSelectionFromRef(k), bugSendHeld, sendByUid(k), sendDirect(k), sendToParent(k), sendUpFromMissing }
  }

  action stepBugUid = {
    nondet k = 1.to(MAX_INCARNATIONS).oneOf()
    any { spawn, spawnDrawingNext, stop, makeSelection, makeSelectionFromRef(k), sendHeld, bugSendByUid(k), sendDirect(k), sendToParent(k), sendUpFromMissing }
  }

  action stepBugMissing = {
    nondet k = 1.to(MAX_INCARNATIONS).oneOf()
    any { spawn, spawnDrawingNext, stop, makeSelection, makeSelectionFromRef(k), sendHeld, sendByUid(k), sendDirect(k), sendToParent(k), bugSendUpFromMissing }
  }

  action stepBugIdOrder = {
    nondet k = 1.to(MAX_INCARNATIONS).oneOf()
    any { spawn, spawnDrawingNext, stop, makeSelection, makeSelectionFromRef(k), sendHeld, sendByUid(k), sendDirect(k), bugIdOrderSendToParent(k), sendUpFromMissing }
  }

  action stepBugParent = {
    nondet k = 1.to(MAX_INCARNATIONS).oneOf()
    any { spawn, spawnDrawingNext, stop, makeSelection, makeSelectionFromRef(k), sendHeld, sendByUid(k), sendDirect(k), bugSendToParent(k), sendUpFromMissing }
  }

  action stepBugWildcard = {
    nondet k = 1.to(MAX_INCARNATIONS).oneOf()
    any { spawn, stop, bugIdentifyWildcardAll(k), bugIdentifyWildcardSingleMatchesTwo(k) }
  }

  action stepBugWildcardFanOut = {
    nondet k = 1.to(MAX_INCARNATIONS).oneOf()
    any { spawn, stop, bugIdentifyWildcardFanOutRepliesNone(k) }
  }

  action stepBugParentSibling = {
    nondet k = 1.to(MAX_INCARNATIONS).oneOf()
    any { spawn, stop, bugIdentifyParentSibling(k) }
  }

  action stepBugIdentifyMissing = {
    any { spawn, stop, bugIdentifyMissingPublishesDeadLetter, bugIdentifyMissingDrops }
  }

  val isIdentifyAction = Set(
    "identifyWildcardAll", "bugIdentifyWildcardAll",
    "identifyWildcardSingle", "bugIdentifyWildcardSingleMatchesTwo",
    "identifyWildcardFanOutMissing", "bugIdentifyWildcardFanOutRepliesNone",
    "identifyWildcardSingleMissing",
    "identifyParentSibling", "bugIdentifyParentSibling",
    "identifyParentWildcard",
    "identifyMissing", "bugIdentifyMissingPublishesDeadLetter", "bugIdentifyMissingDrops",
    "identifyDeadLetters"
  ).contains(lastAction)

  // A send reaches no incarnation but the live one.
  val onlyTheLiveIncarnationReceives = delivered > 0 implies delivered == live

  // A held selection never reaches a child of another incarnation.
  val heldReachesItsOwnAnchor =
    (lastAction == "sendHeld" or lastAction == "bugSendHeld") and delivered > 0 implies delivered == held

  // A string path with a uid, or a selection anchored at the handle of an
  // incarnation, never reaches another incarnation.
  val uidReachesItsOwnIncarnation = named > 0 and delivered > 0 implies delivered == named

  // A selection anchored at a path that resolved to no actor reaches no one.
  val missingAnchorReachesNoOne =
    (lastAction == "sendUpFromMissing" or lastAction == "bugSendUpFromMissing") implies delivered <= 0

  // `Identify` never publishes a `DeadLetter`.
  val identifyNeverPublishesDeadLetter =
    isIdentifyAction implies deadLetterCount == 0

  // Non-existing paths, `/deadLetters`, single-match wildcard misses, and
  // stopped-anchor `Identify` selections reply `ActorIdentity(None)`.
  val missingIdentifyRepliesNone = all {
    Set(
      "identifyMissing", "bugIdentifyMissingPublishesDeadLetter", "bugIdentifyMissingDrops",
      "identifyDeadLetters", "identifyWildcardSingleMissing"
    ).contains(lastAction)
      implies (delivered == 0 and deliveredCount == 0 and identityNoneCount == 1 and deadLetterCount == 0),
    (isIdentifyAction and named > 0 and named != live)
      implies (delivered == 0 and deliveredCount == 0 and identityNoneCount == 1 and deadLetterCount == 0),
  }

  // Wildcard fan-out (`matching.len() > 1`) suppresses `ActorIdentity(None)` on
  // unresolved descendants; 0 matches before fan-out still replies `None`.
  val wildcardFanOutSuppressesNone =
    Set("identifyWildcardFanOutMissing", "bugIdentifyWildcardFanOutRepliesNone").contains(lastAction)
      implies (
        delivered == 0 and deliveredCount == 0 and deadLetterCount == 0 and
        (if (named == live) identityNoneCount == 0 else identityNoneCount == 1)
      )

  // `*` matches both children (`child`, `child2`); `?` and `../child2` match one.
  val wildcardCountMatchesPattern = all {
    (Set("identifyWildcardAll", "bugIdentifyWildcardAll", "identifyParentWildcard").contains(lastAction) and delivered > 0)
      implies deliveredCount == 2,
    (Set("identifyWildcardSingle", "bugIdentifyWildcardSingleMatchesTwo", "identifyParentSibling", "bugIdentifyParentSibling").contains(lastAction) and delivered > 0)
      implies deliveredCount == 1,
  }

  val invariant = all {
    onlyTheLiveIncarnationReceives,
    missingAnchorReachesNoOne,
    heldReachesItsOwnAnchor,
    uidReachesItsOwnIncarnation,
    identifyNeverPublishesDeadLetter,
    missingIdentifyRepliesNone,
    wildcardFanOutSuppressesNone,
    wildcardCountMatchesPattern,
    live <= created,
    held <= created,
  }

  // The stale selection of a stopped incarnation goes to dead letters after
  // a later incarnation took the path; its own selection reaches its child.
  run staleSelectionReachesDeadLettersTest =
    init
      .then(spawn)
      .then(makeSelection)
      .then(sendHeld)
      .expect(delivered == 1 and invariant)
      .then(stop)
      .then(spawn)
      .then(sendHeld)
      .expect(delivered == 0 and live == 2 and invariant)
      .then(makeSelection)
      .then(sendHeld)
      .expect(delivered == 2 and invariant)

  // The uid in the string path picks the incarnation.
  run uidNamesTheIncarnationTest =
    init
      .then(spawn)
      .then(stop)
      .then(spawn)
      .then(sendByUid(1))
      .expect(delivered == 0 and invariant)
      .then(sendByUid(2))
      .expect(delivered == 2 and invariant)

  // A selection built from the kept handle of a stopped incarnation reaches
  // dead letters after a later incarnation took the path, whether it walks
  // down, sends to the anchor itself or steps up from its child.
  run selectionFromAStoppedHandleReachesDeadLettersTest =
    init
      .then(spawn)
      .then(makeSelectionFromRef(1))
      .then(sendHeld)
      .expect(delivered == 1 and invariant)
      .then(sendDirect(1))
      .expect(delivered == 1 and invariant)
      .then(sendToParent(1))
      .expect(delivered == 1 and invariant)
      .then(stop)
      .then(spawn)
      .then(sendHeld)
      .expect(delivered == 0 and invariant)
      .then(makeSelectionFromRef(1))
      .then(sendHeld)
      .expect(delivered == 0 and invariant)
      .then(sendDirect(1))
      .expect(delivered == 0 and invariant)
      .then(sendToParent(1))
      .expect(delivered == 0 and invariant)
      .then(sendToParent(2))
      .expect(delivered == 2 and invariant)
      .then(sendUpFromMissing)
      .expect(delivered == 0 and invariant)

  // `..` from the child of a stopped incarnation goes to dead letters, also
  // when the later incarnation drew its identifier before that child.
  run parentDrawnBeforeTheChildIsNotItsParentTest =
    init
      .then(spawnDrawingNext)
      .then(sendToParent(1))
      .expect(delivered == 1 and invariant)
      .then(stop)
      .then(spawn)
      .then(sendToParent(1))
      .expect(delivered == 0 and live == 2 and drewEarly.contains(2) and invariant)
      .then(sendToParent(2))
      .expect(delivered == 2 and invariant)

  // Negative controls: the broken walk reaches the later incarnation.
  run bugHeldReachesTheLaterIncarnationTest =
    init
      .then(spawn)
      .then(makeSelection)
      .then(stop)
      .then(spawn)
      .then(bugSendHeld)
      .expect(delivered == 2 and held == 1 and not(heldReachesItsOwnAnchor))

  run bugUidReachesTheLaterIncarnationTest =
    init
      .then(spawn)
      .then(stop)
      .then(spawn)
      .then(bugSendByUid(1))
      .expect(delivered == 2 and live == 2 and not(uidReachesItsOwnIncarnation))

  run bugParentReachesTheLaterIncarnationTest =
    init
      .then(spawn)
      .then(stop)
      .then(spawn)
      .then(bugSendToParent(1))
      .expect(delivered == 2 and live == 2 and not(uidReachesItsOwnIncarnation))

  run bugIdOrderParentReachesTheEarlyDrawnIncarnationTest =
    init
      .then(spawnDrawingNext)
      .then(stop)
      .then(spawn)
      .then(bugIdOrderSendToParent(1))
      .expect(delivered == 2 and live == 2 and not(uidReachesItsOwnIncarnation))

  run bugMissingAnchorReachesTheLiveIncarnationTest =
    init
      .then(spawn)
      .then(bugSendUpFromMissing)
      .expect(delivered == 1 and not(missingAnchorReachesNoOne))

  // Positive witness: wildcards (`*` / `?`), relative parent paths
  // (`../child2`, `../*`), wildcard fan-out drop (`*/missing`), single-match
  // wildcard miss (`child?/missing`), and non-existing `Identify` paths.
  run wildcardAndParentIdentifyTest =
    init
      .then(identifyMissing)
      .expect(delivered == 0 and identityNoneCount == 1 and deadLetterCount == 0 and invariant)
      .then(identifyDeadLetters)
      .expect(delivered == 0 and identityNoneCount == 1 and deadLetterCount == 0 and invariant)
      .then(spawn)
      .then(identifyWildcardAll(1))
      .expect(delivered == 1 and deliveredCount == 2 and identityNoneCount == 0 and deadLetterCount == 0 and invariant)
      .then(identifyWildcardSingle(1))
      .expect(delivered == 1 and deliveredCount == 1 and identityNoneCount == 0 and deadLetterCount == 0 and invariant)
      .then(identifyWildcardFanOutMissing(1))
      .expect(delivered == 0 and deliveredCount == 0 and identityNoneCount == 0 and deadLetterCount == 0 and invariant)
      .then(identifyWildcardSingleMissing(1))
      .expect(delivered == 0 and deliveredCount == 0 and identityNoneCount == 1 and deadLetterCount == 0 and invariant)
      .then(identifyParentSibling(1))
      .expect(delivered == 1 and deliveredCount == 1 and identityNoneCount == 0 and deadLetterCount == 0 and invariant)
      .then(identifyParentWildcard(1))
      .expect(delivered == 1 and deliveredCount == 2 and identityNoneCount == 0 and deadLetterCount == 0 and invariant)
      .then(stop)
      .then(spawn)
      .then(identifyWildcardAll(1))
      .expect(delivered == 0 and deliveredCount == 0 and identityNoneCount == 1 and deadLetterCount == 0 and invariant)
      .then(identifyWildcardSingle(1))
      .expect(delivered == 0 and deliveredCount == 0 and identityNoneCount == 1 and deadLetterCount == 0 and invariant)
      .then(identifyWildcardFanOutMissing(1))
      .expect(delivered == 0 and deliveredCount == 0 and identityNoneCount == 1 and deadLetterCount == 0 and invariant)
      .then(identifyParentSibling(1))
      .expect(delivered == 0 and deliveredCount == 0 and identityNoneCount == 1 and deadLetterCount == 0 and invariant)
      .then(identifyParentWildcard(1))
      .expect(delivered == 0 and deliveredCount == 0 and identityNoneCount == 1 and deadLetterCount == 0 and invariant)
      .then(identifyWildcardAll(2))
      .expect(delivered == 2 and deliveredCount == 2 and identityNoneCount == 0 and deadLetterCount == 0 and invariant)

  // Negative controls for #1883: wildcard, relative parent, and `ActorIdentity(None)` bugs.
  run bugWildcardReachesLaterIncarnationTest =
    init
      .then(spawn)
      .then(stop)
      .then(spawn)
      .then(bugIdentifyWildcardAll(1))
      .expect(delivered == 2 and not(uidReachesItsOwnIncarnation) and not(invariant))

  run bugWildcardQuestionMatchesShortTest =
    init
      .then(spawn)
      .then(bugIdentifyWildcardSingleMatchesTwo(1))
      .expect(delivered == 1 and deliveredCount == 2 and not(wildcardCountMatchesPattern) and not(invariant))

  run bugWildcardFanOutRepliesNoneTest =
    init
      .then(spawn)
      .then(bugIdentifyWildcardFanOutRepliesNone(1))
      .expect(identityNoneCount == 1 and not(wildcardFanOutSuppressesNone) and not(invariant))

  run bugParentSiblingReachesLaterIncarnationTest =
    init
      .then(spawn)
      .then(stop)
      .then(spawn)
      .then(bugIdentifyParentSibling(1))
      .expect(delivered == 2 and not(uidReachesItsOwnIncarnation) and not(invariant))

  run bugIdentifyMissingPublishesDeadLetterTest =
    init
      .then(bugIdentifyMissingPublishesDeadLetter)
      .expect(deadLetterCount == 1 and not(identifyNeverPublishesDeadLetter) and not(invariant))

  run bugIdentifyMissingDropsTest =
    init
      .then(bugIdentifyMissingDrops)
      .expect(identityNoneCount == 0 and not(missingIdentifyRepliesNone) and not(invariant))
}
