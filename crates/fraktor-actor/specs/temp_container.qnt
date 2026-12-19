// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
//
// temp_container: which ask a selection under `/temp` reaches (Issue #1648,
// Pekko v2.0.0 actor/ActorRef.scala:735-805, actor/ActorRefProvider.scala:
// 554-555 and 608-618, pattern/AskSupport.scala:598-599 and 654-678).
//
// Each ask registers its reply address (`PromiseActorRef`) as a child of the
// `/temp` container when it starts and unregisters it when it ends. The root
// guardian hands a selection at `temp` to the container, which reaches a
// child only for exactly one more element, a name it has registered; any
// other element (`..`, a pattern, a missing name, a grandchild) goes to dead
// letters, and a selection of `/temp` itself is dropped. A reply through the
// selection ends the ask, as any reply does.
//
// `delivered` is where the last selection went: `k` for the reply address of
// ask `k`, 0 for dead letters, -2 when it was dropped, and -1 when the last
// action sent nothing. `reachedEnded` is whether the last selection reached
// an ask that had already ended.
//
// Broken shapes: before the fix the container did not exist, so even a
// registered name went to dead letters. The `bug` actions are the two ways a
// fix can go wrong: an ask that ends without unregistering its address
// (`bugFinish`), and a selection that walks `..` under `/temp` as under any
// other actor (`bugSelectParent`).
module temp_container {
  pure val MAX_ASKS = 3

  var started: int
  var pending: Set[int]
  var registered: Set[int]
  var delivered: int
  var reachedEnded: bool
  var lastAction: str

  action init = all {
    started' = 0,
    pending' = Set(),
    registered' = Set(),
    delivered' = -1,
    reachedEnded' = false,
    lastAction' = "init",
  }

  // An ask starts and registers its reply address under `/temp`.
  action ask = all {
    started < MAX_ASKS,
    started' = started + 1,
    pending' = pending.union(Set(started + 1)),
    registered' = registered.union(Set(started + 1)),
    delivered' = -1,
    reachedEnded' = false,
    lastAction' = "ask",
  }

  // Ask `k` ends by a reply to its address, and unregisters it.
  action finish(k: int): bool = all {
    pending.contains(k),
    started' = started,
    pending' = pending.exclude(Set(k)),
    registered' = registered.exclude(Set(k)),
    delivered' = -1,
    reachedEnded' = false,
    lastAction' = "finish",
  }

  action bugFinish(k: int): bool = all {
    pending.contains(k),
    started' = started,
    pending' = pending.exclude(Set(k)),
    registered' = registered,
    delivered' = -1,
    reachedEnded' = false,
    lastAction' = "bugFinish",
  }

  // The selection reaches the registered address of ask `k`, which ends it.
  action reach(k: int, name: str): bool = all {
    started' = started,
    pending' = pending.exclude(Set(k)),
    registered' = registered.exclude(Set(k)),
    delivered' = k,
    reachedEnded' = not(pending.contains(k)),
    lastAction' = name,
  }

  action unresolved(target: int, name: str): bool = all {
    started' = started,
    pending' = pending,
    registered' = registered,
    delivered' = target,
    reachedEnded' = false,
    lastAction' = name,
  }

  // `/temp/<name of k>`.
  action selectName(k: int): bool = all {
    k >= 1,
    k <= started,
    if (registered.contains(k)) reach(k, "selectName") else unresolved(0, "selectName"),
  }

  // `/temp/../temp/<name of k>`.
  action selectParent(k: int): bool = all { k >= 1, k <= started, unresolved(0, "selectParent") }

  action bugSelectParent(k: int): bool = all {
    k >= 1,
    k <= started,
    if (registered.contains(k)) reach(k, "bugSelectParent") else unresolved(0, "bugSelectParent"),
  }

  // `/temp/<name of k>/missing`.
  action selectGrandchild(k: int): bool = all { k >= 1, k <= started, unresolved(0, "selectGrandchild") }

  // `/temp/*`, `/temp/missing` and `/temp`.
  action selectWildcard = unresolved(0, "selectWildcard")

  action selectMissing = unresolved(0, "selectMissing")

  action selectContainer = unresolved(-2, "selectContainer")

  action stepWith(bugged: bool): bool = {
    nondet k = 1.to(MAX_ASKS).oneOf()
    any {
      ask,
      if (bugged) bugFinish(k) else finish(k),
      selectName(k),
      selectParent(k),
      selectGrandchild(k),
      selectWildcard,
      selectMissing,
      selectContainer,
    }
  }

  action step = stepWith(false)

  action stepBugFinish = stepWith(true)

  action stepBugParent = {
    nondet k = 1.to(MAX_ASKS).oneOf()
    any { ask, finish(k), selectName(k), bugSelectParent(k), selectGrandchild(k), selectWildcard, selectMissing }
  }

  // The container holds the address of every ask in progress and no other.
  val registeredWhilePending = registered == pending

  // No selection reaches an ask that has ended.
  val noEndedAskIsReached = not(reachedEnded)

  // Only a single registered name under `/temp` reaches an address.
  val onlyANameReaches = delivered > 0 implies lastAction == "selectName"

  val invariant = all {
    registeredWhilePending,
    noEndedAskIsReached,
    onlyANameReaches,
    pending.subseteq(1.to(started)),
  }

  // A reply through the selection of the sender's path ends the ask
  // (AskSpec "work when reply uses actor selection").
  run replyThroughSelectionTest =
    init
      .then(ask)
      .then(selectName(1))
      .expect(delivered == 1 and pending == Set() and invariant)
      .then(selectName(1))
      .expect(delivered == 0 and invariant)

  // `*`, `..`, a missing child and a grandchild go to dead letters, and the
  // container itself drops the message (AskSpec L153-225).
  run otherElementsGoToDeadLettersTest =
    init
      .then(ask)
      .then(selectWildcard)
      .expect(delivered == 0 and invariant)
      .then(selectParent(1))
      .expect(delivered == 0 and invariant)
      .then(selectMissing)
      .expect(delivered == 0 and invariant)
      .then(selectGrandchild(1))
      .expect(delivered == 0 and pending == Set(1) and invariant)
      .then(selectContainer)
      .expect(delivered == -2 and invariant)

  // An ask that ended otherwise is no longer under `/temp`.
  run endedAskIsUnregisteredTest =
    init
      .then(ask)
      .then(ask)
      .then(finish(1))
      .then(selectName(1))
      .expect(delivered == 0 and invariant)
      .then(selectName(2))
      .expect(delivered == 2 and invariant)

  // Negative controls.
  run bugFinishKeepsTheAddressTest =
    init
      .then(ask)
      .then(bugFinish(1))
      .then(selectName(1))
      .expect(delivered == 1 and not(noEndedAskIsReached))

  run bugParentReachesTheAddressTest =
    init
      .then(ask)
      .then(bugSelectParent(1))
      .expect(delivered == 1 and not(onlyANameReaches))
}
