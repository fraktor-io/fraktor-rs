// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// The typed group router (#134), modeling Pekko v2.0.0:
// - `actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/routing/GroupRouterImpl.scala:62-138`
//   (`InitialGroupRouterImpl` subscribes to the receptionist, stashes up to
//    capacity before the first listing, drops on full stash, then transitions
//    to `GroupRouterImpl` and unstashes; `GroupRouterImpl` routes via its
//    `RoutingLogic`, drops when empty, prefers local reachable routees when
//    configured, and falls back to `allServiceInstances` when reachable is
//    empty)
// - `actor-typed-tests/src/test/scala/org/apache/pekko/actor/typed/scaladsl/RoutersSpec.scala:159-277`
//   (the 5 group cases)
//
// Routees 0 and 1 have local addresses; routee 2 has a remote address.
// Scope & check size: one group router over `AllIds = {0, 1, 2}` with
// `StashCapacity = 2`, bounded by `max_steps` in
// `quint-verify/typed_group_router.json`.
module typed_group_router {
  pure val MaxRoutees = 3
  pure val LocalIds = Set(0, 1)
  pure val AllIds = Set(0, 1, 2)
  pure val StashCapacity = 2

  // Lifecycle phase: "initial" before the first listing, "active" after.
  var phase: str
  // Whether local reachable routees are preferred over remote ones.
  var preferLocal: bool
  // Whether at least one listing has been handled in the active phase.
  var activeListingSeen: bool
  // Messages stashed before the first listing.
  var stashCount: int
  // Current sorted routee list installed in the routing logic.
  var routees: List[int]
  // Round-robin cursor.
  var nextIdx: int
  // Last reachable set received from a listing.
  var lastReachable: Set[int]
  // Last complete instance set received from a listing.
  var lastAll: Set[int]
  // Routee that received the most recent delivered message (-1 if none).
  var lastDelivered: int
  // Total messages delivered to a routee.
  var deliveredCount: int
  // Total messages published as Dropped due to empty routees.
  var droppedNoRoutees: int
  // Total messages published as Dropped due to full initial stash.
  var droppedStashFull: int

  pure def sorted(ids: Set[int]): List[int] =
    range(0, MaxRoutees).select(id => ids.contains(id))

  pure def toSet(ids: List[int]): Set[int] =
    ids.foldl(Set(), (acc, id) => acc.union(Set(id)))

  pure def firstDiffIndex(current: List[int], updated: List[int]): int =
    range(0, MaxRoutees).foldl(0, (acc, i) =>
      if (acc == i and i < current.length() and i < updated.length() and current[i] == updated[i]) i + 1
      else acc
    )

  pure def selectIdx(cursor: int, count: int): int =
    if (cursor >= count) 0 else cursor

  pure def updatedIdx(cursor: int, current: List[int], updated: List[int]): int =
    if (cursor > firstDiffIndex(current, updated)) cursor - 1 else cursor

  // Pure decision mirrored in `fraktor_actor_typed_domain::routing::GroupRouteeSource::select`.
  pure def selectSource(
    preferLocalRoutees: bool,
    hasLocalReachable: bool,
    hasAnyReachable: bool,
    allowUnreachableFallback: bool
  ): str =
    if (hasAnyReachable) {
      if (preferLocalRoutees and hasLocalReachable) "LocalReachable"
      else "AllReachable"
    } else if (allowUnreachableFallback) {
      "AllInstances"
    } else {
      "AllReachable"
    }

  pure def selectedRoutees(
    preferLocalRoutees: bool,
    reachable: Set[int],
    allInstances: Set[int],
    allowUnreachableFallback: bool
  ): List[int] = {
    val localReachable = reachable.intersect(LocalIds)
    val src = selectSource(
      preferLocalRoutees,
      localReachable != Set(),
      reachable != Set(),
      allowUnreachableFallback
    )
    if (src == "LocalReachable") sorted(localReachable)
    else if (src == "AllInstances") sorted(allInstances)
    else sorted(reachable)
  }

  action initWith(prefer: bool): bool = all {
    phase' = "initial",
    preferLocal' = prefer,
    activeListingSeen' = false,
    stashCount' = 0,
    routees' = [],
    nextIdx' = 0,
    lastReachable' = Set(),
    lastAll' = Set(),
    lastDelivered' = -1,
    deliveredCount' = 0,
    droppedNoRoutees' = 0,
    droppedStashFull' = 0,
  }

  action init = {
    nondet prefer = Set(false, true).oneOf()
    initWith(prefer)
  }

  // Send a user message to the group router.
  action send: bool =
    if (phase == "initial") {
      if (stashCount < StashCapacity) all {
        stashCount' = stashCount + 1,
        phase' = phase,
        preferLocal' = preferLocal,
        activeListingSeen' = activeListingSeen,
        routees' = routees,
        nextIdx' = nextIdx,
        lastReachable' = lastReachable,
        lastAll' = lastAll,
        lastDelivered' = -1,
        deliveredCount' = deliveredCount,
        droppedNoRoutees' = droppedNoRoutees,
        droppedStashFull' = droppedStashFull,
      } else all {
        droppedStashFull' = droppedStashFull + 1,
        phase' = phase,
        preferLocal' = preferLocal,
        activeListingSeen' = activeListingSeen,
        stashCount' = stashCount,
        routees' = routees,
        nextIdx' = nextIdx,
        lastReachable' = lastReachable,
        lastAll' = lastAll,
        lastDelivered' = -1,
        deliveredCount' = deliveredCount,
        droppedNoRoutees' = droppedNoRoutees,
      }
    } else if (routees.length() > 0) {
      val idx = selectIdx(nextIdx, routees.length())
      val target = routees[idx]
      all {
        nextIdx' = idx + 1,
        lastDelivered' = target,
        deliveredCount' = deliveredCount + 1,
        phase' = phase,
        preferLocal' = preferLocal,
        activeListingSeen' = activeListingSeen,
        stashCount' = stashCount,
        routees' = routees,
        lastReachable' = lastReachable,
        lastAll' = lastAll,
        droppedNoRoutees' = droppedNoRoutees,
        droppedStashFull' = droppedStashFull,
      }
    } else all {
      droppedNoRoutees' = droppedNoRoutees + 1,
      lastDelivered' = -1,
      phase' = phase,
      preferLocal' = preferLocal,
      activeListingSeen' = activeListingSeen,
      stashCount' = stashCount,
      routees' = routees,
      nextIdx' = nextIdx,
      lastReachable' = lastReachable,
      lastAll' = lastAll,
      deliveredCount' = deliveredCount,
      droppedStashFull' = droppedStashFull,
    }

  // Handle a receptionist Listing in either initial or active phase.
  action receiveListing(reachable: Set[int], allInstances: Set[int]): bool = {
    val allowFallback = phase == "active"
    val updated = selectedRoutees(preferLocal, reachable, allInstances, allowFallback)
    if (phase == "initial") {
      val stashed = stashCount
      val count = updated.length()
      val finalNext =
        if (count == 0 or stashed == 0) 0
        else ((stashed - 1) % count) + 1
      val finalTarget =
        if (count == 0 or stashed == 0) -1
        else updated[(stashed - 1) % count]
      all {
        phase' = "active",
        preferLocal' = preferLocal,
        activeListingSeen' = false,
        stashCount' = 0,
        routees' = updated,
        nextIdx' = finalNext,
        lastReachable' = reachable,
        lastAll' = allInstances,
        lastDelivered' = finalTarget,
        deliveredCount' = if (count > 0) deliveredCount + stashed else deliveredCount,
        droppedNoRoutees' = if (count == 0) droppedNoRoutees + stashed else droppedNoRoutees,
        droppedStashFull' = droppedStashFull,
      }
    } else all {
      phase' = "active",
      preferLocal' = preferLocal,
      activeListingSeen' = true,
      stashCount' = 0,
      routees' = updated,
      nextIdx' = updatedIdx(nextIdx, routees, updated),
      lastReachable' = reachable,
      lastAll' = allInstances,
      lastDelivered' = -1,
      deliveredCount' = deliveredCount,
      droppedNoRoutees' = droppedNoRoutees,
      droppedStashFull' = droppedStashFull,
    }
  }

  action randomListing: bool = {
    nondet reachable = AllIds.powerset().oneOf()
    nondet allInstances = AllIds.powerset().oneOf()
    receiveListing(reachable, allInstances)
  }

  action step = any {
    send,
    randomListing,
  }

  val stashBounded =
    stashCount >= 0 and stashCount <= StashCapacity

  val activeHasEmptyStash =
    phase == "active" implies stashCount == 0

  val routeesSorted =
    routees.indices().forall(i => i == 0 or routees[i - 1] < routees[i])

  val preferLocalHonored =
    (phase == "active" and preferLocal and lastReachable.intersect(LocalIds) != Set())
      implies toSet(routees) == lastReachable.intersect(LocalIds)

  val reachablePreferredOverUnreachable =
    (phase == "active" and lastReachable != Set())
      implies toSet(routees).subseteq(lastReachable)

  val unreachableFallbackWhenActive =
    (phase == "active" and activeListingSeen and lastReachable == Set())
      implies toSet(routees) == lastAll

  val cursorBounded =
    nextIdx >= 0 and nextIdx <= MaxRoutees

  val initialNoDeliveryOrNoRouteeDrop =
    phase == "initial" implies (deliveredCount == 0 and droppedNoRoutees == 0)

  val invariant = all {
    stashBounded,
    activeHasEmptyStash,
    routeesSorted,
    preferLocalHonored,
    reachablePreferredOverUnreachable,
    unreachableFallbackWhenActive,
    cursorBounded,
    initialNoDeliveryOrNoRouteeDrop,
  }

  // Initial stash replays messages once the first listing arrives.
  run initialStashAndUnstashTest =
    initWith(false)
      .then(send)
      .then(send)
      .then(receiveListing(Set(0, 1), Set(0, 1)))
      .expect(phase == "active" and stashCount == 0 and deliveredCount == 2 and lastDelivered == 1)

  // Empty listing causes active group router to publish Dropped.
  run emptyRouteesDropsMessagesTest =
    initWith(false)
      .then(receiveListing(Set(), Set()))
      .then(send)
      .then(send)
      .expect(droppedNoRoutees == 2 and deliveredCount == 0)

  // Prefer local routees when local reachable exists, fall back to remote otherwise.
  run preferLocalAndFallbackTest =
    initWith(true)
      .then(receiveListing(Set(0, 2), Set(0, 2)))
      .then(send)
      .then(send)
      .then(receiveListing(Set(2), Set(2)))
      .then(send)
      .expect(routees == [2] and lastDelivered == 2 and deliveredCount == 3)

  // Active group router falls back to unreachable instances only when reachable is empty.
  run unreachableFallbackTest =
    initWith(false)
      .then(receiveListing(Set(0), Set(0, 2)))
      .then(send)
      .then(send)
      .then(receiveListing(Set(), Set(2)))
      .then(send)
      .expect(routees == [2] and lastDelivered == 2 and deliveredCount == 3)
}
