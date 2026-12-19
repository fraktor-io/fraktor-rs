// spec-kind: impl
// RoutedEndpoint (crates/fraktor-actor-kernel/src/kernel/routing/routed_endpoint.rs), #1365, #1859.
//
// A routed actor reference holds its router (the routing logic and the
// routees, both of which the user may write) behind a lock that guards only
// the pointer to the current router, as Pekko v2.0.0 `RoutedActorCell` holds
// it in a volatile field. A message is routed on a snapshot taken under the
// lock: the routing logic selects with the lock released, so it may send the
// same router another message, which is routed on the same thread. A change of
// the routees (`addRoutee`, `removeRoutee`, `clearRoutees`) publishes a new
// router, and the router it replaces, which may hold the last reference to a
// user's routee, is dropped after the lock is released.
//
// Pekko v2.0.0 `Router.scala` routing rules modeled here:
// - Normal selection (`route`): `logic.select` runs outside the lock and picks
//   a recording routee (`delivered` counts what routees received).
// - `NoRoutee` (`routeNoRoutee`): when `logic.select` returns `NoRoutee`,
//   `Router.send` forwards the unwrapped message to `deadLetters` without
//   delivering to any routee.
// - `Broadcast` (`broadcast`): `Router.route` bypasses `logic.select` and
//   delivers via `SeveralRoutees(routees)` to all current `routees`; when
//   `routees` is empty, nothing is delivered and nothing goes to `deadLetters`.
// - `removeRoutee`: removes one routee from the router and drops the replaced
//   reference outside the lock (`RoutedActorCell.removeRoutees` / `Router.removeRoutee`).
module router_select_reentry {
  pure val MaxRoutees = 2

  type Op =
    | OpInit
    | OpRoute
    | OpRouteNoRoutee
    | OpBroadcast
    | OpAddRoutee
    | OpRemoveRoutee
    | OpClearRoutees

  var routees: int
  var delivered: int
  var deadLetters: int
  var dropped: int
  // Whether the last user code (a selection, a routee send, or a routee's
  // drop) ran while its caller held the lock.
  var holdsLock: bool
  // Whether the last `route` selection sent the router another message.
  var nestedRouted: bool
  // Last operation and its single-step deltas for invariant checking.
  var lastOp: Op
  var lastRoutees: int
  var lastDelivered: int
  var lastDeadLetters: int
  var lastDropped: int

  action init = all {
    routees' = 0,
    delivered' = 0,
    deadLetters' = 0,
    dropped' = 0,
    holdsLock' = false,
    nestedRouted' = false,
    lastOp' = OpInit,
    lastRoutees' = 0,
    lastDelivered' = 0,
    lastDeadLetters' = 0,
    lastDropped' = 0,
  }

  // A message is routed. When `reenter`, the selection sends the same router
  // one more message, which is selected (without sending again) and
  // delivered before the outer one.
  action route(reenter: bool): bool = all {
    holdsLock' = false,
    nestedRouted' = reenter,
    delivered' = delivered + (if (reenter) 2 else 1),
    deadLetters' = deadLetters,
    routees' = routees,
    dropped' = dropped,
    lastOp' = OpRoute,
    lastRoutees' = routees,
    lastDelivered' = if (reenter) 2 else 1,
    lastDeadLetters' = 0,
    lastDropped' = 0,
  }

  // Selection returns `NoRoutee`; `Router.send` forwards the unwrapped
  // message to `deadLetters` with the lock released.
  action routeNoRoutee: bool = all {
    holdsLock' = false,
    deadLetters' = deadLetters + 1,
    delivered' = delivered,
    routees' = routees,
    dropped' = dropped,
    nestedRouted' = nestedRouted,
    lastOp' = OpRouteNoRoutee,
    lastRoutees' = routees,
    lastDelivered' = 0,
    lastDeadLetters' = 1,
    lastDropped' = 0,
  }

  // A `Broadcast` envelope bypasses `logic.select` and delivers to all
  // current `routees` outside the lock. When `routees == 0`, nothing is
  // delivered and nothing is forwarded to `deadLetters`.
  action broadcast: bool = all {
    holdsLock' = false,
    delivered' = delivered + routees,
    deadLetters' = deadLetters,
    routees' = routees,
    dropped' = dropped,
    nestedRouted' = nestedRouted,
    lastOp' = OpBroadcast,
    lastRoutees' = routees,
    lastDelivered' = routees,
    lastDeadLetters' = 0,
    lastDropped' = 0,
  }

  // A user's routee is added; nothing of the user's is dropped.
  action addRoutee: bool = all {
    routees < MaxRoutees,
    routees' = routees + 1,
    delivered' = delivered,
    deadLetters' = deadLetters,
    dropped' = dropped,
    holdsLock' = holdsLock,
    nestedRouted' = nestedRouted,
    lastOp' = OpAddRoutee,
    lastRoutees' = routees,
    lastDelivered' = 0,
    lastDeadLetters' = 0,
    lastDropped' = 0,
  }

  // One user routee is removed from the router; the replaced router is
  // dropped outside the lock and releases that routee.
  action removeRoutee: bool = all {
    routees > 0,
    holdsLock' = false,
    dropped' = dropped + 1,
    routees' = routees - 1,
    delivered' = delivered,
    deadLetters' = deadLetters,
    nestedRouted' = nestedRouted,
    lastOp' = OpRemoveRoutee,
    lastRoutees' = routees,
    lastDelivered' = 0,
    lastDeadLetters' = 0,
    lastDropped' = 1,
  }

  // The routees are cleared, as a stopping router head clears them; the
  // router replaced held the last reference to each, so each one's drop runs.
  action clearRoutees: bool = all {
    routees > 0,
    holdsLock' = false,
    dropped' = dropped + routees,
    routees' = 0,
    delivered' = delivered,
    deadLetters' = deadLetters,
    nestedRouted' = nestedRouted,
    lastOp' = OpClearRoutees,
    lastRoutees' = routees,
    lastDelivered' = 0,
    lastDeadLetters' = 0,
    lastDropped' = routees,
  }

  // --- Broken actions for negative control tests (NOT connected to `step`) ---

  // #1365: routing logic executes while the router lock is still held.
  action routeUnderLockBug(reenter: bool): bool = all {
    holdsLock' = true,
    nestedRouted' = reenter,
    delivered' = delivered + (if (reenter) 2 else 1),
    deadLetters' = deadLetters,
    routees' = routees,
    dropped' = dropped,
    lastOp' = OpRoute,
    lastRoutees' = routees,
    lastDelivered' = if (reenter) 2 else 1,
    lastDeadLetters' = 0,
    lastDropped' = 0,
  }

  // #1365: replaced router is dropped while the router lock is still held.
  action clearRouteesUnderLockBug: bool = all {
    routees > 0,
    holdsLock' = true,
    dropped' = dropped + routees,
    routees' = 0,
    delivered' = delivered,
    deadLetters' = deadLetters,
    nestedRouted' = nestedRouted,
    lastOp' = OpClearRoutees,
    lastRoutees' = routees,
    lastDelivered' = 0,
    lastDeadLetters' = 0,
    lastDropped' = routees,
  }

  // Bug: `NoRoutee` silently drops the message instead of forwarding to `deadLetters`.
  action routeNoRouteeSilentlyDropsBug: bool = all {
    holdsLock' = false,
    deadLetters' = deadLetters,
    delivered' = delivered,
    routees' = routees,
    dropped' = dropped,
    nestedRouted' = nestedRouted,
    lastOp' = OpRouteNoRoutee,
    lastRoutees' = routees,
    lastDelivered' = 0,
    lastDeadLetters' = 0,
    lastDropped' = 0,
  }

  // Bug: `Broadcast` on an empty router erroneously forwards to `deadLetters`.
  action broadcastEmptySendsToDeadLettersBug: bool = all {
    routees == 0,
    holdsLock' = false,
    delivered' = delivered,
    deadLetters' = deadLetters + 1,
    routees' = routees,
    dropped' = dropped,
    nestedRouted' = nestedRouted,
    lastOp' = OpBroadcast,
    lastRoutees' = routees,
    lastDelivered' = 0,
    lastDeadLetters' = 1,
    lastDropped' = 0,
  }

  // Bug: `Broadcast` delivers to only one routee instead of all `routees`.
  action broadcastDeliversOnlyOneBug: bool = all {
    routees > 1,
    holdsLock' = false,
    delivered' = delivered + 1,
    deadLetters' = deadLetters,
    routees' = routees,
    dropped' = dropped,
    nestedRouted' = nestedRouted,
    lastOp' = OpBroadcast,
    lastRoutees' = routees,
    lastDelivered' = 1,
    lastDeadLetters' = 0,
    lastDropped' = 0,
  }

  // Bug: `removeRoutee` shrinks the pool without dropping the removed routee.
  action removeRouteeLeaksDropBug: bool = all {
    routees > 0,
    holdsLock' = false,
    dropped' = dropped,
    routees' = routees - 1,
    delivered' = delivered,
    deadLetters' = deadLetters,
    nestedRouted' = nestedRouted,
    lastOp' = OpRemoveRoutee,
    lastRoutees' = routees,
    lastDelivered' = 0,
    lastDeadLetters' = 0,
    lastDropped' = 0,
  }

  // Bug: `removeRoutee` drops the replaced router while holding the lock.
  action removeRouteeUnderLockBug: bool = all {
    routees > 0,
    holdsLock' = true,
    dropped' = dropped + 1,
    routees' = routees - 1,
    delivered' = delivered,
    deadLetters' = deadLetters,
    nestedRouted' = nestedRouted,
    lastOp' = OpRemoveRoutee,
    lastRoutees' = routees,
    lastDelivered' = 0,
    lastDeadLetters' = 0,
    lastDropped' = 1,
  }

  action step = {
    nondet reenter = Set(true, false).oneOf()
    any {
      route(reenter),
      routeNoRoutee,
      broadcast,
      addRoutee,
      removeRoutee,
      clearRoutees,
    }
  }

  // User code never runs while its caller holds the lock.
  val noUserCodeUnderTheLock = not(holdsLock)
  // Every message sent, from outside or from a selection, is delivered.
  val nestedSendIsDelivered = nestedRouted implies delivered >= 2
  // Routee count stays within bounds.
  val routeeCountBounded = routees >= 0 and routees <= MaxRoutees
  // `NoRoutee` forwards to `deadLetters` without delivering to a routee.
  val noRouteeForwardsToDeadLetters =
    lastOp == OpRouteNoRoutee implies (lastDeadLetters == 1 and lastDelivered == 0)
  // `Broadcast` delivers to every current routee and never to `deadLetters`.
  val broadcastDeliversToAllRouteesWithoutDeadLetters =
    lastOp == OpBroadcast implies (lastDelivered == lastRoutees and lastDeadLetters == 0)
  // `removeRoutee` shrinks the pool by one and drops that routee.
  val removeRouteeDropsOneAndShrinksPool =
    lastOp == OpRemoveRoutee implies (routees == lastRoutees - 1 and lastDropped == 1)
  // `clearRoutees` empties the pool and drops every removed routee.
  val clearRouteesDropsAll =
    lastOp == OpClearRoutees implies (routees == 0 and lastDropped == lastRoutees)

  val invariant = all {
    noUserCodeUnderTheLock,
    nestedSendIsDelivered,
    routeeCountBounded,
    noRouteeForwardsToDeadLetters,
    broadcastDeliversToAllRouteesWithoutDeadLetters,
    removeRouteeDropsOneAndShrinksPool,
    clearRouteesDropsAll,
  }

  // --- Positive witness tests ---

  run aSelectionThatSendsAgainDeliversBothTest =
    init
      .then(route(true))
      .expect(delivered == 2 and nestedRouted and not(holdsLock) and invariant)

  run clearingDropsEachRouteeTest =
    init
      .then(addRoutee)
      .then(addRoutee)
      .then(route(false))
      .then(clearRoutees)
      .expect(dropped == 2 and routees == 0 and delivered == 1 and not(holdsLock) and invariant)

  run noRouteeForwardsToDeadLettersTest =
    init
      .then(routeNoRoutee)
      .expect(deadLetters == 1 and delivered == 0 and not(holdsLock) and invariant)

  run broadcastDeliversToAllRouteesAndSkipsDeadLettersWhenEmptyTest =
    init
      .then(broadcast)
      .expect(delivered == 0 and deadLetters == 0 and not(holdsLock) and invariant)
      .then(addRoutee)
      .then(addRoutee)
      .then(broadcast)
      .expect(delivered == 2 and deadLetters == 0 and not(holdsLock) and invariant)

  run removeRouteeShrinksPoolAndDropsRemovedRouteeTest =
    init
      .then(addRoutee)
      .then(addRoutee)
      .then(removeRoutee)
      .expect(routees == 1 and dropped == 1 and not(holdsLock) and invariant)
      .then(broadcast)
      .expect(delivered == 1 and deadLetters == 0 and not(holdsLock) and invariant)

  // --- Negative control tests (#1365, NoRoutee, Broadcast, removeRoutee) ---

  run bugSelectUnderLockViolatesInvariantTest =
    init
      .then(routeUnderLockBug(false))
      .expect(holdsLock and not(noUserCodeUnderTheLock) and not(invariant))

  run bugClearRouteesUnderLockViolatesInvariantTest =
    init
      .then(addRoutee)
      .then(clearRouteesUnderLockBug)
      .expect(holdsLock and not(noUserCodeUnderTheLock) and not(invariant))

  run bugNoRouteeSilentDropViolatesInvariantTest =
    init
      .then(routeNoRouteeSilentlyDropsBug)
      .expect(deadLetters == 0 and not(noRouteeForwardsToDeadLetters) and not(invariant))

  run bugBroadcastEmptyToDeadLettersViolatesInvariantTest =
    init
      .then(broadcastEmptySendsToDeadLettersBug)
      .expect(deadLetters == 1 and not(broadcastDeliversToAllRouteesWithoutDeadLetters) and not(invariant))

  run bugBroadcastOnlyOneRouteeViolatesInvariantTest =
    init
      .then(addRoutee)
      .then(addRoutee)
      .then(broadcastDeliversOnlyOneBug)
      .expect(delivered == 1 and not(broadcastDeliversToAllRouteesWithoutDeadLetters) and not(invariant))

  run bugRemoveRouteeWithoutDropViolatesInvariantTest =
    init
      .then(addRoutee)
      .then(removeRouteeLeaksDropBug)
      .expect(routees == 0 and dropped == 0 and not(removeRouteeDropsOneAndShrinksPool) and not(invariant))

  run bugRemoveRouteeUnderLockViolatesInvariantTest =
    init
      .then(addRoutee)
      .then(removeRouteeUnderLockBug)
      .expect(holdsLock and not(noUserCodeUnderTheLock) and not(invariant))
}
