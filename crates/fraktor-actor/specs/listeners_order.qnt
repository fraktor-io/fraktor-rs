// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
//
// listeners_order: the order in which a broadcaster walks its listeners
// (Issue #1510, Pekko v2.0.0 routing/Listeners.scala:40-60).
//
// Pekko keeps the listeners in a `TreeSet[ActorRef]`. `Listen` adds a
// listener, `Deafen` removes it, and both `WithListeners` and `gossip` walk
// the set in the order of `ActorRef.compareTo` (actor/ActorRef.scala:127-131),
// whatever the order the listeners registered in. A listener that is already
// in the set is not added twice.
//
// Each listener is named by its rank under `ActorRef.compareTo`: listener `a`
// orders before listener `b` exactly when `a < b`.
//
// The walk is kept as the set of listeners it visits (`members`) and the
// pairs it visits in order (`before` holds `(x, y)` when the walk visits `x`
// before `y`). A walk that visits each listener once is a strict total order
// on its listeners, and that order is exactly the set of such pairs, so the
// two variables say the same as the list of the walk. The invariant that
// every pair runs up the rank says that the whole walk is in rank order,
// which is what a check of the list in order says. The relation is kept
// instead of the list because Apalache checks sets of pairs much faster than
// the `select` and `concat` of lists (#1554: 8 steps in 24 seconds against
// more than 600 for the list).
//
// Broken shape before #1510: `Subscribers` appended a new listener to the end
// of a `Vec`, so the walk followed the registration order.
module listeners_order {
  pure val LISTENERS = Set(0, 1, 2, 3, 4)

  var members: Set[int]
  var before: Set[(int, int)]
  var lastAction: str

  action init = all {
    members' = Set(),
    before' = Set(),
    lastAction' = "init",
  }

  // `Listen(a)`: the TreeSet keeps `a` at its place in the order.
  action listen(a: int): bool = all {
    members' = members.union(Set(a)),
    before' = if (members.contains(a)) before
      else before.union(members.filter(x => x < a).map(x => (x, a))).union(members.filter(x => x > a).map(x => (a, x))),
    lastAction' = "listen",
  }

  // `Deafen(a)`: the TreeSet drops `a`, if present.
  action deafen(a: int): bool = all {
    members' = members.exclude(Set(a)),
    before' = before.filter(p => p._1 != a and p._2 != a),
    lastAction' = "deafen",
  }

  // The broken shape: a new listener goes to the end of the walk.
  action bugListen(a: int): bool = all {
    members' = members.union(Set(a)),
    before' = if (members.contains(a)) before else before.union(members.map(x => (x, a))),
    lastAction' = "bugListen",
  }

  action step = {
    nondet a = LISTENERS.oneOf()
    any { listen(a), deafen(a) }
  }

  action stepBugRegistrationOrder = {
    nondet a = LISTENERS.oneOf()
    any { bugListen(a), deafen(a) }
  }

  // The walk follows `ActorRef.compareTo`.
  val walkFollowsTheOrder = before.forall(p => p._1 < p._2)

  val invariant = walkFollowsTheOrder

  // Reachability witnesses.
  val sawListen = lastAction == "listen"
  val sawDeafen = lastAction == "deafen"
  val sawThreeListeners = members.size() >= 3

  // Positive scenario: listeners that register against the order are walked
  // in the order, and a second `Listen` adds nothing.
  run listenersAreWalkedInTheOrderTest =
    init
      .then(listen(3))
      .then(listen(0))
      .then(listen(4))
      .then(listen(1))
      .then(listen(0))
      .expect(members == Set(0, 1, 3, 4) and before == Set((0, 1), (0, 3), (0, 4), (1, 3), (1, 4), (3, 4)) and invariant)
      .then(deafen(3))
      .expect(members == Set(0, 1, 4) and before == Set((0, 1), (0, 4), (1, 4)) and invariant)
      .then(listen(2))
      .expect(members == Set(0, 1, 2, 4) and before == Set((0, 1), (0, 2), (0, 4), (1, 2), (1, 4), (2, 4)) and invariant)

  // Negative control: appending walks the listeners in registration order.
  run bugRegistrationOrderBreaksTheOrderTest =
    init
      .then(bugListen(3))
      .then(bugListen(0))
      .expect(before == Set((3, 0)) and not(invariant))

  // Registering in the order hides the broken shape.
  run bugRegistrationOrderInOrderIsUnseenTest =
    init
      .then(bugListen(0))
      .then(bugListen(1))
      .expect(before == Set((0, 1)) and invariant)
}
