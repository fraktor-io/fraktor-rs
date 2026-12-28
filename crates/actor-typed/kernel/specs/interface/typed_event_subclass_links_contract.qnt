// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
//
// Declared subclass links of the typed event stream (#431), from Pekko v2.0.0:
// - event/EventStream.scala:46 (`isSubclass = y.isAssignableFrom(x)`) and
//   event/EventBus.scala:133 (`SubchannelClassification`): a subscriber of a
//   class receives every event whose class is that class or a subclass of it.
// - actor-typed eventstream/EventStream.scala:58-69 (`Subscribe[E]` subscribes
//   to `classTag[E].runtimeClass`).
// Rust has no run-time class hierarchy, so the port declares each link
// (`EventStream::declare_subclass`) and keeps the declared links closed under
// transitivity. A route `(from, to)` means a published `from` reaches the
// subscribers of `to`. Each declaration returns the routes it adds with their
// recipe: a new route continues an existing route into `child` (`below`), the
// declared link, and an existing route out of `parent` (`above`).
//
// `declare` and `doesReach` model `SubclassLinks::declare` and `SubclassLinks::reaches`
// (crates/actor/typed-domain/src/eventstream/subclass_links.rs).
// The fixture's mutants skip the routes above `parent`, skip the routes below
// `child`, keep routes from a class to itself, or drop the equal-class case of
// `doesReach`; each breaks `invariant`.
// Lean 4 correspondence: `tools/lean/product/EventSubclassLinks/`.
module typed_event_subclass_links {
  type Added = { from: int, to: int, below: bool, above: bool }

  pure val Classes: Set[int] = Set(0, 1, 2, 3)

  var direct: Set[(int, int)]
  var routes: Set[(int, int)]
  var reachable: Set[(int, int)]
  var lastChild: int
  var lastParent: int
  var lastAdded: Set[Added]

  // Whether an event of class `x` reaches the subscribers of `y`:
  // the classes are the same, or a route leads from one to the other.
  pure def doesReach(rs: Set[(int, int)], x: int, y: int): bool =
    x == y or (x, y).in(rs)

  // Every pair `(from, to)` of classes where `from` reaches `to`.
  pure def reachablePairs(rs: Set[(int, int)]): Set[(int, int)] =
    tuples(Classes, Classes).filter(p => doesReach(rs, p._1, p._2))

  // Whether `x` is `child` or has a route into it.
  pure def intoChild(rs: Set[(int, int)], x: int, child: int): bool = x == child or (x, child).in(rs)

  // Whether `y` is `parent` or `parent` has a route to it.
  pure def fromParent(rs: Set[(int, int)], parent: int, y: int): bool = y == parent or (parent, y).in(rs)

  // The routes `declare(child, parent)` adds to `rs`, as `SubclassLinks::declare` computes them:
  // from a class into `child` to a class out of `parent`, other than a class to itself and a route
  // that exists. A route continues below when it does not start at `child`, and above when it does
  // not end at `parent`.
  pure def added(rs: Set[(int, int)], child: int, parent: int): Set[Added] =
    if (child == parent) Set()
    else
      tuples(Classes, Classes)
        .filter(p => intoChild(rs, p._1, child) and fromParent(rs, parent, p._2))
        .filter(p => p._1 != p._2 and not((p._1, p._2).in(rs)))
        .map(p => { from: p._1, to: p._2, below: p._1 != child, above: p._2 != parent })

  action init = all {
    direct' = Set(),
    routes' = Set(),
    reachable' = reachablePairs(Set()),
    lastChild' = -1,
    lastParent' = -1,
    lastAdded' = Set(),
  }

  action declare(child: int, parent: int): bool = {
    val adds = added(routes, child, parent)
    val nextRoutes = routes.union(adds.map(a => (a.from, a.to)))
    all {
      direct' = direct.union(Set((child, parent))),
      routes' = nextRoutes,
      reachable' = reachablePairs(nextRoutes),
      lastChild' = child,
      lastParent' = parent,
      lastAdded' = adds,
    }
  }

  action step = {
    nondet child = Classes.oneOf()
    nondet parent = Classes.oneOf()
    declare(child, parent)
  }

  // No class routes to itself: an event reaches its own class's subscribers directly.
  val noSelfRoute: bool = routes.forall(r => r._1 != r._2)

  // Every declared link between two classes is a route.
  val directRouted: bool = direct.forall(d => d._1 == d._2 or d.in(routes))

  // Routes are closed under transitivity.
  val transitive: bool =
    routes.forall(r1 => routes.forall(r2 => (r1._2 == r2._1 and r1._1 != r2._2) implies (r1._1, r2._2).in(routes)))

  // Every route follows declared links: its first link is declared, and the rest is a route.
  val witnessed: bool =
    routes.forall(r => direct.exists(d => d._1 == r._1 and (d._2 == r._2 or (d._2, r._2).in(routes))))

  // A recipe only uses routes that existed before the declaration, and its ends match them.
  val recipesValid: bool =
    lastAdded.forall(a => all {
      (a.below implies a.from != lastChild),
      (not(a.below) implies a.from == lastChild),
      (a.above implies a.to != lastParent),
      (not(a.above) implies a.to == lastParent),
    })

  // Every class reaches itself, and otherwise reaches `to` iff `(from, to)` is a route.
  val reachesMatchesRoutes: bool =
    tuples(Classes, Classes).forall(p => p.in(reachable) == (p._1 == p._2 or p.in(routes)))

  val invariant: bool = all { noSelfRoute, directRouted, transitive, witnessed, recipesValid, reachesMatchesRoutes }

  run declareChainTest =
    init
      .then(declare(2, 1))
      .expect(invariant and routes == Set((2, 1)))
      .then(declare(1, 0))
      .expect(invariant and routes == Set((2, 1), (1, 0), (2, 0)))

  run declareBelowFirstTest =
    init
      .then(declare(1, 0))
      .then(declare(3, 2))
      .then(declare(2, 1))
      .expect(invariant and routes == Set((1, 0), (3, 2), (2, 1), (2, 0), (3, 1), (3, 0)))

  run declareRepeatedAndSelfTest =
    init
      .then(declare(1, 0))
      .then(declare(1, 0))
      .expect(invariant and lastAdded == Set())
      .then(declare(2, 2))
      .expect(invariant and lastAdded == Set())

  run declareCycleTest =
    init
      .then(declare(0, 1))
      .then(declare(1, 0))
      .then(declare(1, 2))
      .expect(invariant and routes == Set((0, 1), (1, 0), (1, 2), (0, 2)))

  run reachesSelfAndRoutedTest =
    init
      .expect(invariant and Classes.forall(c => (c, c).in(reachable)) and not((1, 0).in(reachable)))
      .then(declare(1, 0))
      .expect(invariant and (0, 0).in(reachable) and (1, 1).in(reachable) and (1, 0).in(reachable) and not((0, 1).in(reachable)))
      .then(declare(2, 1))
      .expect(invariant and (2, 2).in(reachable) and (2, 0).in(reachable) and not((0, 2).in(reachable)))
}
