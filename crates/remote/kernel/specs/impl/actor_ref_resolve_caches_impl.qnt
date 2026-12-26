// SPDX-License-Identifier: Apache-2.0
// spec-kind: impl
//
// How a caller of `ActorRefResolveCaches::resolve` comes by a cache, and what becomes of it (#2803):
// crates/remote/kernel/src/kernel/serialization/actor_ref_resolve_caches.rs.
//
// Apache Pekko v2.0.0 has no such pool. Its caches are in a `ThreadLocal`
// (remote/src/main/scala/org/apache/pekko/remote/serialization/ActorRefResolveCache.scala:63-68), from which
// remote/src/main/scala/org/apache/pekko/remote/RemoteActorRefProvider.scala:573-582 takes the one of the
// calling thread.
//
// Changed on purpose: `no_std` has no thread-locals. A caller takes the cache that was put back last, or a
// new one when there is none, and puts it back afterwards
// (docs/pekko-differences/2803-resolve-cache-per-caller.yaml). A resolution can publish a log event in
// between (`internalResolveActorRef`, RemoteActorRefProvider.scala:588-615, logs as well), and a subscriber
// may resolve another path there. In Pekko that one would use the same cache again. Here it gets another.
//
// Each closed section of the pool's lock is one step: `begin` takes a cache or makes one, `finish` puts it
// back. `resolve` and `resolveInside` are resolutions that nobody interrupts, so they do both.
//
// A cache shows which one it is by the actor that it leads to for one path whose actor is replaced before
// every lookup: it goes on leading to the actor that it found first. `mark` numbers these actors.
//
// `quint verify` checks `actor_ref_resolve_caches_induction`, at the end of this file. It starts from every
// state that keeps the promises and takes one step, so it covers walks of any length. Three callers that
// overlap and one more resolution need four caches at most.
module actor_ref_resolve_caches_impl {
  import actor_ref_resolve_caches_rules as contract from "../boundary/actor_ref_resolve_caches_boundary"

  pure val CALLERS = Set("first", "second", "third")
  pure val CACHES = 1.to(4)
  pure val NO_CACHE = 0
  pure val NO_MARK = 0

  // `place` counts the idle caches from the one that was put back first; 0 is for a cache that is in use or
  // not made yet. `held` is the cache of a caller whose resolution has not ended.
  type Pool = { made: int, place: int -> int, held: str -> int, mark: int -> int, marks: int }

  var pool: Pool
  var seen: contract::Contract
  // The mark that the last lookup found.
  var resolved: int
  // The rule that the replayed walks of a negative control break; "none" otherwise.
  var mutant: str

  action initWith(broken: str): bool = all {
    pool' = {
      made: 0, place: CACHES.mapBy(_ => 0), held: CALLERS.mapBy(_ => NO_CACHE), mark: CACHES.mapBy(_ => NO_MARK),
      marks: 0,
    },
    seen' = contract::fresh(CACHES),
    resolved' = NO_MARK,
    mutant' = broken,
  }
  action init = initWith("none")
  action initTakesTheOldest = initWith("takesTheOldest")
  action initSharesTheCache = initWith("sharesTheCache")
  action initForgetsTheCache = initWith("forgetsTheCache")
  action initMakesOneForEachOverlap = initWith("makesOneForEachOverlap")

  pure def idleIn(p: Pool): int = CACHES.filter(cache => p.place.get(cache) > 0).size()
  pure def isResolving(p: Pool, caller: str): bool = p.held.get(caller) != NO_CACHE

  // The cache that the next caller gets.
  pure def nextOf(p: Pool, broken: str): int = {
    val makesOne = or {
      idleIn(p) == 0,
      broken == "makesOneForEachOverlap" and CALLERS.exists(caller => isResolving(p, caller)),
    }
    val wanted = if (broken == "takesTheOldest") 1 else idleIn(p)
    if (makesOne) p.made + 1
    else CACHES.fold(NO_CACHE, (found, cache) => if (p.place.get(cache) == wanted) cache else found)
  }

  pure def take(p: Pool, cache: int, broken: str): Pool = {
    val left = p.place.get(cache)
    {
      ...p,
      made: if (cache > p.made) cache else p.made,
      place:
        if (left == 0 or broken == "sharesTheCache") p.place
        else CACHES.mapBy(other =>
          if (other == cache) 0
          else if (p.place.get(other) > left) p.place.get(other) - 1
          else p.place.get(other)),
    }
  }

  pure def putBack(p: Pool, cache: int, broken: str): Pool =
    if (broken == "forgetsTheCache" or p.place.get(cache) > 0) p
    else { ...p, place: p.place.set(cache, idleIn(p) + 1) }

  // A lookup of the path whose actor has just been replaced.
  pure def look(p: Pool, cache: int): Pool =
    if (p.mark.get(cache) != NO_MARK) p
    else { ...p, mark: p.mark.set(cache, p.marks + 1), marks: p.marks + 1 }

  // The contract follows the unbroken pool only. In a broken one the code has to refuse the walk, and quint
  // would end the walk before.
  def sees(now: contract::Contract): contract::Contract = if (mutant == "none") now else seen

  // A caller takes a cache and looks up a path that leads to no actor. It is held in the log event.
  action begin(caller: str): bool = {
    val cache = nextOf(pool, mutant)
    val taken = take(pool, cache, mutant)
    all {
      not(isResolving(pool, caller)),
      CACHES.contains(cache),
      pool' = { ...taken, held: taken.held.set(caller, cache) },
      seen' = sees(contract::begins(seen, cache, cache > pool.made)),
      resolved' = resolved, mutant' = mutant,
    }
  }

  // The log event has been handled, so the resolution ends.
  action finish(caller: str): bool = {
    val cache = pool.held.get(caller)
    val back = putBack(pool, cache, mutant)
    all {
      isResolving(pool, caller),
      pool' = { ...back, held: back.held.set(caller, NO_CACHE) },
      seen' = sees(contract::ends(seen, cache)),
      resolved' = resolved, mutant' = mutant,
    }
  }

  action resolve: bool = {
    val cache = nextOf(pool, mutant)
    val looked = look(take(pool, cache, mutant), cache)
    val begun = contract::begins(seen, cache, cache > pool.made)
    all {
      CACHES.contains(cache),
      pool' = putBack(looked, cache, mutant),
      seen' = sees(contract::ends(begun, cache)),
      resolved' = looked.mark.get(cache),
      mutant' = mutant,
    }
  }

  // The same from within the log event in which `caller` is held, on its thread.
  action resolveInside(caller: str): bool = all { isResolving(pool, caller), resolve }

  action step = {
    nondet caller = CALLERS.oneOf()
    any { begin(caller), finish(caller), resolve, resolveInside(caller) }
  }

  invariant contractKept = contract::contractHolds(seen)

  // Every cache that was made is idle or has one caller.
  pure def losesNone(p: Pool): bool = CACHES.forall(cache => {
    val callers = CALLERS.filter(caller => p.held.get(caller) == cache).size()
    callers + (if (p.place.get(cache) > 0) 1 else 0) == (if (cache <= p.made) 1 else 0)
  })
  pure def isStacked(p: Pool): bool =
    1.to(4).forall(place => (place <= idleIn(p)) == CACHES.exists(cache => p.place.get(cache) == place))
  pure def isMarkedOnce(p: Pool): bool = and {
    1.to(4).forall(mark => (mark <= p.marks) == CACHES.exists(cache => p.mark.get(cache) == mark)),
    p.marks == CACHES.filter(cache => p.mark.get(cache) != NO_MARK).size(),
    CACHES.forall(cache => p.mark.get(cache) != NO_MARK implies cache <= p.made),
  }
  // What the contract says of a pool that keeps its promises. There are as many caches as there were callers
  // at once, not only at most as many.
  pure def contractOf(p: Pool): contract::Contract = {
    inUse: CACHES.mapBy(cache => CALLERS.exists(caller => p.held.get(caller) == cache)),
    callers: CALLERS.filter(caller => isResolving(p, caller)).size(),
    most: p.made, made: p.made, isShared: false,
  }
  val invariant = and {
    contractKept, losesNone(pool), isStacked(pool), isMarkedOnce(pool), seen == contractOf(pool),
  }

  // Any state that keeps the promises.
  action anyGoodState = {
    nondet made = 0.to(4).oneOf()
    nondet place = CACHES.setOfMaps(0.to(4)).oneOf()
    nondet held = CALLERS.setOfMaps(0.to(4)).oneOf()
    nondet mark = CACHES.setOfMaps(0.to(4)).oneOf()
    nondet marks = 0.to(4).oneOf()
    nondet found = 0.to(4).oneOf()
    val state = { made: made, place: place, held: held, mark: mark, marks: marks }
    all {
      losesNone(state), isStacked(state), isMarkedOnce(state),
      pool' = state, seen' = contractOf(state), resolved' = found, mutant' = "none",
    }
  }

  run aCacheIsUsedAgainTest =
    init.then(resolve).expect(resolved == 1).then(resolve).expect(resolved == 1 and pool.made == 1 and invariant)

  run anOverlapGetsACacheOfItsOwnTest =
    init.then(resolve).then(begin("first")).then(resolveInside("first")).expect(resolved == 2 and pool.made == 2)
      .then(resolve).expect(resolved == 2).then(finish("first")).then(resolve).expect(resolved == 1 and invariant)

  // The callers need not end in the order in which they began.
  run theLastOnePutBackIsTakenFirstTest =
    init.then(resolve).then(begin("first")).then(resolve).then(begin("second")).then(finish("first"))
      .then(finish("second")).then(resolve).expect(resolved == 2)
      .then(begin("third")).then(resolve).expect(resolved == 1 and pool.made == 2 and invariant)

  run fourCallersNeedFourCachesTest =
    init.then(begin("first")).then(begin("second")).then(begin("third")).then(resolveInside("second"))
      .expect(pool.made == 4 and invariant)
      .then(finish("second")).then(finish("third")).then(finish("first")).then(resolve)
      .expect(resolved == 2 and pool.made == 4 and idleIn(pool) == 4 and invariant)

  // What the contract would say of two broken pools.
  run bugSharedCacheBreaksTheContractTest = {
    val once = contract::begins(contract::fresh(CACHES), 1, true)
    init.expect(contract::contractHolds(once) and not(contract::contractHolds(contract::begins(once, 1, false))))
  }

  run bugForgottenCacheBreaksTheContractTest = {
    val once = contract::ends(contract::begins(contract::fresh(CACHES), 1, true), 1)
    init.expect(contract::contractHolds(once) and not(contract::contractHolds(contract::begins(once, 2, true))))
  }
}

module actor_ref_resolve_caches_induction {
  import actor_ref_resolve_caches_impl as caches

  action init = caches::anyGoodState
  action step = caches::step
  val invariant = caches::contractKept and caches::invariant
}
