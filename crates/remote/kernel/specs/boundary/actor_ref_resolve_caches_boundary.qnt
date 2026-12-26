// SPDX-License-Identifier: Apache-2.0
// spec-kind: boundary
//
// What `ActorRefResolveCaches` promises to the serializers that resolve paths through it (#2803). Which
// actor a path leads to within one cache is in `../interface/remote_actor_ref_resolve_cache_contract.qnt`.
//
// Apache Pekko v2.0.0, remote/src/main/scala/org/apache/pekko/remote/serialization/ActorRefResolveCache.scala:
//   - 63-65: a `ThreadLocal` makes a cache for each thread that asks for one, so no two callers use the
//     same cache at the same time. The cache itself has no lock.
//   - 67-68: a thread gets the cache that it had before.
//
// Changed on purpose: `no_std` has no thread-locals, so the caches of a system are in a pool
// (docs/pekko-differences/2803-resolve-cache-per-caller.yaml). The first promise of Pekko stays. In place of
// the second one, a caller gets a new cache only when all the others are in use.
module actor_ref_resolve_caches_rules {
  // Which caches are in use, by how many callers, and the most callers there were at the same time.
  type Contract = { inUse: int -> bool, callers: int, most: int, made: int, isShared: bool }

  pure def fresh(caches: Set[int]): Contract =
    { inUse: caches.mapBy(_ => false), callers: 0, most: 0, made: 0, isShared: false }

  // A caller begins to use `cache`, which is made for it if `isNew`.
  pure def begins(c: Contract, cache: int, isNew: bool): Contract = {
    inUse: c.inUse.set(cache, true),
    callers: c.callers + 1,
    most: if (c.callers + 1 > c.most) c.callers + 1 else c.most,
    made: if (isNew) c.made + 1 else c.made,
    isShared: c.isShared or c.inUse.get(cache),
  }

  pure def ends(c: Contract, cache: int): Contract =
    { ...c, inUse: c.inUse.set(cache, false), callers: c.callers - 1 }

  // One caller at a time uses a cache, and there are never more caches than there were callers at once.
  pure def contractHolds(c: Contract): bool = not(c.isShared) and c.made <= c.most
}
