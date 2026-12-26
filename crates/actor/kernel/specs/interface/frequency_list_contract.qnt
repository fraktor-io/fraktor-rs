// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// Pekko v2.0.0 FrequencyList.scala:53-61,85-109,131-270 and FrequencyListSpec.scala:25-255.
// Each call is one step. The clock advances only on tick, with times in seconds.
// Bucket order records the traversal order, including after a drop in LFU age.
module frequency_list_model {
  type Bucket = { priority: int, keys: List[int] }
  type Entry = { accesses: int, baseline: int, time: int, touched: int }
  type State = {
    aging: bool,
    trackRecency: bool,
    buckets: List[Bucket],
    entries: int -> Entry,
    oldestFirst: List[int],
    newestFirst: List[int],
    age: int,
    time: int,
    touches: int,
    removed: List[int],
    lastLfuPriority: int,
    unsupported: bool,
  }

  pure val Keys = Set(1, 2, 3, 4)
  pure val Missing: Entry = { accesses: 0, baseline: 0, time: 0, touched: 0 }

  var s: State

  pure def empty(aging: bool, trackRecency: bool): State = {
    {
      aging: aging, trackRecency: trackRecency, buckets: List(),
      entries: Keys.mapBy(_ => Missing), oldestFirst: List(), newestFirst: List(),
      age: 0, time: 0, touches: 0, removed: List(), lastLfuPriority: 0, unsupported: false,
    }
  }

  pure def reverse(xs: List[int]): List[int] =
    xs.foldl(List(), (acc, k) => List(k).concat(acc))

  pure def asSet(xs: List[int]): Set[int] = xs.foldl(Set(), (acc, k) => acc.union(Set(k)))

  pure def frequencyOrder(buckets: List[Bucket]): List[int] =
    buckets.foldl(List(), (acc, b) => acc.concat(b.keys))

  pure def bucketOf(buckets: List[Bucket], key: int): int =
    buckets.indices().fold(-1, (found, i) => if (asSet(buckets[i].keys).contains(key)) i else found)

  pure def withoutKeys(buckets: List[Bucket], selected: Set[int]): List[Bucket] =
    buckets.foldl(List(), (acc, b) => {
      val kept = b.keys.select(k => not(selected.contains(k)))
      if (kept.length() == 0) acc else acc.append({ ...b, keys: kept })
    })

  pure def insertKey(buckets: List[Bucket], from: int, priority: int, key: int): List[Bucket] = {
    val suffix = buckets.slice(from, buckets.length())
    val index = suffix.foldl((from, true), (cursor, b) =>
      if (cursor._2 and b.priority < priority) (cursor._1 + 1, true) else (cursor._1, false))._1
    val matching = if (index < buckets.length()) buckets[index].priority == priority else false
    if (matching)
      buckets.replaceAt(index, { ...buckets[index], keys: buckets[index].keys.append(key) })
    else
      buckets.slice(0, index).append({ priority: priority, keys: List(key) }).concat(buckets.slice(index, buckets.length()))
  }

  pure def putKey(state: State, key: int): State = {
    val entry = state.entries.get(key)
    val baseline = if (state.aging) state.age else 0
    val updated = { accesses: entry.accesses + 1, baseline: baseline, time: state.time, touched: state.touches + 1 }
    val old = bucketOf(state.buckets, key)
    val buckets = insertKey(state.buckets, old + 1, updated.accesses + baseline, key)
    val moved = if (old >= 0) {
      val previous = buckets[old]
      val kept = previous.keys.select(k => k != key)
      buckets.replaceAt(old, { ...previous, keys: kept }).select(b => b.keys.length() > 0)
    } else buckets
    {
      ...state,
      buckets: moved,
      entries: state.entries.put(key, updated),
      oldestFirst: if (state.trackRecency) state.oldestFirst.select(k => k != key).append(key) else List(),
      newestFirst: if (state.trackRecency) List(key).concat(state.newestFirst.select(k => k != key)) else List(),
      touches: updated.touched,
      removed: List(), lastLfuPriority: 0, unsupported: false,
    }
  }

  pure def deleteKeys(state: State, selected: Set[int]): State = {
    {
      ...state,
      buckets: withoutKeys(state.buckets, selected),
      entries: selected.fold(state.entries, (entries, key) => entries.put(key, Missing)),
      oldestFirst: state.oldestFirst.select(k => not(selected.contains(k))),
      newestFirst: state.newestFirst.select(k => not(selected.contains(k))),
    }
  }

  pure def counted(order: List[int], count: int, skip: int): List[int] = {
    val eligible = order.select(k => k != skip)
    eligible.slice(0, if (count < eligible.length()) count else eligible.length())
  }

  pure def windowVictims(order: List[int], entries: int -> Entry, cutoff: int, recent: bool): List[int] =
    order.foldl((List(), true), (acc, key) => {
      val time = entries.get(key).time
      val withinWindow = if (recent) time > cutoff else time < cutoff
      if (acc._2 and withinWindow) (acc._1.append(key), true) else (acc._1, false)
    })._1

  pure def evict(state: State, selected: List[int], lfu: bool): State = {
    val priority = if (lfu and selected.length() > 0) {
      val entry = state.entries.get(selected[selected.length() - 1])
      entry.accesses + entry.baseline
    } else 0
    val remaining = deleteKeys(state, asSet(selected))
    val nextAge = if (state.aging and priority > 0) priority else state.age
    { ...remaining, age: nextAge, removed: selected, lastLfuPriority: priority, unsupported: false }
  }

  pure def evictByRecency(state: State, selected: List[int]): State =
    if (state.trackRecency) evict(state, selected, false)
    else { ...state, removed: List(), lastLfuPriority: 0, unsupported: true }

  action start(aging: bool, trackRecency: bool): bool = s' = empty(aging, trackRecency)

  action init: bool = {
    nondet aging = Set(false, true).oneOf()
    nondet trackRecency = Set(false, true).oneOf()
    start(aging, trackRecency)
  }

  action update(key: int): bool = s' = putKey(s, key)
  action remove(key: int): bool =
    s' = { ...deleteKeys(s, Set(key)), removed: List(), lastLfuPriority: 0, unsupported: false }
  action tick: bool = s' = { ...s, time: s.time + 1, removed: List(), lastLfuPriority: 0, unsupported: false }
  action least(count: int, skip: int): bool =
    s' = evict(s, counted(frequencyOrder(s.buckets), count, skip), true)
  action most(count: int, skip: int): bool =
    s' = evict(s, counted(reverse(frequencyOrder(s.buckets)), count, skip), false)
  action oldest(count: int): bool = s' = evictByRecency(s, counted(s.oldestFirst, count, 0))
  action newest(count: int): bool = s' = evictByRecency(s, counted(s.newestFirst, count, 0))
  action outside(window: int): bool =
    s' = evictByRecency(s, windowVictims(s.oldestFirst, s.entries, s.time - window, false))
  action within(window: int): bool =
    s' = evictByRecency(s, windowVictims(s.newestFirst, s.entries, s.time - window, true))

  pure def inTouchOrder(order: List[int], entries: int -> Entry): bool =
    order.indices().filter(i => i > 0).forall(i => {
      val left = entries.get(order[i - 1])
      val right = entries.get(order[i])
      left.touched < right.touched and left.time <= right.time
    })

  val orderedByFrequency = frequencyOrder(s.buckets)
  val present = Keys.filter(k => s.entries.get(k).accesses > 0)
  val promotionTaken = s.entries.get(1).accesses > 1
  val agedEvictionTaken = s.aging and s.lastLfuPriority > 0
  val recencyTaken = s.oldestFirst.length() > 1
  val unsupportedTaken = s.unsupported

  val bucketMembership =
    asSet(orderedByFrequency) == present and orderedByFrequency.length() == present.size()

  val bucketPlacement = s.buckets.indices().forall(i => {
    val bucket = s.buckets[i]
    all {
      bucket.keys.length() > 0,
      inTouchOrder(bucket.keys, s.entries),
      bucket.keys.indices().forall(j => {
        val entry = s.entries.get(bucket.keys[j])
        bucket.priority == entry.accesses + entry.baseline
      }),
    }
  })

  val plainFrequencyOrder = s.aging or s.buckets.indices().filter(i => i > 0).forall(i =>
    s.buckets[i - 1].priority < s.buckets[i].priority)

  val recencyLinksAgree = if (s.trackRecency) {
    all {
      asSet(s.oldestFirst) == present,
      s.oldestFirst.length() == orderedByFrequency.length(),
      s.newestFirst == reverse(s.oldestFirst),
      inTouchOrder(s.oldestFirst, s.entries),
    }
  } else s.oldestFirst == List() and s.newestFirst == List()

  val ageFollowsLfu =
    if (s.aging) s.lastLfuPriority == 0 or s.age == s.lastLfuPriority else s.age == 0

  val evictionRemovesKeys = asSet(s.removed).intersect(present) == Set()

  val invariant = all {
    bucketMembership, bucketPlacement, plainFrequencyOrder, recencyLinksAgree, ageFollowsLfu, evictionRemovesKeys,
  }
}

module frequency_list {
  import frequency_list_model.*

  action step: bool = {
    nondet key = Keys.oneOf()
    nondet skip = Keys.union(Set(0)).oneOf()
    nondet count = Set(0, 1, 3).oneOf()
    nondet window = Set(0, 1, 3).oneOf()
    any {
      update(key), remove(key), tick,
      least(count, skip), most(count, skip), oldest(count), newest(count), outside(window), within(window),
    }
  }

  run movesBetweenBucketsTest = start(false, false)
    .then(least(1, 0))
    .then(most(1, 0))
    .then(remove(4))
    .then(update(1))
    .then(update(2))
    .then(update(3))
    .then(update(2))
    .expect(orderedByFrequency == List(1, 3, 2) and invariant)
    .then(update(3))
    .then(update(3))
    .then(update(4))
    .then(least(0, 0))
    .expect(s.removed == List() and orderedByFrequency == List(1, 4, 2, 3))
    .then(least(2, 1))
    .expect(s.removed == List(4, 2) and orderedByFrequency == List(1, 3) and invariant)
    .then(update(2))
    .then(most(2, 3))
    .expect(s.removed == List(2, 1) and orderedByFrequency == List(3) and invariant)
    .then(least(8, 3))
    .expect(s.removed == List() and orderedByFrequency == List(3))
    .then(most(8, 0))
    .expect(s.removed == List(3) and orderedByFrequency == List() and invariant)

  run updatesBothRecencyDirectionsTest = start(false, true)
    .then(tick)
    .then(update(1))
    .then(update(2))
    .then(update(3))
    .then(update(1))
    .expect(s.oldestFirst == List(2, 3, 1) and s.newestFirst == List(1, 3, 2) and invariant)
    .then(oldest(0))
    .then(oldest(1))
    .expect(s.removed == List(2) and orderedByFrequency == List(3, 1) and invariant)
    .then(update(4))
    .then(newest(1))
    .expect(s.removed == List(4) and orderedByFrequency == List(3, 1) and invariant)
    .then(least(1, 0))
    .expect(s.removed == List(3) and s.oldestFirst == List(1) and invariant)
    .then(remove(1))
    .expect(s.oldestFirst == List() and orderedByFrequency == List() and invariant)

  run recencyWindowsExcludeTheCutoffTest = start(false, true)
    .then(update(4))
    .then(within(0))
    .expect(s.removed == List() and invariant)
    .then(outside(1))
    .expect(s.removed == List() and invariant)
    .then(within(1))
    .expect(s.removed == List(4) and invariant)
    .then(tick)
    .then(update(1))
    .then(update(2))
    .then(tick)
    .then(update(3))
    .then(tick)
    .then(update(4))
    .then(outside(2))
    .expect(s.removed == List() and invariant)
    .then(within(2))
    .expect(s.removed == List(4, 3) and s.oldestFirst == List(1, 2) and invariant)
    .then(update(3))
    .then(within(0))
    .expect(s.removed == List() and invariant)
    .then(outside(0))
    .expect(s.removed == List(1, 2) and s.newestFirst == List(3) and invariant)
    .then(outside(10))
    .expect(s.removed == List() and invariant)
    .then(within(10))
    .expect(s.removed == List(3) and orderedByFrequency == List() and invariant)

  run agingPromotesNewKeysPastOlderEntriesTest = start(true, true)
    .then(tick)
    .then(update(1))
    .then(update(1))
    .then(update(1))
    .then(update(2))
    .then(update(2))
    .then(least(1, 0))
    .expect(s.removed == List(2) and agedEvictionTaken and s.age == 2 and invariant)
    .then(update(3))
    .expect(orderedByFrequency == List(1, 3) and invariant)
    .then(update(2))
    .then(update(3))
    .then(least(2, 0))
    .expect(s.removed == List(1, 2) and s.age == 3 and invariant)
    .then(update(4))
    .then(least(1, 0))
    .expect(s.removed == List(3) and s.oldestFirst == List(4) and s.age == 4 and invariant)

  run agingCanFallAfterSkippingTest = start(true, false)
    .then(update(1))
    .then(update(2))
    .then(update(2))
    .then(update(2))
    .then(update(3))
    .then(update(3))
    .then(update(3))
    .then(update(3))
    .then(least(1, 1))
    .expect(s.removed == List(2) and s.age == 3 and invariant)
    .then(update(4))
    .then(least(1, 0))
    .expect(s.removed == List(1) and s.age == 1 and invariant)
    .then(update(4))
    .expect(s.buckets == List({ priority: 4, keys: List(3) }, { priority: 3, keys: List(4) }) and invariant)
    .then(least(1, 0))
    .expect(s.removed == List(3) and s.age == 4 and invariant)
    .then(least(1, 0))
    .expect(s.removed == List(4) and s.age == 3 and invariant)

  run disabledRecencyRejectsRemovalTest = start(false, false)
    .then(update(1))
    .then(oldest(0))
    .expect(unsupportedTaken and orderedByFrequency == List(1) and invariant)
    .then(newest(1))
    .expect(unsupportedTaken and orderedByFrequency == List(1) and invariant)
    .then(outside(1))
    .expect(unsupportedTaken and orderedByFrequency == List(1) and invariant)
    .then(within(1))
    .expect(unsupportedTaken and orderedByFrequency == List(1) and invariant)
}

module frequency_list_verify {
  import frequency_list_model.*

  // Explore both keys and every mode for update and single LFU eviction.
  // The main module exercises bulk, skip, and clock operations in simulation and named runs.
  action step: bool = {
    nondet key = Set(0, 1, 2).oneOf()
    s' = if (key == 0) evict(s, counted(frequencyOrder(s.buckets), 1, 0), true) else putKey(s, key)
  }
}
