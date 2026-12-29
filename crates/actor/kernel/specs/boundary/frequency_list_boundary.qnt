// SPDX-License-Identifier: Apache-2.0
// spec-kind: boundary
// spec-version: 0.2.0
//
// What `FrequencyList` promises to the eviction policies inside the crates: it orders values from the
// least to the most frequently updated, and gives them back from either end.
//
// Values with the same priority share a bucket and keep the order of their updates. Without aging, the
// priority of a value is the number of its updates. With aging, it is that number plus the age of the
// list at its last update, and the age is the priority of the value that a removal of the least
// frequent ones took last. A new value therefore overtakes old ones that are not updated any more. The
// age can fall, so the buckets are not always in the order of their priorities. With a clock, the list
// also orders the values by their last update, and removes them by that order or by a time window. A
// value stamped exactly `now - window` stays. Without a clock such a removal is refused.
//
// `FrequencyList` is `private[pekko]` in Pekko and `pub(crate)` in the kernel, so the replay runs inside
// the crate: crates/actor/kernel/src/kernel/collections/frequency_list/frequency_list_mbt_test.rs.
//
// | spec | Rust |
// |---|---|
// | `initWith` | `empty` without a clock, `new` with one |
// | `tick` | the clock of the list advances one second |
// | `update`, `remove` | `update`, `remove` |
// | `least` | `remove_least_frequent`, `remove_least_frequent_skipping` |
// | `most` | `remove_most_frequent`, `remove_most_frequent_skipping` |
// | `oldest`, `newest` | `remove_overall_least_recent`, `remove_overall_most_recent` |
// | `outside`, `within` | `remove_overall_least_recent_outside`, `remove_overall_most_recent_within` |
// | `state.buckets` | `least_to_most_frequent`, `most_to_least_frequent`, `len`, `is_empty`, `contains` |
// | `state.oldestFirst`, `state.newestFirst` | `overall_least_to_most_recent`, `overall_most_to_least_recent` |
// | `state.removed`, `state.unsupported` | what the last call returned |
//
// `step` updates two keys and evicts one value, which is what `quint verify` can explore in its time.
// `everyStep` adds the removals by count, by recency and by time, for the simulator:
// `quint run --step everyStep --invariant invariant`.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: actor/src/main/scala/org/apache/pekko/util/FrequencyList.scala:64-271
// spec: actor-tests/src/test/scala/org/apache/pekko/util/FrequencyListSpec.scala:25-258
// Differences: none.
module frequency_list_rules {
  // fraktor-added: the keys of one priority, from the least recent update on.
  type Bucket = { priority: int, keys: List[int] }

  // fraktor-added: the updates of a key, the age at the last one, and when it was. A key without updates is not held.
  type Entry = { accesses: int, baseline: int, time: int, touched: int }

  // fraktor-added: the buckets, the two directions of the overall order, the age, and what the last operation did.
  type Contract = {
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

  // fraktor-added: a list of keys in the opposite order.
  pure def reverse(xs: List[int]): List[int] =
    xs.foldl(List(), (acc, k) => List(k).concat(acc))

  // fraktor-added: the set of the keys of a list.
  pure def asSet(xs: List[int]): Set[int] = xs.foldl(Set(), (acc, k) => acc.union(Set(k)))

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/util/FrequencyList.scala:268
  pure def frequencyOrder(buckets: List[Bucket]): List[int] =
    buckets.foldl(List(), (acc, b) => acc.concat(b.keys))

  // fraktor-added: the keys that the list holds.
  pure def present(c: Contract): Set[int] = c.entries.keys().filter(k => c.entries.get(k).accesses > 0)

  // fraktor-added: each key was updated after the one before it.
  pure def inTouchOrder(order: List[int], entries: int -> Entry): bool =
    order.indices().filter(i => i > 0).forall(i => {
      val left = entries.get(order[i - 1])
      val right = entries.get(order[i])
      left.touched < right.touched and left.time <= right.time
    })

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/util/FrequencyList.scala:79-83
  pure def bucketsHoldEachKeyOnce(c: Contract): bool = {
    val order = frequencyOrder(c.buckets)
    asSet(order) == present(c) and order.length() == present(c).size()
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/util/FrequencyList.scala:223-253
  pure def aBucketHoldsItsPriority(c: Contract): bool = c.buckets.indices().forall(i => {
    val bucket = c.buckets[i]
    all {
      bucket.keys.length() > 0,
      inTouchOrder(bucket.keys, c.entries),
      bucket.keys.indices().forall(j => {
        val entry = c.entries.get(bucket.keys[j])
        bucket.priority == entry.accesses + entry.baseline
      }),
    }
  })

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/util/FrequencyList.scala:235-242
  pure def bucketsAscendWithoutAging(c: Contract): bool = c.aging or c.buckets.indices().filter(i => i > 0).forall(i =>
    c.buckets[i - 1].priority < c.buckets[i].priority)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/util/FrequencyList.scala:73-77
  pure def bothRecencyDirectionsAgree(c: Contract): bool = if (c.trackRecency) {
    all {
      asSet(c.oldestFirst) == present(c),
      c.oldestFirst.length() == frequencyOrder(c.buckets).length(),
      c.newestFirst == reverse(c.oldestFirst),
      inTouchOrder(c.oldestFirst, c.entries),
    }
  } else c.oldestFirst == List() and c.newestFirst == List()

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/util/FrequencyList.scala:263-266
  pure def ageFollowsTheLastEviction(c: Contract): bool =
    if (c.aging) c.lastLfuPriority == 0 or c.age == c.lastLfuPriority else c.age == 0

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/util/FrequencyList.scala:255-261
  pure def aRemovedValueIsGone(c: Contract): bool = asSet(c.removed).intersect(present(c)) == Set()

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/util/FrequencyList.scala:64-271
  pure def contractHolds(c: Contract): bool = and {
    bucketsHoldEachKeyOnce(c),
    aBucketHoldsItsPriority(c),
    bucketsAscendWithoutAging(c),
    bothRecencyDirectionsAgree(c),
    ageFollowsTheLastEviction(c),
    aRemovedValueIsGone(c),
  }
}

module frequency_list_boundary {
  import frequency_list_rules.*

  // fraktor-added: bound of the values in a walk.
  pure val KEYS = Set(1, 2, 3, 4)

  // fraktor-added: the entry of a key that the list does not hold.
  pure val MISSING: Entry = { accesses: 0, baseline: 0, time: 0, touched: 0 }

  // fraktor-added: the state of the contract.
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

  // fraktor-added: the step that a replay plays, with its arguments. A `skip` of 0 skips nothing.
  type Action =
    | Init({ aging: bool, trackRecency: bool })
    | Tick
    | Update({ key: int })
    | Remove({ key: int })
    | Least({ count: int, skip: int })
    | Most({ count: int, skip: int })
    | Oldest({ count: int })
    | Newest({ count: int })
    | Outside({ window: int })
    | Within({ window: int })

  // fraktor-added: the one state variable.
  var state: State

  // fraktor-added: names the step for the replay.
  var lastAction: Action

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/util/FrequencyList.scala:64-81
  pure def initial(aging: bool, trackRecency: bool): State = {
    aging: aging, trackRecency: trackRecency, buckets: List(),
    entries: KEYS.mapBy(_ => MISSING), oldestFirst: List(), newestFirst: List(),
    age: 0, time: 0, touches: 0, removed: List(), lastLfuPriority: 0, unsupported: false,
  }

  // fraktor-added: the place of the bucket of a key, or -1.
  pure def bucketOf(buckets: List[Bucket], key: int): int =
    buckets.indices().fold(-1, (found, i) => if (asSet(buckets[i].keys).contains(key)) i else found)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/util/FrequencyList.scala:249-253
  pure def withoutKeys(buckets: List[Bucket], selected: Set[int]): List[Bucket] =
    buckets.foldl(List(), (acc, b) => {
      val kept = b.keys.select(k => not(selected.contains(k)))
      if (kept.length() == 0) acc else acc.append({ ...b, keys: kept })
    })

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/util/FrequencyList.scala:203-233
  pure def insertKey(buckets: List[Bucket], from: int, priority: int, key: int): List[Bucket] = {
    val suffix = buckets.slice(from, buckets.length())
    val index = suffix.foldl((from, true), (cursor, b) =>
      if (cursor._2 and b.priority < priority) (cursor._1 + 1, true) else (cursor._1, false))._1
    val matching = if (index < buckets.length()) buckets[index].priority == priority else false
    if (matching)
      buckets.replaceAt(index, { ...buckets[index], keys: buckets[index].keys.append(key) })
    else
      buckets.slice(0, index).append({ priority: priority, keys: List(key) })
        .concat(buckets.slice(index, buckets.length()))
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/util/FrequencyList.scala:85-102
  pure def putKey(s: State, key: int): State = {
    val entry = s.entries.get(key)
    val baseline = if (s.aging) s.age else 0
    val updated = { accesses: entry.accesses + 1, baseline: baseline, time: s.time, touched: s.touches + 1 }
    val old = bucketOf(s.buckets, key)
    val buckets = insertKey(s.buckets, old + 1, updated.accesses + baseline, key)
    val moved = if (old >= 0) {
      val previous = buckets[old]
      val kept = previous.keys.select(k => k != key)
      buckets.replaceAt(old, { ...previous, keys: kept }).select(b => b.keys.length() > 0)
    } else buckets
    {
      ...s,
      buckets: moved,
      entries: s.entries.put(key, updated),
      oldestFirst: if (s.trackRecency) s.oldestFirst.select(k => k != key).append(key) else List(),
      newestFirst: if (s.trackRecency) List(key).concat(s.newestFirst.select(k => k != key)) else List(),
      touches: updated.touched,
      removed: List(), lastLfuPriority: 0, unsupported: false,
    }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/util/FrequencyList.scala:255-261
  pure def deleteKeys(s: State, selected: Set[int]): State = {
    {
      ...s,
      buckets: withoutKeys(s.buckets, selected),
      entries: selected.fold(s.entries, (entries, key) => entries.put(key, MISSING)),
      oldestFirst: s.oldestFirst.select(k => not(selected.contains(k))),
      newestFirst: s.newestFirst.select(k => not(selected.contains(k))),
    }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/util/FrequencyList.scala:139-140
  pure def counted(order: List[int], count: int, skip: int): List[int] = {
    val eligible = order.select(k => k != skip)
    eligible.slice(0, if (count < eligible.length()) count else eligible.length())
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/util/FrequencyList.scala:181-191
  pure def windowVictims(order: List[int], entries: int -> Entry, cutoff: int, recent: bool): List[int] =
    order.foldl((List(), true), (acc, key) => {
      val time = entries.get(key).time
      val withinWindow = if (recent) time > cutoff else time < cutoff
      if (acc._2 and withinWindow) (acc._1.append(key), true) else (acc._1, false)
    })._1

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/util/FrequencyList.scala:263-266
  pure def evict(s: State, selected: List[int], lfu: bool): State = {
    val priority = if (lfu and selected.length() > 0) {
      val entry = s.entries.get(selected[selected.length() - 1])
      entry.accesses + entry.baseline
    } else 0
    val remaining = deleteKeys(s, asSet(selected))
    val nextAge = if (s.aging and priority > 0) priority else s.age
    { ...remaining, age: nextAge, removed: selected, lastLfuPriority: priority, unsupported: false }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/util/FrequencyList.scala:171-191
  pure def evictByRecency(s: State, selected: List[int]): State =
    if (s.trackRecency) evict(s, selected, false)
    else { ...s, removed: List(), lastLfuPriority: 0, unsupported: true }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/util/FrequencyList.scala:26-33
  action initWith(aging: bool, trackRecency: bool): bool = all {
    state' = initial(aging, trackRecency),
    lastAction' = Init({ aging: aging, trackRecency: trackRecency }),
  }

  // fraktor-added: an empty list of every kind.
  action init: bool = {
    nondet aging = Set(false, true).oneOf()
    nondet trackRecency = Set(false, true).oneOf()
    initWith(aging, trackRecency)
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/util/TestClock.scala:25
  action tick: bool = all {
    state' = { ...state, time: state.time + 1, removed: List(), lastLfuPriority: 0, unsupported: false },
    lastAction' = Tick,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/util/FrequencyList.scala:85-102
  action update(key: int): bool = all {
    state' = putKey(state, key),
    lastAction' = Update({ key: key }),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/util/FrequencyList.scala:104-109
  action remove(key: int): bool = all {
    state' = { ...deleteKeys(state, Set(key)), removed: List(), lastLfuPriority: 0, unsupported: false },
    lastAction' = Remove({ key: key }),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/util/FrequencyList.scala:135-149
  action least(count: int, skip: int): bool = all {
    state' = evict(state, counted(frequencyOrder(state.buckets), count, skip), true),
    lastAction' = Least({ count: count, skip: skip }),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/util/FrequencyList.scala:151-165
  action most(count: int, skip: int): bool = all {
    state' = evict(state, counted(reverse(frequencyOrder(state.buckets)), count, skip), false),
    lastAction' = Most({ count: count, skip: skip }),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/util/FrequencyList.scala:171-174
  action oldest(count: int): bool = all {
    state' = evictByRecency(state, counted(state.oldestFirst, count, 0)),
    lastAction' = Oldest({ count: count }),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/util/FrequencyList.scala:176-179
  action newest(count: int): bool = all {
    state' = evictByRecency(state, counted(state.newestFirst, count, 0)),
    lastAction' = Newest({ count: count }),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/util/FrequencyList.scala:181-185
  action outside(window: int): bool = all {
    state' = evictByRecency(state, windowVictims(state.oldestFirst, state.entries, state.time - window, false)),
    lastAction' = Outside({ window: window }),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/util/FrequencyList.scala:187-191
  action within(window: int): bool = all {
    state' = evictByRecency(state, windowVictims(state.newestFirst, state.entries, state.time - window, true)),
    lastAction' = Within({ window: window }),
  }

  // fraktor-added: next-state relation that `quint verify` explores.
  action step: bool = {
    nondet key = Set(1, 2).oneOf()
    any {
      update(key),
      least(1, 0),
    }
  }

  // fraktor-added: next-state relation of every operation, for the simulator.
  action everyStep: bool = {
    nondet key = KEYS.oneOf()
    nondet skip = KEYS.union(Set(0)).oneOf()
    nondet count = Set(0, 1, 3).oneOf()
    nondet window = Set(0, 1, 3).oneOf()
    any {
      update(key), remove(key), tick,
      least(count, skip), most(count, skip), oldest(count), newest(count), outside(window), within(window),
    }
  }

  // fraktor-added: negative control, an update leaves a held value in its bucket.
  action mutantUpdateKeepsTheFrequency(key: int): bool = all {
    bucketOf(state.buckets, key) >= 0,
    state' = { ...putKey(state, key), buckets: state.buckets },
    lastAction' = Update({ key: key }),
  }

  // fraktor-added: negative control, an update moves a held value in one direction of the overall order only.
  action mutantUpdateLeavesTheReverseRecency(key: int): bool = all {
    state.entries.get(key).accesses > 0,
    state' = { ...putKey(state, key), newestFirst: state.newestFirst },
    lastAction' = Update({ key: key }),
  }

  // fraktor-added: negative control, a removal of the least frequent values does not age the list.
  action mutantLeastKeepsTheAge(count: int, skip: int): bool = all {
    state' = { ...evict(state, counted(frequencyOrder(state.buckets), count, skip), true), age: state.age },
    lastAction' = Least({ count: count, skip: skip }),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/util/FrequencyList.scala:64-271
  val invariant: bool = contractHolds(state)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/util/FrequencyList.scala:131-165
  run movesBetweenBucketsTest = initWith(false, false)
    .then(least(1, 0))
    .then(most(1, 0))
    .then(remove(4))
    .then(update(1))
    .then(update(2))
    .then(update(3))
    .then(update(2))
    .expect(frequencyOrder(state.buckets) == List(1, 3, 2) and invariant)
    .then(update(3))
    .then(update(3))
    .then(update(4))
    .then(least(0, 0))
    .expect(state.removed == List() and frequencyOrder(state.buckets) == List(1, 4, 2, 3))
    .then(least(2, 1))
    .expect(state.removed == List(4, 2) and frequencyOrder(state.buckets) == List(1, 3) and invariant)
    .then(update(2))
    .then(most(2, 3))
    .expect(state.removed == List(2, 1) and frequencyOrder(state.buckets) == List(3) and invariant)
    .then(least(8, 3))
    .expect(state.removed == List() and frequencyOrder(state.buckets) == List(3))
    .then(most(8, 0))
    .expect(state.removed == List(3) and frequencyOrder(state.buckets) == List() and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/util/FrequencyList.scala:85-102
  run updatesBothRecencyDirectionsTest = initWith(false, true)
    .then(tick)
    .then(update(1))
    .then(update(2))
    .then(update(3))
    .then(update(1))
    .expect(state.oldestFirst == List(2, 3, 1) and state.newestFirst == List(1, 3, 2) and invariant)
    .then(oldest(0))
    .then(oldest(1))
    .expect(state.removed == List(2) and frequencyOrder(state.buckets) == List(3, 1) and invariant)
    .then(update(4))
    .then(newest(1))
    .expect(state.removed == List(4) and frequencyOrder(state.buckets) == List(3, 1) and invariant)
    .then(least(1, 0))
    .expect(state.removed == List(3) and state.oldestFirst == List(1) and invariant)
    .then(remove(1))
    .expect(state.oldestFirst == List() and frequencyOrder(state.buckets) == List() and invariant)

  // A value stamped exactly at the cutoff stays, in both directions.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/util/FrequencyList.scala:181-191
  run recencyWindowsExcludeTheCutoffTest = initWith(false, true)
    .then(update(4))
    .then(within(0))
    .expect(state.removed == List() and invariant)
    .then(outside(1))
    .expect(state.removed == List() and invariant)
    .then(within(1))
    .expect(state.removed == List(4) and invariant)
    .then(tick)
    .then(update(1))
    .then(update(2))
    .then(tick)
    .then(update(3))
    .then(tick)
    .then(update(4))
    .then(outside(2))
    .expect(state.removed == List() and invariant)
    .then(within(2))
    .expect(state.removed == List(4, 3) and state.oldestFirst == List(1, 2) and invariant)
    .then(update(3))
    .then(within(0))
    .expect(state.removed == List() and invariant)
    .then(outside(0))
    .expect(state.removed == List(1, 2) and state.newestFirst == List(3) and invariant)
    .then(outside(10))
    .expect(state.removed == List() and invariant)
    .then(within(10))
    .expect(state.removed == List(3) and frequencyOrder(state.buckets) == List() and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/util/FrequencyListSpec.scala:172-256
  run agingPromotesNewKeysPastOlderEntriesTest = initWith(true, true)
    .then(tick)
    .then(update(1))
    .then(update(1))
    .then(update(1))
    .then(update(2))
    .then(update(2))
    .then(least(1, 0))
    .expect(state.removed == List(2) and state.age == 2 and invariant)
    .then(update(3))
    .expect(frequencyOrder(state.buckets) == List(1, 3) and invariant)
    .then(update(2))
    .then(update(3))
    .then(least(2, 0))
    .expect(state.removed == List(1, 2) and state.age == 3 and invariant)
    .then(update(4))
    .then(least(1, 0))
    .expect(state.removed == List(3) and state.oldestFirst == List(4) and state.age == 4 and invariant)

  // The age follows the last removed value, so a removal that skips the least frequent one can be
  // followed by one that lowers the age.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/util/FrequencyList.scala:263-266
  run agingCanFallAfterSkippingTest = initWith(true, false)
    .then(update(1))
    .then(update(2))
    .then(update(2))
    .then(update(2))
    .then(update(3))
    .then(update(3))
    .then(update(3))
    .then(update(3))
    .then(least(1, 1))
    .expect(state.removed == List(2) and state.age == 3 and invariant)
    .then(update(4))
    .then(least(1, 0))
    .expect(state.removed == List(1) and state.age == 1 and invariant)
    .then(update(4))
    .expect(state.buckets == List({ priority: 4, keys: List(3) }, { priority: 3, keys: List(4) }) and invariant)
    .then(least(1, 0))
    .expect(state.removed == List(3) and state.age == 4 and invariant)
    .then(least(1, 0))
    .expect(state.removed == List(4) and state.age == 3 and invariant)

  // Without a clock, a removal by overall recency is refused and changes nothing.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/util/FrequencyList.scala:171-191
  run disabledRecencyRejectsRemovalTest = initWith(false, false)
    .then(update(1))
    .then(oldest(0))
    .expect(state.unsupported and frequencyOrder(state.buckets) == List(1) and invariant)
    .then(newest(1))
    .expect(state.unsupported and frequencyOrder(state.buckets) == List(1) and invariant)
    .then(outside(1))
    .expect(state.unsupported and frequencyOrder(state.buckets) == List(1) and invariant)
    .then(within(1))
    .expect(state.unsupported and frequencyOrder(state.buckets) == List(1) and invariant)

  // fraktor-added: the replay rejects its last step.
  run mutantUpdateKeepsTheFrequencyTest = initWith(false, false)
    .then(least(1, 0))
    .then(most(1, 0))
    .then(remove(4))
    .then(update(1))
    .then(update(2))
    .then(update(3))
    .then(mutantUpdateKeepsTheFrequency(2)).expect(not(invariant))

  // fraktor-added: the replay rejects its last step.
  run mutantUpdateLeavesTheReverseRecencyTest = initWith(false, true)
    .then(tick)
    .then(update(1))
    .then(update(2))
    .then(update(3))
    .then(mutantUpdateLeavesTheReverseRecency(1)).expect(not(invariant))

  // fraktor-added: the replay rejects its last step.
  run mutantLeastKeepsTheAgeTest = initWith(true, true)
    .then(tick)
    .then(update(1))
    .then(update(1))
    .then(update(1))
    .then(update(2))
    .then(update(2))
    .then(mutantLeastKeepsTheAge(1, 0)).expect(not(invariant))
    .then(update(3))
}
