// SPDX-License-Identifier: Apache-2.0
// spec-kind: boundary
// spec-version: 0.2.0
//
// What `RecencyList` promises to the eviction policies inside the crates: it orders values from the
// least to the most recently updated, and gives them back from either end, by count or by the time of
// their last update.
//
// An update stamps the value with the time of the clock and moves it to the most recent end. It keeps
// the value that the list already holds. A removal by count takes a contiguous run from either end,
// after it has skipped some values. A removal by time takes the leading values stamped before
// `now - window`, or the trailing values stamped after it, so a value stamped exactly there stays. A
// window wider than the reading of the clock reaches before every stamp.
//
// A value has a key and a tag. Equal keys are equal values, and the tag shows which of two equal
// values the list holds and returns.
//
// `RecencyList` is `private[pekko]` in Pekko and `pub(crate)` in the kernel, so the replay runs inside
// the crate: crates/actor/kernel/src/kernel/collections/recency_list/recency_list_mbt_test.rs.
//
// | spec | Rust |
// |---|---|
// | `tick` | the clock of the list advances one second |
// | `update`, `updateTagged` | `update` |
// | `remove` | `remove` |
// | `removeLeastRecent`, `removeLeastRecentSkipping` | `remove_least_recent`, `remove_least_recent_skipping` |
// | `removeMostRecent`, `removeMostRecentSkipping` | `remove_most_recent`, `remove_most_recent_skipping` |
// | `removeLeastRecentOutside` | `remove_least_recent_outside` |
// | `removeMostRecentWithin` | `remove_most_recent_within` |
// | `state.order` | `least_to_most_recent`, `most_to_least_recent`, `len`, `is_empty`, `contains` |
// | `state.removed` | what the last call returned |
//
// `state.stamps` is private to the list. A replay sees a wrong stamp at the next removal by time.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: actor/src/main/scala/org/apache/pekko/util/RecencyList.scala:39-137
// spec: actor-tests/src/test/scala/org/apache/pekko/util/RecencyListSpec.scala:25-119
// Differences: none.
module recency_list_rules {
  // fraktor-added: equal keys are equal values, and the tag tells two equal values apart.
  type Item = { key: int, tag: int }

  // fraktor-added: the clock, the values from the least to the most recent, the time of the last update of
  // each, and the values that the last operation returned, in the order it returned them.
  type Contract = { now: int, order: List[Item], stamps: List[int], removed: List[Item] }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/util/RecencyList.scala:56
  pure def holdsEachValueOnce(c: Contract): bool = c.order.indices().forall(i =>
    c.order.indices().forall(j => i != j implies c.order[i].key != c.order[j].key))

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/util/RecencyList.scala:60-72
  pure def stampsFollowTheOrder(c: Contract): bool = and {
    c.stamps.length() == c.order.length(),
    c.stamps.indices().forall(i => i == 0 or c.stamps[i - 1] <= c.stamps[i]),
    c.stamps.indices().forall(i => c.stamps[i] <= c.now),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/util/RecencyList.scala:131-136
  pure def aRemovedValueIsGone(c: Contract): bool = c.removed.indices().forall(i =>
    c.order.indices().forall(j => c.order[j].key != c.removed[i].key))

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/util/RecencyList.scala:39-137
  pure def contractHolds(c: Contract): bool = and {
    holdsEachValueOnce(c),
    stampsFollowTheOrder(c),
    aRemovedValueIsGone(c),
  }
}

module recency_list_boundary {
  import recency_list_rules.*

  // fraktor-added: bound of the values in a walk.
  pure val KEYS = 0.to(3)

  // fraktor-added: bound of the equal values that a walk tells apart.
  pure val TAGS = 0.to(1)

  // fraktor-added: bound of the counts and the skips in a walk.
  pure val COUNTS = 0.to(3)

  // fraktor-added: bound of the clock in a walk.
  pure val MAX_TIME = 4

  // fraktor-added: the state of the contract, which the replay compares.
  type State = { now: int, order: List[Item], stamps: List[int], removed: List[Item] }

  // fraktor-added: the step that a replay plays, with its arguments.
  type Action =
    | Init
    | Tick
    | Update(Item)
    | Remove({ key: int })
    | RemoveLeastRecent({ count: int })
    | RemoveLeastRecentSkipping({ count: int, skip: int })
    | RemoveMostRecent({ count: int })
    | RemoveMostRecentSkipping({ count: int, skip: int })
    | RemoveLeastRecentOutside({ window: int })
    | RemoveMostRecentWithin({ window: int })

  // fraktor-added: the one state variable.
  var state: State

  // fraktor-added: names the step for the replay.
  var lastAction: Action

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/util/RecencyListSpec.scala:35-38
  pure val initial: State = { now: 0, order: [], stamps: [], removed: [] }

  // fraktor-added: the values in the opposite order.
  pure def reverse(l: List[a]): List[a] = l.foldl([], (acc, x) => [x].concat(acc))

  // fraktor-added: the keys of values.
  pure def keysOf(items: List[Item]): List[int] = items.foldl([], (found, i) => found.append(i.key))

  // fraktor-added: the place of a key, or -1.
  pure def positionOf(items: List[Item], key: int): int =
    items.indices().fold(-1, (found, i) => if (items[i].key == key) i else found)

  // fraktor-added: a list without the element at a place.
  pure def without(l: List[a], i: int): List[a] = l.slice(0, i).concat(l.slice(i + 1, l.length()))

  // fraktor-added: the smaller of two numbers.
  pure def min(a: int, b: int): int = if (a < b) a else b

  // fraktor-added: the larger of two numbers.
  pure def max(a: int, b: int): int = if (a > b) a else b

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/util/RecencyList.scala:121-124
  pure def leadingBelow(stamps: List[int], bound: int): int =
    stamps.foldl({ n: 0, going: true }, (acc, s) =>
      if (acc.going and s < bound) { n: acc.n + 1, going: true } else { ...acc, going: false }).n

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/util/RecencyList.scala:126-129
  pure def trailingAbove(stamps: List[int], bound: int): int =
    reverse(stamps).foldl({ n: 0, going: true }, (acc, s) =>
      if (acc.going and s > bound) { n: acc.n + 1, going: true } else { ...acc, going: false }).n

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/util/RecencyList.scala:60-72
  pure def updated(s: State, given: Item): State = {
    val at = positionOf(s.order, given.key)
    val held = if (at >= 0) s.order[at] else given
    {
      ...s,
      order: (if (at >= 0) without(s.order, at) else s.order).append(held),
      stamps: (if (at >= 0) without(s.stamps, at) else s.stamps).append(s.now),
      removed: [],
    }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/util/RecencyList.scala:131-136
  pure def cut(s: State, lo: int, hi: int): State = {
    ...s,
    order: s.order.slice(0, lo).concat(s.order.slice(hi, s.order.length())),
    stamps: s.stamps.slice(0, lo).concat(s.stamps.slice(hi, s.stamps.length())),
    removed: s.order.slice(lo, hi),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/util/RecencyList.scala:109-119
  pure def cutFromMostRecent(s: State, lo: int, hi: int): State = {
    val taken = cut(s, lo, hi)
    { ...taken, removed: reverse(taken.removed) }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/util/RecencyList.scala:101-102
  pure def withoutLeast(s: State, count: int, skip: int): State =
    cut(s, min(skip, s.order.length()), min(skip + count, s.order.length()))

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/util/RecencyList.scala:113-114
  pure def withoutMost(s: State, count: int, skip: int): State =
    cutFromMostRecent(s, max(s.order.length() - skip - count, 0), max(s.order.length() - skip, 0))

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/util/RecencyListSpec.scala:35-38
  action init: bool = all { state' = initial, lastAction' = Init }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/util/TestClock.scala:25
  action tick: bool = all {
    state' = { ...state, now: state.now + 1, removed: [] },
    lastAction' = Tick,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/util/RecencyList.scala:60-72
  action updateTagged(key: int, tag: int): bool = all {
    state' = updated(state, { key: key, tag: tag }),
    lastAction' = Update({ key: key, tag: tag }),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/util/RecencyList.scala:60-72
  action update(key: int): bool = updateTagged(key, 0)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/util/RecencyList.scala:74-79
  action remove(key: int): bool = {
    val at = positionOf(state.order, key)
    all {
      state' = if (at >= 0) { ...cut(state, at, at + 1), removed: [] } else { ...state, removed: [] },
      lastAction' = Remove({ key: key }),
    }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/util/RecencyList.scala:97-107
  action removeLeastRecent(count: int): bool = all {
    state' = withoutLeast(state, count, 0),
    lastAction' = RemoveLeastRecent({ count: count }),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/util/RecencyList.scala:101-102
  action removeLeastRecentSkipping(count: int, skip: int): bool = all {
    state' = withoutLeast(state, count, skip),
    lastAction' = RemoveLeastRecentSkipping({ count: count, skip: skip }),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/util/RecencyList.scala:109-119
  action removeMostRecent(count: int): bool = all {
    state' = withoutMost(state, count, 0),
    lastAction' = RemoveMostRecent({ count: count }),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/util/RecencyList.scala:113-114
  action removeMostRecentSkipping(count: int, skip: int): bool = all {
    state' = withoutMost(state, count, skip),
    lastAction' = RemoveMostRecentSkipping({ count: count, skip: skip }),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/util/RecencyList.scala:121-124
  action removeLeastRecentOutside(window: int): bool = all {
    state' = cut(state, 0, leadingBelow(state.stamps, state.now - window)),
    lastAction' = RemoveLeastRecentOutside({ window: window }),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/util/RecencyList.scala:126-129
  action removeMostRecentWithin(window: int): bool = {
    val end = state.order.length()
    all {
      state' = cutFromMostRecent(state, end - trailingAbove(state.stamps, state.now - window), end),
      lastAction' = RemoveMostRecentWithin({ window: window }),
    }
  }

  // fraktor-added: next-state relation of the model.
  action step: bool = {
    nondet key = KEYS.oneOf()
    nondet tag = TAGS.oneOf()
    nondet count = COUNTS.oneOf()
    nondet skip = COUNTS.oneOf()
    nondet window = 0.to(MAX_TIME + 1).oneOf()
    any {
      all { state.now < MAX_TIME, tick },
      updateTagged(key, tag),
      remove(key),
      removeLeastRecentSkipping(count, skip),
      removeMostRecentSkipping(count, skip),
      removeLeastRecentOutside(window),
      removeMostRecentWithin(window),
    }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/util/RecencyListSpec.scala:40-71
  action untilTheEighthTick: bool = tick
    .then(update(0))
    .then(tick).then(update(1)).then(update(2))
    .then(tick).then(update(0)).then(update(2))
    .then(tick).then(update(3)).then(update(4)).then(update(5)).then(update(6))
    .then(tick).then(update(2)).then(update(5))
    .then(tick).then(remove(3)).then(remove(6)).then(remove(1)).then(remove(5))
    .then(tick).then(update(4)).then(update(7)).then(update(8)).then(update(9))
    .then(tick).then(removeLeastRecent(3))

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/util/RecencyListSpec.scala:73-74
  action ninthTickUpdates: bool = tick
    .then(update(10)).then(update(11)).then(update(12)).then(update(8))

  // fraktor-added: negative control, an update puts the given value in the place of the held one.
  action mutantUpdateReplacesTheHeldValue(key: int, tag: int): bool = {
    val at = positionOf(state.order, key)
    all {
      at >= 0,
      state' = {
        ...state,
        order: without(state.order, at).append({ key: key, tag: tag }),
        stamps: without(state.stamps, at).append(state.now),
        removed: [],
      },
      lastAction' = Update({ key: key, tag: tag }),
    }
  }

  // fraktor-added: negative control, an update moves the held value and keeps its old stamp.
  action mutantUpdateKeepsTheOldStamp(key: int, tag: int): bool = {
    val at = positionOf(state.order, key)
    all {
      at >= 0,
      state' = {
        ...updated(state, { key: key, tag: tag }),
        stamps: without(state.stamps, at).append(state.stamps[at]),
      },
      lastAction' = Update({ key: key, tag: tag }),
    }
  }

  // fraktor-added: negative control, a value stamped exactly `window` before now is outside of it.
  action mutantOutsideTakesTheBoundary(window: int): bool = all {
    state' = cut(state, 0, leadingBelow(state.stamps, state.now - window + 1)),
    lastAction' = RemoveLeastRecentOutside({ window: window }),
  }

  // fraktor-added: negative control, a value stamped exactly `window` before now is within it.
  action mutantWithinTakesTheBoundary(window: int): bool = {
    val end = state.order.length()
    all {
      state' = cutFromMostRecent(state, end - trailingAbove(state.stamps, state.now - window - 1), end),
      lastAction' = RemoveMostRecentWithin({ window: window }),
    }
  }

  // fraktor-added: negative control, a removal of the most recent values counts from the least recent one.
  action mutantMostRecentCountsFromTheLeast(count: int): bool = all {
    state' = cutFromMostRecent(state, 0, min(count, state.order.length())),
    lastAction' = RemoveMostRecent({ count: count }),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/util/RecencyList.scala:39-137
  val invariant: bool = contractHolds(state)

  // The keys 0 to 25 stand for "a" to "z".
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/util/RecencyListSpec.scala:34-119
  run trackRecencyTest = init
    .then(untilTheEighthTick)
    .expect(keysOf(state.removed) == [0, 2, 4])
    .then(ninthTickUpdates)
    .then(tick).then(removeMostRecent(3))
    .expect(keysOf(state.removed) == [8, 12, 11])
    .then(tick).then(update(13)).then(update(14))
    .then(tick).then(removeLeastRecentOutside(3))
    .expect(keysOf(state.removed) == [7, 9])
    .then(tick).then(update(15)).then(update(16)).then(update(10)).then(update(17))
    .then(tick).then(removeMostRecentWithin(3))
    .expect(keysOf(state.removed) == [17, 10, 16, 15])
    .then(tick).then(update(18)).then(update(19)).then(update(20)).then(update(21))
    .then(update(22)).then(update(23)).then(update(24)).then(update(25))
    .then(tick).then(removeLeastRecentSkipping(3, 3))
    .expect(keysOf(state.removed) == [19, 20, 21])
    .then(tick).then(removeMostRecentSkipping(3, 2))
    .expect(keysOf(state.removed) == [23, 22, 18])
    .then(tick).then(removeLeastRecent(10))
    .expect(keysOf(state.removed) == [13, 14, 24, 25])
    .then(tick).then(update(0)).then(update(1)).then(update(2))
    .then(tick).then(removeMostRecent(10))
    .expect(state.order == [] and keysOf(state.removed) == [2, 1, 0] and invariant)

  // An update of a held value moves the value the list holds and refreshes its stamp, so a later time
  // window keeps it. Removals return the held value.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/util/RecencyList.scala:60-72
  run updateKeepsHeldValueTest = init
    .then(updateTagged(0, 0))
    .then(updateTagged(1, 0))
    .then(tick)
    .then(tick)
    .then(updateTagged(0, 1))
    .expect(state.order == [{ key: 1, tag: 0 }, { key: 0, tag: 0 }] and state.stamps == [0, 2])
    .then(removeLeastRecentOutside(1))
    .expect(state.removed == [{ key: 1, tag: 0 }] and state.order == [{ key: 0, tag: 0 }])
    .then(updateTagged(1, 1))
    .then(remove(2))
    .then(remove(1))
    .then(removeMostRecent(1))
    .expect(state.removed == [{ key: 0, tag: 0 }] and state.order == [] and invariant)

  // A value stamped exactly `window` before now stays in both directions. Values updated in the same
  // instant keep the order of their updates. A window wider than the reading of the clock removes
  // nothing from the least recent end and everything from the most recent end.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/util/RecencyList.scala:121-129
  run windowBoundaryTest = init
    .then(update(0))
    .then(tick)
    .then(update(1))
    .then(update(2))
    .then(tick)
    .then(update(3))
    .then(removeLeastRecentOutside(1))
    .expect(keysOf(state.removed) == [0])
    .then(removeMostRecentWithin(1))
    .expect(keysOf(state.removed) == [3])
    .then(removeLeastRecentOutside(2))
    .expect(state.removed == [])
    .then(update(0))
    .then(removeMostRecentWithin(0))
    .expect(state.removed == [])
    .then(removeLeastRecentOutside(3))
    .expect(state.removed == [])
    .then(removeMostRecentWithin(3))
    .expect(state.order == [] and keysOf(state.removed) == [0, 2, 1] and invariant)

  // Removals by count clip at either end: a skip past the end removes nothing, zero removes nothing,
  // and a count past the end removes what is left.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/util/RecencyList.scala:97-119
  run countClippingTest = init
    .then(update(0))
    .then(update(1))
    .then(update(2))
    .then(update(3))
    .then(removeLeastRecentSkipping(2, 4))
    .expect(state.removed == [])
    .then(removeMostRecentSkipping(2, 5))
    .expect(state.removed == [])
    .then(removeLeastRecent(0))
    .expect(state.removed == [])
    .then(removeMostRecentSkipping(5, 1))
    .expect(keysOf(state.removed) == [2, 1, 0])
    .then(update(4))
    .then(removeLeastRecentSkipping(3, 1))
    .expect(keysOf(state.removed) == [4])
    .then(removeMostRecent(1))
    .expect(state.order == [] and keysOf(state.removed) == [3] and invariant)

  // fraktor-added: `updateKeepsHeldValueTest` up to its update of a held value, which the control breaks.
  run mutantUpdateReplacesTheHeldValueTest = init
    .then(updateTagged(0, 0)).then(updateTagged(1, 0)).then(tick).then(tick)
    .then(mutantUpdateReplacesTheHeldValue(0, 1))
    .expect(state.order == [{ key: 1, tag: 0 }, { key: 0, tag: 1 }])

  // fraktor-added: `updateKeepsHeldValueTest` with a broken update, which the next removal by time shows.
  run mutantUpdateKeepsTheOldStampTest = init
    .then(updateTagged(0, 0)).then(updateTagged(1, 0)).then(tick).then(tick)
    .then(mutantUpdateKeepsTheOldStamp(0, 1))
    .then(removeLeastRecentOutside(1))
    .expect(state.order == [] and keysOf(state.removed) == [1, 0])

  // fraktor-added: the same control breaks the contract as soon as another value has a later stamp.
  run mutantUpdateKeepsTheOldStampBreaksTheContractTest = init
    .then(update(0)).then(tick).then(update(1))
    .then(mutantUpdateKeepsTheOldStamp(0, 0))
    .expect(not(invariant))

  // fraktor-added: `windowBoundaryTest` up to its first removal, which the control breaks.
  run mutantOutsideTakesTheBoundaryTest = init
    .then(update(0)).then(tick).then(update(1)).then(update(2)).then(tick).then(update(3))
    .then(mutantOutsideTakesTheBoundary(1))
    .expect(keysOf(state.removed) == [0, 1, 2] and keysOf(state.order) == [3])

  // fraktor-added: `windowBoundaryTest` up to its second removal, which the control breaks.
  run mutantWithinTakesTheBoundaryTest = init
    .then(update(0)).then(tick).then(update(1)).then(update(2)).then(tick).then(update(3))
    .then(removeLeastRecentOutside(1))
    .then(mutantWithinTakesTheBoundary(1))
    .expect(keysOf(state.removed) == [3, 2, 1] and state.order == [])

  // fraktor-added: `trackRecencyTest` up to its removal at time 10, which the control breaks.
  run mutantMostRecentCountsFromTheLeastTest = init
    .then(untilTheEighthTick)
    .expect(keysOf(state.removed) == [0, 2, 4])
    .then(ninthTickUpdates)
    .then(tick).then(mutantMostRecentCountsFromTheLeast(3))
    .expect(keysOf(state.removed) == [10, 9, 7] and keysOf(state.order) == [11, 12, 8])
}
