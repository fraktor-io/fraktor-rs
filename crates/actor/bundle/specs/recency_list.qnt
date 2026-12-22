// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// Pekko v2.0.0, actor/src/main/scala/org/apache/pekko/util/RecencyList.scala:60-136.
// The list orders values from the least to the most recently updated. An update stamps the
// value with the clock's time and moves it to the most recent end, keeping the value already
// held (:61-64). Count removals take a contiguous run from either end after skipping some
// values (:97-119). Time removals take the leading values stamped before `now - d` (:121-124)
// or the trailing values stamped after it (:126-129), so a value stamped exactly at the
// boundary stays. A window wider than the clock's reading reaches before every stamp.
// A value has a key and a tag: equal keys are equal values, and the tag shows which of two
// equal values the list holds and returns.
module recency_list {
  type Item = { key: int, tag: int }

  var now: int
  // Least to most recently updated.
  var order: List[Item]
  // stamps[i] is the time order[i] was last updated.
  var stamps: List[int]
  // The values the last operation returned, in the order it returned them.
  var removed: List[Item]

  pure val Keys = 0.to(3)
  pure val Tags = 0.to(1)
  pure val MaxTime = 4

  pure def reverse(l: List[a]): List[a] = l.foldl([], (acc, x) => [x].concat(acc))

  pure def positionOf(items: List[Item], key: int): int =
    items.indices().fold(-1, (found, i) => if (items[i].key == key) i else found)

  pure def without(l: List[a], i: int): List[a] = l.slice(0, i).concat(l.slice(i + 1, l.length()))

  pure def min(a: int, b: int): int = if (a < b) a else b
  pure def max(a: int, b: int): int = if (a > b) a else b

  // How many leading stamps are below `bound`, stopping at the first that is not.
  pure def leadingBelow(ss: List[int], bound: int): int =
    ss.foldl({ n: 0, going: true }, (acc, s) => if (acc.going and s < bound) { n: acc.n + 1, going: true } else { ...acc, going: false }).n

  // How many trailing stamps are above `bound`, stopping at the first that is not.
  pure def trailingAbove(ss: List[int], bound: int): int =
    reverse(ss).foldl({ n: 0, going: true }, (acc, s) => if (acc.going and s > bound) { n: acc.n + 1, going: true } else { ...acc, going: false }).n

  action init = all {
    now' = 0,
    order' = [],
    stamps' = [],
    removed' = [],
  }

  // The test clock advances one second, as RecencyListSpec's TestClock.tick does.
  action tick = all {
    now' = now + 1,
    order' = order,
    stamps' = stamps,
    removed' = [],
  }

  // RecencyList.scala:60-72.
  action updateTagged(key: int, tag: int): bool = {
    val at = positionOf(order, key)
    val held = if (at >= 0) order[at] else { key: key, tag: tag }
    all {
      order' = (if (at >= 0) without(order, at) else order).append(held),
      stamps' = (if (at >= 0) without(stamps, at) else stamps).append(now),
      removed' = [],
      now' = now,
    }
  }

  action update(key: int): bool = updateTagged(key, 0)

  // RecencyList.scala:74-79.
  action remove(key: int): bool = {
    val at = positionOf(order, key)
    all {
      order' = if (at >= 0) without(order, at) else order,
      stamps' = if (at >= 0) without(stamps, at) else stamps,
      removed' = [],
      now' = now,
    }
  }

  // Removes order[lo..hi) and returns it from the least recent on, or from the most recent on.
  action cut(lo: int, hi: int, fromMostRecent: bool): bool = all {
    removed' = if (fromMostRecent) reverse(order.slice(lo, hi)) else order.slice(lo, hi),
    order' = order.slice(0, lo).concat(order.slice(hi, order.length())),
    stamps' = stamps.slice(0, lo).concat(stamps.slice(hi, stamps.length())),
    now' = now,
  }

  // RecencyList.scala:101-102.
  action removeLeastRecentSkipping(n: int, skip: int): bool =
    cut(min(skip, order.length()), min(skip + n, order.length()), false)

  // RecencyList.scala:97-99 and :104-107.
  action removeLeastRecent(n: int): bool = removeLeastRecentSkipping(n, 0)

  // RecencyList.scala:113-114.
  action removeMostRecentSkipping(n: int, skip: int): bool =
    cut(max(order.length() - skip - n, 0), max(order.length() - skip, 0), true)

  // RecencyList.scala:109-111 and :116-119.
  action removeMostRecent(n: int): bool = removeMostRecentSkipping(n, 0)

  // RecencyList.scala:121-124.
  action removeLeastRecentOutside(d: int): bool =
    cut(0, leadingBelow(stamps, now - d), false)

  // RecencyList.scala:126-129.
  action removeMostRecentWithin(d: int): bool =
    cut(order.length() - trailingAbove(stamps, now - d), order.length(), true)

  action tickAny = all { now < MaxTime, tick }
  action updateAny = { nondet key = Keys.oneOf() nondet tag = Tags.oneOf() updateTagged(key, tag) }
  action removeAny = { nondet key = Keys.oneOf() remove(key) }
  action removeLeastAny = { nondet n = 0.to(3).oneOf() nondet skip = 0.to(3).oneOf() removeLeastRecentSkipping(n, skip) }
  action removeMostAny = { nondet n = 0.to(3).oneOf() nondet skip = 0.to(3).oneOf() removeMostRecentSkipping(n, skip) }
  action removeOutsideAny = { nondet d = 0.to(MaxTime + 1).oneOf() removeLeastRecentOutside(d) }
  action removeWithinAny = { nondet d = 0.to(MaxTime + 1).oneOf() removeMostRecentWithin(d) }

  action step = any {
    tickAny,
    updateAny,
    removeAny,
    removeLeastAny,
    removeMostAny,
    removeOutsideAny,
    removeWithinAny,
  }

  val uniqueKeys = order.indices().forall(i => order.indices().forall(j => i != j implies order[i].key != order[j].key))
  val stampsAligned = stamps.length() == order.length()
  val stampsOrdered = stamps.indices().forall(i => i == 0 or stamps[i - 1] <= stamps[i])
  val stampsNotAhead = stamps.indices().forall(i => stamps[i] <= now)
  val removedGone = removed.indices().forall(i => positionOf(order, removed[i].key) < 0)

  val invariant = all {
    uniqueKeys,
    stampsAligned,
    stampsOrdered,
    stampsNotAhead,
    removedGone,
  }

  // RecencyListSpec.scala:34-119, with "a".."z" as keys 0..25.
  action atTime1 = tick.then(update(0))
  action atTime2 = tick.then(update(1)).then(update(2))
  action atTime3 = tick.then(update(0)).then(update(2))
  action atTime4 = tick.then(update(3)).then(update(4)).then(update(5)).then(update(6))
  action atTime5 = tick.then(update(2)).then(update(5))
  action atTime6 = tick.then(remove(3)).then(remove(6)).then(remove(1)).then(remove(5))
  action atTime7 = tick.then(update(4)).then(update(7)).then(update(8)).then(update(9))
  action atTime8 = tick.then(removeLeastRecent(3))
  action atTime9 = tick.then(update(10)).then(update(11)).then(update(12)).then(update(8))
  action atTime10 = tick.then(removeMostRecent(3))
  action atTime11 = tick.then(update(13)).then(update(14))
  action atTime12 = tick.then(removeLeastRecentOutside(3))
  action atTime13 = tick.then(update(15)).then(update(16)).then(update(10)).then(update(17))
  action atTime14 = tick.then(removeMostRecentWithin(3))
  action atTime15 = tick.then(update(18)).then(update(19)).then(update(20)).then(update(21))
    .then(update(22)).then(update(23)).then(update(24)).then(update(25))
  action atTime16 = tick.then(removeLeastRecentSkipping(3, 3))
  action atTime17 = tick.then(removeMostRecentSkipping(3, 2))
  action atTime18 = tick.then(removeLeastRecent(10))
  action atTime19 = tick.then(update(0)).then(update(1)).then(update(2))
  action atTime20 = tick.then(removeMostRecent(10))

  run trackRecencyTest = init
    .then(atTime1).then(atTime2).then(atTime3).then(atTime4).then(atTime5)
    .then(atTime6).then(atTime7)
    .then(atTime8)
    .expect(removed.foldl([], (ks, i) => ks.append(i.key)) == [0, 2, 4])
    .then(atTime9).then(atTime10)
    .expect(removed.foldl([], (ks, i) => ks.append(i.key)) == [8, 12, 11])
    .then(atTime11).then(atTime12)
    .expect(removed.foldl([], (ks, i) => ks.append(i.key)) == [7, 9])
    .then(atTime13).then(atTime14)
    .expect(removed.foldl([], (ks, i) => ks.append(i.key)) == [17, 10, 16, 15])
    .then(atTime15).then(atTime16)
    .expect(removed.foldl([], (ks, i) => ks.append(i.key)) == [19, 20, 21])
    .then(atTime17)
    .expect(removed.foldl([], (ks, i) => ks.append(i.key)) == [23, 22, 18])
    .then(atTime18)
    .expect(removed.foldl([], (ks, i) => ks.append(i.key)) == [13, 14, 24, 25])
    .then(atTime19).then(atTime20)
    .expect(invariant and order == [] and removed.foldl([], (ks, i) => ks.append(i.key)) == [2, 1, 0])

  // An update of a held value moves the value the list holds and refreshes its stamp, so a
  // later time window keeps it. Removals return the held value.
  run updateKeepsHeldValueTest = init
    .then(updateTagged(0, 0))
    .then(updateTagged(1, 0))
    .then(tick)
    .then(tick)
    .then(updateTagged(0, 1))
    .expect(order == [{ key: 1, tag: 0 }, { key: 0, tag: 0 }] and stamps == [0, 2])
    .then(removeLeastRecentOutside(1))
    .expect(removed == [{ key: 1, tag: 0 }] and order == [{ key: 0, tag: 0 }])
    .then(updateTagged(1, 1))
    .then(remove(2))
    .then(remove(1))
    .then(removeMostRecent(1))
    .expect(invariant and removed == [{ key: 0, tag: 0 }] and order == [])

  // A value stamped exactly `d` before now stays in both directions. Values updated in the same
  // instant keep the order of their updates. A window wider than the clock's reading removes
  // nothing from the least recent end and everything from the most recent end.
  run windowBoundaryTest = init
    .then(update(0))
    .then(tick)
    .then(update(1))
    .then(update(2))
    .then(tick)
    .then(update(3))
    .then(removeLeastRecentOutside(1))
    .expect(removed == [{ key: 0, tag: 0 }])
    .then(removeMostRecentWithin(1))
    .expect(removed == [{ key: 3, tag: 0 }])
    .then(removeLeastRecentOutside(2))
    .expect(removed == [])
    .then(update(0))
    .then(removeMostRecentWithin(0))
    .expect(removed == [])
    .then(removeLeastRecentOutside(3))
    .expect(removed == [])
    .then(removeMostRecentWithin(3))
    .expect(invariant and order == [] and removed == [{ key: 0, tag: 0 }, { key: 2, tag: 0 }, { key: 1, tag: 0 }])

  // Count removals clip at either end: a skip past the end removes nothing, zero removes
  // nothing, and a count past the end removes what is left.
  run countClippingTest = init
    .then(update(0))
    .then(update(1))
    .then(update(2))
    .then(update(3))
    .then(removeLeastRecentSkipping(2, 4))
    .expect(removed == [])
    .then(removeMostRecentSkipping(2, 5))
    .expect(removed == [])
    .then(removeLeastRecent(0))
    .expect(removed == [])
    .then(removeMostRecentSkipping(5, 1))
    .expect(removed == [{ key: 2, tag: 0 }, { key: 1, tag: 0 }, { key: 0, tag: 0 }])
    .then(update(4))
    .then(removeLeastRecentSkipping(3, 1))
    .expect(removed == [{ key: 4, tag: 0 }])
    .then(removeMostRecent(1))
    .expect(invariant and order == [] and removed == [{ key: 3, tag: 0 }])
}
