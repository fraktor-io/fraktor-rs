// SPDX-License-Identifier: Apache-2.0
// spec-kind: boundary
// spec-version: 0.2.0
//
// What `SegmentedRecencyList` promises to the eviction policies inside the crates: it orders values by
// recency in several segments, from the lowest to the highest protected one, and gives back the least
// recent values that are over its limits or, with a clock, that were not updated for some time.
//
// A new value enters the lowest segment. An update moves a value to the most recent end of the next
// segment, and a protected segment that is then over its limit sends its least recent values one
// segment down. An eviction looks at the total limit only: it first brings every protected segment
// under its limit, from the highest down, and then takes the least recent values of the lowest one. New
// limits do nothing until the next update or eviction. With a clock, one overall list orders the
// values by their last update, whatever their segment is. A value stamped exactly `now - window` stays.
//
// `SegmentedRecencyList` is `private[pekko]` in Pekko and `pub(crate)` in the kernel, so the replay runs
// inside the crate:
// crates/actor/kernel/src/kernel/collections/segmented_recency_list/segmented_recency_list_mbt_test.rs.
// The spec leaves out `remove`, `leastRecent` and `removeLeastRecent`, which no caller in the kernel
// needs and the kernel's list does not have.
//
// | spec | Rust |
// |---|---|
// | `initWith` | `empty` without a clock, `new` with one |
// | `update` | `update` |
// | `updateLimits` | `update_limits` |
// | `evictOverLimit` | `remove_least_recent_over_limit` |
// | `advanceTime` | the clock of the list advances |
// | `expire` | `remove_overall_least_recent_outside` |
// | `state.segments` | `least_to_most_recent_of`, `len_of`, `len`, `is_empty`, `contains` |
// | `state.removed` | what the last call returned |
//
// `state.touches` is private to the list. A replay sees a wrong overall order at the next `expire`.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: actor/src/main/scala/org/apache/pekko/util/SegmentedRecencyList.scala:51-188
// spec: actor-tests/src/test/scala/org/apache/pekko/util/SegmentedRecencyListSpec.scala:23-149
// Differences: none.
module segmented_recency_list_rules {
  // fraktor-added: the keys of each segment, from the lowest segment and the least recent key on.
  type Segments = List[List[int]]

  // fraktor-added: a key and the time of its last update.
  type Touch = { key: int, at: int }

  // fraktor-added: the limits and the keys of the segments, the overall order when the clock is enabled, the values
  // that the last operation returned, and whether that operation did what Pekko's does.
  type Contract = {
    limits: List[int], segments: Segments, touches: List[Touch],
    clockEnabled: bool, now: int, removed: List[int], operationIsRight: bool,
  }

  // fraktor-added: every key, from the lowest segment on.
  pure def members(segments: Segments): List[int] =
    segments.foldl([], (values, segment) => values.concat(segment))

  // fraktor-added: the set of keys.
  pure def keySet(values: List[int]): Set[int] =
    values.foldl(Set(), (seen, key) => seen.union(Set(key)))

  // fraktor-added: the keys of the overall order.
  pure def touchKeys(touches: List[Touch]): List[int] =
    touches.foldl([], (values, touch) => values.append(touch.key))

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/util/SegmentedRecencyList.scala:76-78
  pure def holdsEachValueOnce(c: Contract): bool =
    members(c.segments).length() == keySet(members(c.segments)).size()

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/util/SegmentedRecencyList.scala:57-66
  pure def hasASegmentForEachLimit(c: Contract): bool = c.segments.length() == c.limits.length()

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/util/SegmentedRecencyList.scala:143-146
  pure def overallOrderHoldsTheSameValues(c: Contract): bool = {
    val touched = touchKeys(c.touches)
    if (c.clockEnabled) {
      touched.length() == members(c.segments).length() and keySet(touched) == keySet(members(c.segments))
    } else touched == []
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/util/SegmentedRecencyList.scala:181-187
  pure def aRemovedValueIsGone(c: Contract): bool = {
    val held = keySet(members(c.segments))
    c.removed.select(key => held.contains(key)) == []
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/util/SegmentedRecencyList.scala:51-188
  pure def contractHolds(c: Contract): bool = and {
    holdsEachValueOnce(c),
    hasASegmentForEachLimit(c),
    overallOrderHoldsTheSameValues(c),
    aRemovedValueIsGone(c),
    c.operationIsRight,
  }
}

module segmented_recency_list_boundary {
  import segmented_recency_list_rules.*

  // fraktor-added: bound of the values in a walk.
  pure val KEYS = Set(0, 1)

  // fraktor-added: bound of the expiry windows, and of the times of the last updates in a start.
  pure val TIMES = Set(0, 1)

  // fraktor-added: the limits of a start, with two and with four segments.
  pure val START_LIMITS = Set([2, 1], [0, 0], [1, 1, 1, 1])

  // fraktor-added: the segment of a value in a start, or -1 when the list does not hold it.
  pure val START_LEVELS = Set(-1, 0, 1, 2, 3)

  // fraktor-added: the state of the contract, of which the replay compares the segments and the removed values.
  type State = {
    limits: List[int], segments: Segments, touches: List[Touch],
    clockEnabled: bool, now: int, removed: List[int], operationIsRight: bool,
  }

  // fraktor-added: the step that a replay plays, with its arguments. No replay plays `Placed`.
  type Action =
    | Init({ clockEnabled: bool, limits: List[int] })
    | Placed
    | Update({ key: int })
    | UpdateLimits({ limits: List[int] })
    | EvictOverLimit
    | AdvanceTime({ seconds: int })
    | Expire({ window: int })

  // fraktor-added: the one state variable.
  var state: State

  // fraktor-added: names the step for the replay.
  var lastAction: Action

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/util/SegmentedRecencyList.scala:54-74
  pure def initial(clockEnabled: bool, limits: List[int]): State = {
    limits: limits, segments: limits.foldl([], (segments, _) => segments.append([])),
    touches: [], clockEnabled: clockEnabled, now: 0, removed: [], operationIsRight: true,
  }

  // fraktor-added: the segment of a key, or -1.
  pure def levelOf(segments: Segments, key: int): int =
    segments.foldl((0, -1), (scan, segment) =>
      (scan._1 + 1, if (segment.foldl(false, (found, value) => found or value == key)) scan._1 else scan._2))._2

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/util/SegmentedRecencyList.scala:136
  pure def excess(valueCount: int, limit: int): int = if (valueCount > limit) valueCount - limit else 0

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/util/SegmentedRecencyList.scala:135-138
  pure def adjust(segments: Segments, limits: List[int], level: int): Segments = {
    val protected = segments[level]
    val count = excess(protected.length(), limits[level])
    val demoted = protected.slice(0, count)
    val kept = protected.slice(count, protected.length())
    segments.replaceAt(level, kept).replaceAt(level - 1, segments[level - 1].concat(demoted))
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/util/SegmentedRecencyList.scala:132-133
  pure def adjustProtectedLevels(s: State): Segments =
    [3, 2, 1].foldl(s.segments, (segments, level) =>
      if (level < segments.length()) adjust(segments, s.limits, level) else segments)

  // fraktor-added: where an update puts a key, and whether it is a promotion.
  pure def goalOf(s: State, key: int): { level: int, promotes: bool } = {
    val source = levelOf(s.segments, key)
    val highest = s.segments.length() - 1
    { level: if (source == highest) highest else source + 1, promotes: source >= 0 and source != highest }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/util/SegmentedRecencyList.scala:149-155
  pure def placed(s: State, key: int): Segments = {
    val level = goalOf(s, key).level
    val left = s.segments.foldl([], (rows, segment) => rows.append(segment.select(value => value != key)))
    left.replaceAt(level, left[level].append(key))
  }

  // fraktor-added: the state after an update that left the keys in `segments`.
  pure def updatedTo(s: State, key: int, segments: Segments): State = {
    val goal = goalOf(s, key)
    val before = placed(s, key)
    val withKey = before[goal.level]
    val held = members(s.segments).length() + (if (levelOf(s.segments, key) < 0) 1 else 0)
    val keepsTheOrder = if (goal.promotes) {
      val kept = segments[goal.level]
      val lower = segments[goal.level - 1]
      val demoted = lower.slice(before[goal.level - 1].length(), lower.length())
      demoted.concat(kept) == withKey
        and kept.length() == withKey.length() - excess(withKey.length(), s.limits[goal.level])
    } else segments[goal.level] == withKey
    {
      ...s,
      segments: segments,
      touches: if (s.clockEnabled) s.touches.select(touch => touch.key != key).append({ key: key, at: s.now }) else [],
      removed: [],
      operationIsRight: keepsTheOrder and members(segments).length() == held,
    }
  }

  // fraktor-added: the state after an eviction that found the keys in `adjusted`.
  pure def evictedFrom(s: State, adjusted: Segments): State = {
    val total = s.limits.foldl(0, (sum, limit) => sum + limit)
    val count = excess(members(s.segments).length(), total)
    val available = adjusted[0].length()
    val cut = if (count < available) count else available
    val removed = adjusted[0].slice(0, cut)
    val segments = adjusted.replaceAt(0, adjusted[0].slice(cut, available))
    val gone = keySet(removed)
    if (count == 0) { ...s, removed: [], operationIsRight: true } else {
      ...s,
      segments: segments,
      touches: s.touches.select(touch => not(gone.contains(touch.key))),
      removed: removed,
      operationIsRight: and {
        removed.length() == count,
        members(segments).length() == total,
        segments.indices().exclude(Set(0)).forall(i => segments[i].length() <= s.limits[i]),
      },
    }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/util/SegmentedRecencyList.scala:121-125
  pure def expiredKeys(s: State, window: int): List[int] =
    touchKeys(s.touches.select(touch => touch.at < s.now - window))

  // fraktor-added: the state after an expiry that returned `removed`.
  pure def expiredTo(s: State, window: int, removed: List[int]): State = {
    val gone = keySet(removed)
    val touches = s.touches.select(touch => not(gone.contains(touch.key)))
    {
      ...s,
      segments: s.segments.foldl([], (rows, segment) => rows.append(segment.select(key => not(gone.contains(key))))),
      touches: touches,
      removed: removed,
      operationIsRight: and {
        removed.concat(touchKeys(touches)) == touchKeys(s.touches),
        touches.select(touch => touch.at < s.now - window) == [],
        s.touches.select(touch => touch.at >= s.now - window).length() == touches.length(),
      },
    }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/util/SegmentedRecencyListSpec.scala:25-33
  pure def shows(s: State, segments: Segments, removed: List[int]): bool =
    contractHolds(s) and s.segments == segments and s.removed == removed

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/util/SegmentedRecencyList.scala:26-33
  action initWith(clockEnabled: bool, limits: List[int]): bool = all {
    state' = initial(clockEnabled, limits),
    lastAction' = Init({ clockEnabled: clockEnabled, limits: limits }),
  }

  // The segments and the overall order can differ after a demotion.
  // fraktor-added: a start from every placement of two keys, also from the ones that new limits leave behind.
  action initTwoKeys: bool = {
    nondet limits = START_LIMITS.oneOf()
    nondet firstLevel = START_LEVELS.oneOf()
    nondet secondLevel = START_LEVELS.oneOf()
    nondet firstAt = TIMES.oneOf()
    nondet secondAt = TIMES.oneOf()
    nondet clockEnabled = Set(true, false).oneOf()
    val levels = [firstLevel, secondLevel]
    val order = [0, 1]
    val first = { key: 0, at: firstAt }
    val second = { key: 1, at: secondAt }
    val byTime = if (firstAt <= secondAt) [first, second] else [second, first]
    all {
      firstLevel < limits.length(),
      secondLevel < limits.length(),
      state' = {
        ...initial(clockEnabled, limits),
        segments: [0, 1, 2, 3].slice(0, limits.length()).foldl([], (rows, i) =>
          rows.append(order.select(key => levels[key] == i))),
        touches: if (clockEnabled) byTime.select(touch => levels[touch.key] >= 0) else [],
        now: 1,
      },
      lastAction' = Placed,
    }
  }

  // fraktor-added: the start before the last eviction of `deferredLimitsTest`, where every segment is adjusted.
  action initCascade: bool = all {
    state' = { ...initial(false, [4, 0, 0, 0]), segments: [[3, 4], [1, 2], [], [0]] },
    lastAction' = Placed,
  }

  // fraktor-added: every start that the check begins from.
  action init: bool = any {
    initTwoKeys,
    initCascade,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/util/SegmentedRecencyList.scala:82-89
  action update(key: int): bool = {
    val goal = goalOf(state, key)
    val before = placed(state, key)
    all {
      state' = updatedTo(state, key, if (goal.promotes) adjust(before, state.limits, goal.level) else before),
      lastAction' = Update({ key: key }),
    }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/util/SegmentedRecencyList.scala:127-130
  action updateLimits(limits: List[int]): bool = all {
    limits.length() == state.limits.length(),
    state' = { ...state, limits: limits, removed: [], operationIsRight: true },
    lastAction' = UpdateLimits({ limits: limits }),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/util/SegmentedRecencyList.scala:107-114
  action evictOverLimit: bool = all {
    state' = evictedFrom(state, adjustProtectedLevels(state)),
    lastAction' = EvictOverLimit,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/util/TestClock.scala:25
  action advanceTime(seconds: int): bool = all {
    state.clockEnabled,
    state' = { ...state, now: state.now + seconds, removed: [], operationIsRight: true },
    lastAction' = AdvanceTime({ seconds: seconds }),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/util/SegmentedRecencyList.scala:121-125
  action expire(window: int): bool = all {
    state.clockEnabled,
    state' = expiredTo(state, window, expiredKeys(state, window)),
    lastAction' = Expire({ window: window }),
  }

  // fraktor-added: next-state relation of the model.
  action step: bool = {
    nondet key = KEYS.oneOf()
    nondet window = TIMES.oneOf()
    any {
      update(key),
      updateLimits(if (state.limits.length() == 2) [0, 0] else [0, 0, 0, 0]),
      evictOverLimit,
      advanceTime(1),
      expire(window),
    }
  }

  // fraktor-added: negative control, a segment over its limit sends its most recent values down.
  action mutantUpdateDemotesTheNewest(key: int): bool = {
    val goal = goalOf(state, key)
    val before = placed(state, key)
    val split = before[goal.level].length() - excess(before[goal.level].length(), state.limits[goal.level])
    val demoted = before[goal.level].slice(split, before[goal.level].length())
    all {
      goal.promotes,
      state' = updatedTo(state, key, before
        .replaceAt(goal.level, before[goal.level].slice(0, split))
        .replaceAt(goal.level - 1, before[goal.level - 1].concat(demoted))),
      lastAction' = Update({ key: key }),
    }
  }

  // fraktor-added: negative control, an eviction leaves the protected segments over their limits.
  action mutantEvictSkipsTheRebalance: bool = all {
    state' = evictedFrom(state, state.segments),
    lastAction' = EvictOverLimit,
  }

  // fraktor-added: negative control, an expiry returns the most recent of the expired values first.
  action mutantExpireReversesTheOrder(window: int): bool = all {
    state' = expiredTo(state, window, expiredKeys(state, window).foldl([], (out, key) => [key].concat(out))),
    lastAction' = Expire({ window: window }),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/util/SegmentedRecencyList.scala:51-188
  val invariant: bool = contractHolds(state)

  // The keys 0 to 15 stand for "a" to "p".
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/util/SegmentedRecencyListSpec.scala:37-65
  run twoSegmentsTest = initWith(false, [2, 3]).expect(shows(state, [[], []], []))
    .then(update(0)).then(update(1)).then(update(2)).then(update(3)).then(update(4)).then(update(5))
    .expect(shows(state, [[0, 1, 2, 3, 4, 5], []], []))
    .then(evictOverLimit).expect(shows(state, [[1, 2, 3, 4, 5], []], [0]))
    .then(update(0)).then(update(1)).then(update(2)).then(update(3))
    .expect(shows(state, [[4, 5, 0], [1, 2, 3]], []))
    .then(evictOverLimit).expect(shows(state, [[5, 0], [1, 2, 3]], [4]))
    .then(update(0)).expect(shows(state, [[5, 1], [2, 3, 0]], []))
    .then(evictOverLimit).expect(shows(state, [[5, 1], [2, 3, 0]], []))
    .then(update(0)).then(update(1)).then(update(2)).then(update(3)).then(update(4)).then(update(5)).then(update(6))
    .expect(shows(state, [[0, 4, 1, 6], [2, 3, 5]], []))
    .then(evictOverLimit).expect(shows(state, [[1, 6], [2, 3, 5]], [0, 4]))

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/util/SegmentedRecencyListSpec.scala:67-98
  run fourSegmentsTest = initWith(false, [4, 3, 2, 1]).expect(shows(state, [[], [], [], []], []))
    .then(update(0)).then(update(1)).then(update(2)).then(update(3)).then(update(4)).then(update(5))
    .expect(shows(state, [[0, 1, 2, 3, 4, 5], [], [], []], []))
    .then(evictOverLimit).expect(shows(state, [[0, 1, 2, 3, 4, 5], [], [], []], []))
    .then(update(6)).then(update(7)).then(update(8)).then(update(9)).then(update(10)).then(update(11))
    .expect(shows(state, [[0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11], [], [], []], []))
    .then(evictOverLimit).expect(shows(state, [[2, 3, 4, 5, 6, 7, 8, 9, 10, 11], [], [], []], [0, 1]))
    .then(update(1)).then(update(3)).then(update(5)).then(update(7)).then(update(9)).then(update(11))
    .expect(shows(state, [[2, 4, 6, 8, 10, 1, 3, 5], [7, 9, 11], [], []], []))
    .then(update(7)).then(update(8)).then(update(9)).then(update(10)).then(update(11)).then(update(12))
    .expect(shows(state, [[2, 4, 6, 1, 3, 5, 12], [8, 10, 7], [9, 11], []], []))
    .then(evictOverLimit).expect(shows(state, [[6, 1, 3, 5, 12], [8, 10, 7], [9, 11], []], [2, 4]))
    .then(update(9)).then(update(10)).then(update(11)).then(update(12)).then(update(13)).then(update(14))
    .then(update(15))
    .expect(shows(state, [[6, 1, 3, 5, 13, 14, 15], [8, 7, 12], [10, 9], [11]], []))
    .then(evictOverLimit).expect(shows(state, [[5, 13, 14, 15], [8, 7, 12], [10, 9], [11]], [6, 1, 3]))

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/util/SegmentedRecencyListSpec.scala:100-120
  run updatedLimitsTest = initWith(false, [2, 8]).expect(shows(state, [[], []], []))
    .then(update(0)).then(update(1)).then(update(2)).then(update(3)).then(update(4)).then(update(5))
    .then(update(6)).then(update(7)).then(update(8)).then(update(9)).then(update(10)).then(update(11))
    .expect(shows(state, [[0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11], []], []))
    .then(update(0)).then(update(1)).then(update(2)).then(update(3)).then(update(4)).then(update(5))
    .then(update(6)).then(update(7)).then(update(8)).then(update(9)).then(update(10)).then(update(11))
    .expect(shows(state, [[0, 1, 2, 3], [4, 5, 6, 7, 8, 9, 10, 11]], []))
    .then(evictOverLimit).expect(shows(state, [[2, 3], [4, 5, 6, 7, 8, 9, 10, 11]], [0, 1]))
    .then(updateLimits([1, 4])).expect(shows(state, [[2, 3], [4, 5, 6, 7, 8, 9, 10, 11]], []))
    .then(evictOverLimit).expect(shows(state, [[7], [8, 9, 10, 11]], [2, 3, 4, 5, 6]))

  // A value stamped exactly at the cutoff stays, also among equal stamps.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/util/SegmentedRecencyListSpec.scala:122-147
  run overallRecencyTest = initWith(true, [5, 5]).expect(shows(state, [[], []], []))
    .then(advanceTime(1))
    .then(update(0)).then(update(1)).then(update(2)).then(update(3)).then(update(4)).then(update(5)).then(update(6))
    .expect(shows(state, [[0, 1, 2, 3, 4, 5, 6], []], []))
    .then(advanceTime(1))
    .then(update(0)).then(update(1)).then(update(2)).then(update(3)).then(update(4)).then(update(5)).then(update(6))
    .expect(shows(state, [[0, 1], [2, 3, 4, 5, 6]], []))
    .then(advanceTime(1))
    .then(update(7)).then(update(8)).then(update(9)).then(update(10)).then(update(9)).then(update(10))
    .expect(shows(state, [[0, 1, 7, 8, 2, 3], [4, 5, 6, 9, 10]], []))
    .then(advanceTime(1))
    .then(update(11)).then(update(12)).then(update(13)).then(update(13)).then(update(14))
    .expect(shows(state, [[0, 1, 7, 8, 2, 3, 11, 12, 4, 14], [5, 6, 9, 10, 13]], []))
    .then(advanceTime(1))
    .then(expire(2)).expect(shows(state, [[7, 8, 11, 12, 14], [9, 10, 13]], [0, 1, 2, 3, 4, 5, 6]))
    .then(expire(6)).expect(shows(state, [[7, 8, 11, 12, 14], [9, 10, 13]], []))

  // New limits can leave protected segments over their limits.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/util/SegmentedRecencyList.scala:107-138
  run deferredLimitsTest = initWith(false, [1, 1, 1, 1])
    .then(update(0)).then(update(0)).then(update(0)).then(update(0))
    .then(update(1)).then(update(1)).then(update(1))
    .then(update(2)).then(update(2)).then(update(3))
    .then(updateLimits([4, 0, 0, 0])).expect(shows(state, [[3], [2], [1], [0]], []))
    .then(evictOverLimit).expect(shows(state, [[3], [2], [1], [0]], []))
    .then(update(0)).expect(shows(state, [[3], [2], [1], [0]], []))
    .then(update(2)).expect(shows(state, [[3], [1, 2], [], [0]], []))
    .then(update(4))
    .then(evictOverLimit).expect(shows(state, [[4, 1, 2, 0], [], [], []], [3]))

  // fraktor-added: the replay rejects its last step.
  run mutantUpdateDemotesTheNewestTest = initWith(false, [2, 3]).expect(shows(state, [[], []], []))
    .then(update(0)).then(update(1)).then(update(2)).then(update(3)).then(update(4)).then(update(5))
    .expect(shows(state, [[0, 1, 2, 3, 4, 5], []], []))
    .then(evictOverLimit).expect(shows(state, [[1, 2, 3, 4, 5], []], [0]))
    .then(update(0)).then(update(1)).then(update(2)).then(update(3))
    .expect(shows(state, [[4, 5, 0], [1, 2, 3]], []))
    .then(evictOverLimit).expect(shows(state, [[5, 0], [1, 2, 3]], [4]))
    .then(mutantUpdateDemotesTheNewest(0)).expect(not(invariant))

  // fraktor-added: the replay rejects its last step.
  run mutantEvictSkipsTheRebalanceTest = initWith(false, [1, 1, 1, 1])
    .then(update(0)).then(update(0)).then(update(0)).then(update(0))
    .then(update(1)).then(update(1)).then(update(1))
    .then(update(2)).then(update(2)).then(update(3))
    .then(updateLimits([4, 0, 0, 0])).expect(shows(state, [[3], [2], [1], [0]], []))
    .then(evictOverLimit).expect(shows(state, [[3], [2], [1], [0]], []))
    .then(update(0)).expect(shows(state, [[3], [2], [1], [0]], []))
    .then(update(2)).expect(shows(state, [[3], [1, 2], [], [0]], []))
    .then(update(4))
    .then(mutantEvictSkipsTheRebalance).expect(not(invariant))

  // fraktor-added: the replay rejects its last step.
  run mutantExpireReversesTheOrderTest = initWith(true, [5, 5]).expect(shows(state, [[], []], []))
    .then(advanceTime(1))
    .then(update(0)).then(update(1)).then(update(2)).then(update(3)).then(update(4)).then(update(5)).then(update(6))
    .expect(shows(state, [[0, 1, 2, 3, 4, 5, 6], []], []))
    .then(advanceTime(1))
    .then(update(0)).then(update(1)).then(update(2)).then(update(3)).then(update(4)).then(update(5)).then(update(6))
    .expect(shows(state, [[0, 1], [2, 3, 4, 5, 6]], []))
    .then(advanceTime(1))
    .then(update(7)).then(update(8)).then(update(9)).then(update(10)).then(update(9)).then(update(10))
    .expect(shows(state, [[0, 1, 7, 8, 2, 3], [4, 5, 6, 9, 10]], []))
    .then(advanceTime(1))
    .then(update(11)).then(update(12)).then(update(13)).then(update(13)).then(update(14))
    .expect(shows(state, [[0, 1, 7, 8, 2, 3, 11, 12, 4, 14], [5, 6, 9, 10, 13]], []))
    .then(advanceTime(1))
    .then(mutantExpireReversesTheOrder(2)).expect(not(invariant))
}
