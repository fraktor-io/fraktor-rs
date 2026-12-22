// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// Pekko v2.0.0, actor/src/main/scala/org/apache/pekko/util/SegmentedRecencyList.scala:107-186.
// Segments order placements. With a clock, the overall list orders updates, including ties.
// The two- and four-level cases keep the same number of nonnegative limits on resize.
module segmented_recency_list {
  type Segments = List[List[int]]
  type Touch = { key: int, at: int }
  type State = {
    limits: List[int], segments: Segments, touches: List[Touch],
    clockEnabled: bool, now: int, removed: List[int],
  }

  var state: State
  var lastOperationValid: bool

  pure def members(segments: Segments): List[int] =
    segments.foldl([], (values, segment) => values.concat(segment))

  pure def keySet(values: List[int]): Set[int] =
    values.foldl(Set(), (seen, key) => seen.union(Set(key)))

  pure def touchKeys(touches: List[Touch]): List[int] =
    touches.foldl([], (values, touch) => values.append(touch.key))

  pure def levelOf(segments: Segments, key: int): int =
    segments.foldl((0, -1), (scan, segment) =>
      (scan._1 + 1, if (segment.foldl(false, (found, value) => found or value == key)) scan._1 else scan._2))._2

  pure def excess(valueCount: int, limit: int): int = if (valueCount > limit) valueCount - limit else 0

  pure def adjust(segments: Segments, limits: List[int], level: int): Segments = {
    val protected = segments[level]
    val count = excess(protected.length(), limits[level])
    val demoted = protected.slice(0, count)
    val kept = protected.slice(count, protected.length())
    segments.replaceAt(level, kept).replaceAt(level - 1, segments[level - 1].concat(demoted))
  }

  pure def without(st: State, removed: List[int]): State = {
    val values = keySet(removed)
    val segments = st.segments.foldl([], (result, segment) =>
      result.append(segment.select(key => not(values.contains(key)))))
    { ...st, segments: segments, touches: st.touches.select(touch => not(values.contains(touch.key))), removed: removed }
  }

  action initWith(clockEnabled: bool, limits: List[int]): bool = all {
    state' = {
      limits: limits, segments: limits.foldl([], (segments, _) => segments.append([])),
      touches: [], clockEnabled: clockEnabled, now: 0, removed: [],
    },
    lastOperationValid' = true,
  }

  action update(key: int): bool = {
    val source = levelOf(state.segments, key)
    val highest = state.segments.length() - 1
    val target = if (source == highest) highest else source + 1
    val oldTarget = state.segments[target].select(value => value != key)
    val withKey = oldTarget.append(key)
    val withoutKey = if (source < 0) state.segments else
      state.segments.replaceAt(source, state.segments[source].select(value => value != key))
    val placed = withoutKey.replaceAt(target, withKey)
    val promoted = source >= 0 and source != target
    val after = if (promoted) adjust(placed, state.limits, target) else placed
    val recent = state.touches.select(touch => touch.key != key).append({ key: key, at: state.now })
    val expectedSize = members(state.segments).length() + (if (source < 0) 1 else 0)
    val respectsPlacement = if (promoted) {
      val kept = after[target]
      val demoted = after[target - 1].slice(placed[target - 1].length(), after[target - 1].length())
      demoted.concat(kept) == withKey and kept.length() == withKey.length() - excess(withKey.length(), state.limits[target])
    } else after[target] == withKey
    all {
      state' = { ...state, segments: after, touches: if (state.clockEnabled) recent else [], removed: [] },
      lastOperationValid' = (respectsPlacement and members(after).length() == expectedSize),
    }
  }

  // Limits change immediately, but updating them alone never moves or removes values.
  action updateLimits(limits: List[int]): bool = all {
    limits.length() == state.limits.length(),
    state' = { ...state, limits: limits, removed: [] },
    lastOperationValid' = true,
  }

  action evictOverLimit: bool = {
    val total = state.limits.foldl(0, (sum, limit) => sum + limit)
    val count = excess(members(state.segments).length(), total)
    val adjusted = [3, 2, 1].foldl(state.segments, (segments, level) =>
      if (level < segments.length()) adjust(segments, state.limits, level) else segments)
    val available = adjusted[0].length()
    val cut = if (count < available) count else available
    val removed = adjusted[0].slice(0, cut)
    val kept = adjusted[0].slice(cut, available)
    val evicted = keySet(removed)
    val after = if (count == 0) { ...state, removed: [] } else {
      ...state, segments: adjusted.replaceAt(0, kept), removed: removed,
      touches: state.touches.select(touch => not(evicted.contains(touch.key))),
    }
    all {
      state' = after,
      lastOperationValid' = if (count == 0) after.segments == state.segments else all {
        removed.length() == count,
        members(after.segments).length() == total,
        removed.concat(after.segments[0]) == adjusted[0],
        after.limits.indices().exclude(Set(0)).forall(i => after.segments[i].length() <= after.limits[i]),
      },
    }
  }

  action advanceTime(seconds: int): bool = all {
    state.clockEnabled,
    state' = { ...state, now: state.now + seconds, removed: [] },
    lastOperationValid' = true,
  }

  action expire(window: int): bool = {
    val cutoff = state.now - window
    val expired = touchKeys(state.touches.select(touch => touch.at < cutoff))
    val removed = expired
    val after = without(state, removed)
    all {
      state.clockEnabled,
      state' = after,
      lastOperationValid' = all {
        removed.concat(touchKeys(after.touches)) == touchKeys(state.touches),
        after.touches.select(touch => touch.at < cutoff) == [],
        state.touches.select(touch => touch.at >= cutoff).length() == after.touches.length(),
      },
    }
  }

  // Check one operation from every two-key placement, including states after a deferred resize.
  // Segment order and overall update order can differ after a demotion.
  action initTwoKeys: bool = {
    nondet limits = Set([2, 1], [2, 0], [0, 0], [1, 1, 1, 1], [4, 0, 0, 0], [0, 0, 0, 0]).oneOf()
    nondet firstLevel = Set(-1, 0, 1, 2, 3).oneOf()
    nondet secondLevel = Set(-1, 0, 1, 2, 3).oneOf()
    nondet firstPlaced = Set(true, false).oneOf()
    nondet firstTouched = Set(true, false).oneOf()
    nondet firstAt = Set(0, 1, 2).oneOf()
    nondet secondAt = Set(0, 1, 2).oneOf()
    nondet clockEnabled = Set(true, false).oneOf()
    val placements = [firstLevel, secondLevel]
    val order = if (firstPlaced) [0, 1] else [1, 0]
    val first = { key: 0, at: firstAt }
    val second = { key: 1, at: secondAt }
    val byTime = if (firstAt < secondAt or (firstAt == secondAt and firstTouched)) [first, second] else [second, first]
    val n = limits.length()
    val segments = [0, 1, 2, 3].slice(0, n).foldl([], (rows, i) => rows.append(order.select(key => placements[key] == i)))
    all {
      firstLevel < n,
      secondLevel < n,
      state' = {
        limits: limits, segments: segments, clockEnabled: clockEnabled, now: 2, removed: [],
        touches: if (clockEnabled) byTime.select(touch => placements[touch.key] >= 0) else [],
      },
      lastOperationValid' = true,
    }
  }

  // The state just before the final eviction in deferredLimitsTest also exercises a cascade.
  action init = any {
    initTwoKeys,
    all {
      state' = {
        limits: [4, 0, 0, 0], segments: [[3, 4], [1, 2], [], [0]],
        touches: [], clockEnabled: false, now: 0, removed: [],
      },
      lastOperationValid' = true,
    },
  }

  action step = {
    nondet key = Set(0, 1).oneOf()
    nondet window = Set(0, 1, 2).oneOf()
    any {
      update(key),
      updateLimits(if (state.limits.length() == 2) [0, 0] else [0, 0, 0, 0]),
      evictOverLimit,
      advanceTime(1),
      expire(window),
    }
  }

  val membershipAndSize = {
    val values = members(state.segments)
    val seen = keySet(values)
    val touched = touchKeys(state.touches)
    all {
      values.length() == seen.size(),
      state.segments.length() == state.limits.length(),
      if (state.clockEnabled) touched.length() == values.length() and keySet(touched) == seen else touched == [],
      state.removed.select(key => seen.contains(key)) == [],
    }
  }

  val invariant = membershipAndSize and lastOperationValid

  def shows(segments: Segments, removed: List[int]): bool =
    invariant and state.segments == segments and state.removed == removed

  // Actor-tests SegmentedRecencyListSpec.scala:37-98. Keys 0 through 15 stand for a through p.
  run twoSegmentsTest = initWith(false, [2, 3]).expect(shows([[], []], []))
    .then(update(0)).then(update(1)).then(update(2)).then(update(3)).then(update(4)).then(update(5))
    .expect(shows([[0, 1, 2, 3, 4, 5], []], []))
    .then(evictOverLimit).expect(shows([[1, 2, 3, 4, 5], []], [0]))
    .then(update(0)).then(update(1)).then(update(2)).then(update(3))
    .expect(shows([[4, 5, 0], [1, 2, 3]], []))
    .then(evictOverLimit).expect(shows([[5, 0], [1, 2, 3]], [4]))
    .then(update(0)).expect(shows([[5, 1], [2, 3, 0]], []))
    .then(evictOverLimit).expect(shows([[5, 1], [2, 3, 0]], []))
    .then(update(0)).then(update(1)).then(update(2)).then(update(3)).then(update(4)).then(update(5)).then(update(6))
    .expect(shows([[0, 4, 1, 6], [2, 3, 5]], []))
    .then(evictOverLimit).expect(shows([[1, 6], [2, 3, 5]], [0, 4]))

  run fourSegmentsTest = initWith(false, [4, 3, 2, 1]).expect(shows([[], [], [], []], []))
    .then(update(0)).then(update(1)).then(update(2)).then(update(3)).then(update(4)).then(update(5))
    .expect(shows([[0, 1, 2, 3, 4, 5], [], [], []], []))
    .then(evictOverLimit).expect(shows([[0, 1, 2, 3, 4, 5], [], [], []], []))
    .then(update(6)).then(update(7)).then(update(8)).then(update(9)).then(update(10)).then(update(11))
    .expect(shows([[0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11], [], [], []], []))
    .then(evictOverLimit).expect(shows([[2, 3, 4, 5, 6, 7, 8, 9, 10, 11], [], [], []], [0, 1]))
    .then(update(1)).then(update(3)).then(update(5)).then(update(7)).then(update(9)).then(update(11))
    .expect(shows([[2, 4, 6, 8, 10, 1, 3, 5], [7, 9, 11], [], []], []))
    .then(update(7)).then(update(8)).then(update(9)).then(update(10)).then(update(11)).then(update(12))
    .expect(shows([[2, 4, 6, 1, 3, 5, 12], [8, 10, 7], [9, 11], []], []))
    .then(evictOverLimit).expect(shows([[6, 1, 3, 5, 12], [8, 10, 7], [9, 11], []], [2, 4]))
    .then(update(9)).then(update(10)).then(update(11)).then(update(12)).then(update(13)).then(update(14)).then(update(15))
    .expect(shows([[6, 1, 3, 5, 13, 14, 15], [8, 7, 12], [10, 9], [11]], []))
    .then(evictOverLimit).expect(shows([[5, 13, 14, 15], [8, 7, 12], [10, 9], [11]], [6, 1, 3]))

  // SegmentedRecencyListSpec.scala:100-120.
  run updatedLimitsTest = initWith(false, [2, 8]).expect(shows([[], []], []))
    .then(update(0)).then(update(1)).then(update(2)).then(update(3)).then(update(4)).then(update(5))
    .then(update(6)).then(update(7)).then(update(8)).then(update(9)).then(update(10)).then(update(11))
    .expect(shows([[0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11], []], []))
    .then(update(0)).then(update(1)).then(update(2)).then(update(3)).then(update(4)).then(update(5))
    .then(update(6)).then(update(7)).then(update(8)).then(update(9)).then(update(10)).then(update(11))
    .expect(shows([[0, 1, 2, 3], [4, 5, 6, 7, 8, 9, 10, 11]], []))
    .then(evictOverLimit).expect(shows([[2, 3], [4, 5, 6, 7, 8, 9, 10, 11]], [0, 1]))
    .then(updateLimits([1, 4])).expect(shows([[2, 3], [4, 5, 6, 7, 8, 9, 10, 11]], []))
    .then(evictOverLimit).expect(shows([[7], [8, 9, 10, 11]], [2, 3, 4, 5, 6]))

  // SegmentedRecencyListSpec.scala:122-147. The cutoff is strict, even for equal timestamps.
  run overallRecencyTest = initWith(true, [5, 5]).expect(shows([[], []], []))
    .then(advanceTime(1))
    .then(update(0)).then(update(1)).then(update(2)).then(update(3)).then(update(4)).then(update(5)).then(update(6))
    .expect(shows([[0, 1, 2, 3, 4, 5, 6], []], []))
    .then(advanceTime(1))
    .then(update(0)).then(update(1)).then(update(2)).then(update(3)).then(update(4)).then(update(5)).then(update(6))
    .expect(shows([[0, 1], [2, 3, 4, 5, 6]], []))
    .then(advanceTime(1))
    .then(update(7)).then(update(8)).then(update(9)).then(update(10)).then(update(9)).then(update(10))
    .expect(shows([[0, 1, 7, 8, 2, 3], [4, 5, 6, 9, 10]], []))
    .then(advanceTime(1))
    .then(update(11)).then(update(12)).then(update(13)).then(update(13)).then(update(14))
    .expect(shows([[0, 1, 7, 8, 2, 3, 11, 12, 4, 14], [5, 6, 9, 10, 13]], []))
    .then(advanceTime(1))
    .then(expire(2)).expect(shows([[7, 8, 11, 12, 14], [9, 10, 13]], [0, 1, 2, 3, 4, 5, 6]))
    .then(expire(6)).expect(shows([[7, 8, 11, 12, 14], [9, 10, 13]], []))

  // SegmentedRecencyList.scala:107-138,149-168. A resize can leave protected levels overfull.
  run deferredLimitsTest = initWith(false, [1, 1, 1, 1])
    .then(update(0)).then(update(0)).then(update(0)).then(update(0))
    .then(update(1)).then(update(1)).then(update(1))
    .then(update(2)).then(update(2)).then(update(3))
    .then(updateLimits([4, 0, 0, 0])).expect(shows([[3], [2], [1], [0]], []))
    .then(evictOverLimit).expect(shows([[3], [2], [1], [0]], []))
    .then(update(0)).expect(shows([[3], [2], [1], [0]], []))
    .then(update(2)).expect(shows([[3], [1, 2], [], [0]], []))
    .then(update(4))
    .then(evictOverLimit).expect(shows([[4, 1, 2, 0], [], [], []], [3]))
}
