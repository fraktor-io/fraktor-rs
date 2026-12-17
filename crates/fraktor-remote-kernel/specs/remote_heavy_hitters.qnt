// SPDX-License-Identifier: Apache-2.0
module remote_heavy_hitters {
  // Apache Pekko v2.0.0 `CountMinSketch.java` + `TopHeavyHitters.scala`.
  // Models top-N admission, lowest-weight eviction, in-place weight aging,
  // zero-weight rejection, disabled `max == 0`, and Count-Min bucket bounds.
  var maxHitters: int
  var adjustedMax: int
  var weights: int -> int
  var lowestWeight: int
  var lastAdmitted: bool
  var lastCount: int
  var sketchSize: int
  var sketchBuckets: int -> int
  var lastBucket: int
  var lastEstimate: int

  pure val SKETCH_WIDTH: int = 4

  pure def minWeightOf(m: int -> int): int =
    m.keys().fold(1000000, (acc, k) => if (m.get(k) < acc) m.get(k) else acc)

  pure def lowestKeyOf(m: int -> int): int =
    m.keys().fold(-1, (acc, k) =>
      if (acc == -1) k else if (m.get(k) < m.get(acc)) k else if (m.get(k) == m.get(acc) and k < acc) k else acc)

  pure def removeKey(m: int -> int, key: int): int -> int =
    m.keys().exclude(Set(key)).mapBy(k => m.get(k))

  pure def computeLowest(m: int -> int, cap: int): int =
    if (m.keys().size() < cap) 0 else minWeightOf(m)

  pure def bucketFor(elem: int): int = (elem * 3 + 1) % SKETCH_WIDTH

  action initWith(m: int): bool = all {
    maxHitters' = m, adjustedMax' = if (m == 0) 1 else m,
    weights' = Map(), lowestWeight' = 0, lastAdmitted' = false, lastCount' = 0,
    sketchSize' = 0, sketchBuckets' = Set(0, 1, 2, 3).mapBy(_ => 0), lastBucket' = 0, lastEstimate' = 0,
  }

  action init: bool = {
    nondet m = Set(0, 2, 4).oneOf()
    initWith(m)
  }

  action sketchAdd(elem: int, count: int): bool = all {
    elem >= 1, elem <= 5, count >= 0,
    val b = bucketFor(elem)
    val nextVal = sketchBuckets.get(b) + count
    all {
      maxHitters' = maxHitters, adjustedMax' = adjustedMax, weights' = weights,
      lowestWeight' = lowestWeight, lastAdmitted' = lastAdmitted, lastCount' = lastCount,
      sketchSize' = sketchSize + count, sketchBuckets' = sketchBuckets.set(b, nextVal),
      lastBucket' = b, lastEstimate' = nextVal,
    }
  }

  action updateWith(elem: int, count: int, allowZero: bool, recomputeOnDecrease: bool): bool = all {
    elem >= 1, elem <= 5, count >= 0,
    val existing = weights.keys().contains(elem)
    val qualifies = if (allowZero) count >= lowestWeight else count > lowestWeight
    val nextMap =
      if (existing) weights.set(elem, count)
      else if (qualifies)
        (if (weights.keys().size() >= adjustedMax) removeKey(weights, lowestKeyOf(weights)) else weights).put(elem, count)
      else weights
    val nextLowest =
      if (existing)
        if (count < weights.get(elem) and not(recomputeOnDecrease)) lowestWeight
        else computeLowest(nextMap, adjustedMax)
      else computeLowest(nextMap, adjustedMax)
    all {
      maxHitters' = maxHitters, adjustedMax' = adjustedMax,
      weights' = nextMap, lowestWeight' = nextLowest,
      lastAdmitted' = (not(existing) and qualifies), lastCount' = count,
      sketchSize' = sketchSize, sketchBuckets' = sketchBuckets, lastBucket' = lastBucket, lastEstimate' = lastEstimate,
    }
  }

  action update(elem: int, count: int): bool = updateWith(elem, count, false, true)

  action step: bool = {
    nondet elem = Set(1, 2, 3, 4, 5).oneOf()
    nondet count = Set(0, 1, 5, 10, 20).oneOf()
    any { update(elem, count), all { sketchSize < 40, sketchAdd(elem, count) } }
  }

  val boundedCapacity: bool = weights.keys().size() <= adjustedMax
  val lowestWeightAccurate: bool = lowestWeight == computeLowest(weights, adjustedMax)
  val admittedPositive: bool = lastAdmitted implies (lastCount > 0)
  val bucketInBounds: bool = lastBucket >= 0 and lastBucket < SKETCH_WIDTH
  val sketchEstimateBounded: bool = lastEstimate >= 0 and lastEstimate <= sketchSize
  val invariant: bool = and {
    boundedCapacity, lowestWeightAccurate, admittedPositive, bucketInBounds, sketchEstimateBounded,
  }

  run evictLowestAndRejectSmallTest =
    initWith(2)
      .then(update(1, 10)).expect(lastAdmitted and lowestWeight == 0)
      .then(update(2, 20)).expect(lastAdmitted and lowestWeight == 10)
      .then(update(3, 5)).expect(not(lastAdmitted) and lowestWeight == 10)
      .then(update(3, 15)).expect(lastAdmitted and lowestWeight == 15)

  run weightDecreaseBubblesUpTest =
    initWith(2)
      .then(update(1, 10)).expect(lastAdmitted and lowestWeight == 0)
      .then(update(2, 20)).expect(lastAdmitted and lowestWeight == 10)
      .then(update(2, 5)).expect(not(lastAdmitted) and lowestWeight == 5)
      .then(update(3, 8)).expect(lastAdmitted and lowestWeight == 8)

  run discardZeroWeightTest =
    initWith(2)
      .then(update(1, 0)).expect(not(lastAdmitted) and lowestWeight == 0)
      .then(update(2, 1)).expect(lastAdmitted and lowestWeight == 0)
      .then(update(1, 0)).expect(not(lastAdmitted) and lowestWeight == 0)

  run disabledMaxZeroTest =
    initWith(0)
      .then(update(1, 10)).expect(lastAdmitted and lowestWeight == 10)
      .then(update(2, 5)).expect(not(lastAdmitted) and lowestWeight == 10)
      .then(update(3, 15)).expect(lastAdmitted and lowestWeight == 15)

  run sketchMonotonicityTest =
    initWith(2)
      .then(sketchAdd(1, 3)).expect(sketchSize == 3 and lastEstimate == 3 and bucketInBounds)
      .then(sketchAdd(1, 4)).expect(sketchSize == 7 and lastEstimate == 7 and sketchEstimateBounded)
}
