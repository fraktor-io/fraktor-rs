// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
module remote_heavy_hitters {
  // Apache Pekko v2.0.0 `CountMinSketch.java` + `TopHeavyHitters.scala` (scalar QF_LIA slots, `-1` = absent).
  var maxHitters: int
  var adjustedMax: int
  var w1: int
  var w2: int
  var w3: int
  var lowestWeight: int
  var lastAdmitted: bool
  var lastCount: int
  var sketchSize: int
  var b0: int
  var b1: int
  var b2: int
  var b3: int
  var lastBucket: int
  var lastEstimate: int

  pure val SKETCH_WIDTH: int = 4

  pure def trackedCount(a: int, b: int, c: int): int =
    (if (a >= 0) 1 else 0) + (if (b >= 0) 1 else 0) + (if (c >= 0) 1 else 0)

  pure def minWeightOf(a: int, b: int, c: int): int = {
    val m1 = if (a >= 0) a else 1000000
    val m2 = if (b >= 0 and b < m1) b else m1
    if (c >= 0 and c < m2) c else m2
  }

  pure def lowestKeyOf(a: int, b: int, c: int): int = {
    val k1 = if (a >= 0) 1 else -1
    val v1 = if (a >= 0) a else 1000000
    val k2 = if (b >= 0 and b < v1) 2 else k1
    val v2 = if (b >= 0 and b < v1) b else v1
    if (c >= 0 and c < v2) 3 else k2
  }

  pure def computeLowest(a: int, b: int, c: int, cap: int): int =
    if (trackedCount(a, b, c) < cap) 0 else minWeightOf(a, b, c)

  pure def bucketFor(elem: int): int = (elem * 3 + 1) % SKETCH_WIDTH

  action initWith(m: int): bool = all {
    maxHitters' = m, adjustedMax' = if (m == 0) 1 else m,
    w1' = -1, w2' = -1, w3' = -1, lowestWeight' = 0, lastAdmitted' = false, lastCount' = 0,
    sketchSize' = 0, b0' = 0, b1' = 0, b2' = 0, b3' = 0, lastBucket' = 0, lastEstimate' = 0,
  }

  action init: bool = {
    nondet m = Set(0, 2).oneOf()
    initWith(m)
  }

  action sketchAdd(elem: int, count: int): bool = all {
    elem >= 1, elem <= 3, count >= 0,
    val b = bucketFor(elem)
    val nextVal = (if (b == 0) b0 else if (b == 1) b1 else if (b == 2) b2 else b3) + count
    all {
      maxHitters' = maxHitters, adjustedMax' = adjustedMax, w1' = w1, w2' = w2, w3' = w3,
      lowestWeight' = lowestWeight, lastAdmitted' = lastAdmitted, lastCount' = lastCount,
      sketchSize' = sketchSize + count,
      b0' = if (b == 0) nextVal else b0, b1' = if (b == 1) nextVal else b1,
      b2' = if (b == 2) nextVal else b2, b3' = if (b == 3) nextVal else b3,
      lastBucket' = b, lastEstimate' = nextVal,
    }
  }

  action updateWith(elem: int, count: int, allowZero: bool, recomputeOnDecrease: bool): bool = all {
    elem >= 1, elem <= 3, count >= 0,
    val cur = if (elem == 1) w1 else if (elem == 2) w2 else w3
    val existing = cur >= 0
    val qualifies = if (allowZero) count >= lowestWeight else count > lowestWeight
    val victim = if (not(existing) and qualifies and trackedCount(w1, w2, w3) >= adjustedMax) lowestKeyOf(w1, w2, w3) else 0
    val nw1 = if (elem == 1 and (existing or qualifies)) count else if (victim == 1) -1 else w1
    val nw2 = if (elem == 2 and (existing or qualifies)) count else if (victim == 2) -1 else w2
    val nw3 = if (elem == 3 and (existing or qualifies)) count else if (victim == 3) -1 else w3
    val nextLowest =
      if (existing and count < cur and not(recomputeOnDecrease)) lowestWeight
      else computeLowest(nw1, nw2, nw3, adjustedMax)
    all {
      maxHitters' = maxHitters, adjustedMax' = adjustedMax,
      w1' = nw1, w2' = nw2, w3' = nw3, lowestWeight' = nextLowest,
      lastAdmitted' = (not(existing) and qualifies), lastCount' = count,
      sketchSize' = sketchSize, b0' = b0, b1' = b1, b2' = b2, b3' = b3,
      lastBucket' = lastBucket, lastEstimate' = lastEstimate,
    }
  }

  action update(elem: int, count: int): bool = updateWith(elem, count, false, true)

  action step: bool = {
    nondet elem = Set(1, 2, 3).oneOf()
    nondet count = Set(0, 1, 5, 10).oneOf()
    any { update(elem, count), all { sketchSize < 40, sketchAdd(elem, count) } }
  }

  val boundedCapacity: bool = trackedCount(w1, w2, w3) <= adjustedMax
  val lowestWeightAccurate: bool = lowestWeight == computeLowest(w1, w2, w3, adjustedMax)
  val admittedPositive: bool = lastAdmitted implies (lastCount > 0)
  val bucketInBounds: bool = lastBucket >= 0 and lastBucket < SKETCH_WIDTH
  val sketchEstimateBounded: bool = lastEstimate >= 0 and lastEstimate <= sketchSize
  val invariant: bool = and { boundedCapacity, lowestWeightAccurate, admittedPositive, bucketInBounds, sketchEstimateBounded }

  run evictLowestAndRejectSmallTest =
    initWith(2).then(update(1, 10)).expect(lastAdmitted and lowestWeight == 0)
      .then(update(2, 20)).expect(lastAdmitted and lowestWeight == 10)
      .then(update(3, 5)).expect(not(lastAdmitted) and lowestWeight == 10)
      .then(update(3, 15)).expect(lastAdmitted and lowestWeight == 15)

  run weightDecreaseBubblesUpTest =
    initWith(2).then(update(1, 10)).expect(lastAdmitted and lowestWeight == 0)
      .then(update(2, 20)).expect(lastAdmitted and lowestWeight == 10)
      .then(update(2, 5)).expect(not(lastAdmitted) and lowestWeight == 5)
      .then(update(3, 8)).expect(lastAdmitted and lowestWeight == 8)

  run discardZeroWeightTest =
    initWith(2).then(update(1, 0)).expect(not(lastAdmitted) and lowestWeight == 0)
      .then(update(2, 1)).expect(lastAdmitted and lowestWeight == 0)
      .then(update(1, 0)).expect(not(lastAdmitted) and lowestWeight == 0)

  run disabledMaxZeroTest =
    initWith(0).then(update(1, 10)).expect(lastAdmitted and lowestWeight == 10)
      .then(update(2, 5)).expect(not(lastAdmitted) and lowestWeight == 10)
      .then(update(3, 15)).expect(lastAdmitted and lowestWeight == 15)

  run sketchMonotonicityTest =
    initWith(2).then(sketchAdd(1, 3)).expect(sketchSize == 3 and lastEstimate == 3 and bucketInBounds)
      .then(sketchAdd(1, 4)).expect(sketchSize == 7 and lastEstimate == 7 and sketchEstimateBounded)
}
