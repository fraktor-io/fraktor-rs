// SPDX-License-Identifier: Apache-2.0
// spec-kind: boundary
// spec-version: 0.2.0
//
// What `HeavyHitters` and `CountMinSketch` promise to the inbound compression of the remote kernel: the
// tracker keeps the values with the highest weights, up to a maximum, and the sketch estimates how often a
// value was counted.
//
// A new value enters the tracker when its weight is higher than the lowest weight. The lowest weight is 0
// while the tracker has room, so a value of weight 0 never enters. A value that enters a full tracker takes
// the place of a value with the lowest weight. A value that the tracker holds always gets its new weight,
// also a lower one, because a frequency sketch halves its counters from time to time. With a maximum of 0
// the tracker still holds one value, which it never shows.
//
// Pekko marks both classes as internal, and they are `pub(crate)` in the kernel, so the replay runs inside
// the crate: crates/remote/kernel/src/kernel/compress/heavy_hitters_mbt_test.rs.
//
// | spec | Rust |
// |---|---|
// | `initWith` | `HeavyHitters::new` and `CountMinSketch::new` |
// | `update` | `HeavyHitters::update` |
// | `sketchAdd` | `CountMinSketch::add_and_estimate` |
// | `state.lowestWeight` | `HeavyHitters::lowest_hitter_weight` |
// | `state.lastAdmitted` | what the last `HeavyHitters::update` returned |
// | `state.sketchSize` | `CountMinSketch::size` |
// | `state.lastEstimate` | what the last `CountMinSketch::add_and_estimate` returned |
//
// The hash table and the heap of the tracker are not modelled. When several values have the lowest weight,
// the model lets any of them go. The model has one row of the sketch and a hash of its own, and a replay
// compares no bucket.
//
// `init` starts from every tracker over the modelled keys and weights, not only from an empty one. One step
// leads from such a tracker to such a tracker, so checking one step is a proof by induction for the tracker.
// For the sketch it is a check of one step from small counts.
//
// The model has no negative weight, because no frequency sketch gives one.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: remote/src/main/scala/org/apache/pekko/remote/artery/compress/TopHeavyHitters.scala:35-418, remote/src/main/java/org/apache/pekko/remote/artery/compress/CountMinSketch.java:31-113
// spec: remote/src/test/scala/org/apache/pekko/remote/artery/compress/HeavyHittersSpec.scala:21-217
// Differences: none.
module remote_heavy_hitters_rules {
  // fraktor-added: the number of buckets in the modelled row of the sketch.
  pure val SKETCH_WIDTH = 4

  // fraktor-added: the weights that the tracker holds, the weights that the last update dropped, one row of
  // the sketch, and what the last calls returned.
  type Contract = {
    maxHitters: int, weights: int -> int, lowestWeight: int, lastAdmitted: bool, lastCount: int,
    dropped: Set[int], buckets: int -> int, lastBucket: int, sketchSize: int, lastEstimate: int,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/compress/TopHeavyHitters.scala:37
  pure def capacityOf(maxHitters: int): int = if (maxHitters == 0) 1 else maxHitters

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/compress/TopHeavyHitters.scala:59
  pure def boundedCapacity(c: Contract): bool = c.weights.keys().size() <= capacityOf(c.maxHitters)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/compress/TopHeavyHitters.scala:63-70
  pure def lowestWeightAccurate(c: Contract): bool = {
    val held = c.weights.keys()
    if (held.size() < capacityOf(c.maxHitters)) c.lowestWeight == 0 else and {
      held.exists(key => c.weights.get(key) == c.lowestWeight),
      held.forall(key => c.lowestWeight <= c.weights.get(key)),
    }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/compress/TopHeavyHitters.scala:200-201
  pure def admittedPositive(c: Contract): bool = c.lastAdmitted implies c.lastCount > 0

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/compress/TopHeavyHitters.scala:87-88
  pure def droppedLeastWeight(c: Contract): bool = c.dropped.forall(weight => weight <= c.lowestWeight)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/java/org/apache/pekko/remote/artery/compress/CountMinSketch.java:233-243
  pure def bucketInBounds(c: Contract): bool = and {
    c.buckets.keys() == 0.to(SKETCH_WIDTH - 1),
    c.lastBucket >= 0,
    c.lastBucket < SKETCH_WIDTH,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/java/org/apache/pekko/remote/artery/compress/CountMinSketch.java:81-84
  pure def rowHoldsEveryCount(c: Contract): bool =
    c.sketchSize == 0.to(SKETCH_WIDTH - 1).fold(0, (sum, bucket) => sum + c.buckets.get(bucket))

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/java/org/apache/pekko/remote/artery/compress/CountMinSketch.java:92-95
  pure def sketchEstimateBounded(c: Contract): bool = c.lastEstimate >= 0 and c.lastEstimate <= c.sketchSize

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/compress/TopHeavyHitters.scala:35-418
  pure def contractHolds(c: Contract): bool = and {
    boundedCapacity(c),
    lowestWeightAccurate(c),
    admittedPositive(c),
    droppedLeastWeight(c),
    bucketInBounds(c),
    rowHoldsEveryCount(c),
    sketchEstimateBounded(c),
  }
}

module remote_heavy_hitters_boundary {
  import remote_heavy_hitters_rules.*

  // fraktor-added: the sets of keys that a start may hold.
  pure val START_KEYS = Set(Set(), Set(1), Set(2), Set(3), Set(1, 2), Set(1, 3), Set(2, 3))

  // fraktor-added: bound of the keys in a walk, one more than the tracker holds.
  pure val KEYS = Set(1, 2, 3)

  // fraktor-added: bound of the weights and the increments in a walk.
  pure val COUNTS = Set(0, 1, 5, 10)

  // fraktor-added: a weight above every weight of the model.
  pure val WEIGHT_LIMIT = 1000

  // fraktor-added: the sketch takes no more counts from this size on.
  pure val SKETCH_SIZE_LIMIT = 40

  // fraktor-added: the state of the contract.
  type State = {
    maxHitters: int, weights: int -> int, lowestWeight: int, lastAdmitted: bool, lastCount: int,
    dropped: Set[int], buckets: int -> int, lastBucket: int, sketchSize: int, lastEstimate: int,
  }

  // fraktor-added: the step that a replay plays, with its arguments. No replay plays `Placed` and `Idle`.
  type Action =
    | Init({ maxHitters: int })
    | Placed
    | Update({ key: int, count: int })
    | SketchAdd({ key: int, count: int })
    | Idle

  // fraktor-added: the one state variable.
  var state: State

  // fraktor-added: names the step for the replay.
  var lastAction: Action

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/compress/TopHeavyHitters.scala:49-59
  pure def initial(maxHitters: int): State = {
    maxHitters: maxHitters, weights: Map(), lowestWeight: 0, lastAdmitted: false, lastCount: 0, dropped: Set(),
    buckets: 0.to(SKETCH_WIDTH - 1).mapBy(_ => 0), lastBucket: 0, sketchSize: 0, lastEstimate: 0,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/compress/TopHeavyHitters.scala:410-418
  pure def lowestOf(weights: int -> int, maxHitters: int): int =
    if (weights.keys().size() < capacityOf(maxHitters)) 0
    else weights.keys().fold(WEIGHT_LIMIT, (least, key) => if (weights.get(key) < least) weights.get(key) else least)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/compress/TopHeavyHitters.scala:200-201
  pure def qualifies(s: State, key: int, count: int): bool =
    not(s.weights.keys().contains(key)) and count > s.lowestWeight

  // Pekko drops the value at the top of the heap, which has the lowest weight.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/compress/TopHeavyHitters.scala:358-362
  pure def dropChoices(s: State, admitted: bool, weight: int): Set[Set[int]] =
    if (admitted and s.weights.keys().size() >= capacityOf(s.maxHitters))
      s.weights.keys().filter(key => s.weights.get(key) == weight).map(key => Set(key))
    else Set(Set())

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/compress/TopHeavyHitters.scala:159-193
  pure def updatedTo(s: State, update: { key: int, count: int }, admitted: bool, gone: Set[int]): State = {
    val held = s.weights.keys()
    val kept = if (admitted) held.exclude(gone).union(Set(update.key)) else held
    val weights = kept.mapBy(key => if (key == update.key) update.count else s.weights.get(key))
    {
      ...s,
      weights: weights,
      lowestWeight: lowestOf(weights, s.maxHitters),
      lastAdmitted: admitted,
      lastCount: update.count,
      dropped: gone.map(key => s.weights.get(key)),
    }
  }

  // fraktor-added: the hash of the model.
  pure def bucketFor(key: int): int = (key * 3 + 1) % SKETCH_WIDTH

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/java/org/apache/pekko/remote/artery/compress/CountMinSketch.java:80-85
  pure def addedTo(s: State, key: int, count: int): State = {
    val bucket = bucketFor(key)
    val estimate = s.buckets.get(bucket) + count
    {
      ...s,
      buckets: s.buckets.set(bucket, estimate),
      lastBucket: bucket,
      sketchSize: s.sketchSize + count,
      lastEstimate: estimate,
    }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/compress/TopHeavyHitters.scala:35-59
  action initWith(maxHitters: int): bool = all {
    state' = initial(maxHitters),
    lastAction' = Init({ maxHitters: maxHitters }),
  }

  // fraktor-added: every tracker over the modelled keys and weights, with a sketch of small counts.
  action init: bool = {
    nondet maxHitters = Set(0, 2).oneOf()
    nondet held = START_KEYS.filter(tracked => tracked.size() <= capacityOf(maxHitters)).oneOf()
    nondet weightOfKey = KEYS.setOfMaps(COUNTS).oneOf()
    nondet buckets = 0.to(SKETCH_WIDTH - 1).setOfMaps(Set(0, 5)).oneOf()
    val weights = held.mapBy(key => weightOfKey.get(key))
    all {
      state' = {
        ...initial(maxHitters),
        weights: weights,
        lowestWeight: lowestOf(weights, maxHitters),
        buckets: buckets,
        sketchSize: 0.to(SKETCH_WIDTH - 1).fold(0, (sum, bucket) => sum + buckets.get(bucket)),
      },
      lastAction' = Placed,
    }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/compress/TopHeavyHitters.scala:159-193
  action update(key: int, count: int): bool = {
    val admitted = qualifies(state, key, count)
    nondet gone = dropChoices(state, admitted, state.lowestWeight).oneOf()
    all {
      state' = updatedTo(state, { key: key, count: count }, admitted, gone),
      lastAction' = Update({ key: key, count: count }),
    }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/java/org/apache/pekko/remote/artery/compress/CountMinSketch.java:72-86
  action sketchAdd(key: int, count: int): bool = all {
    state' = addedTo(state, key, count),
    lastAction' = SketchAdd({ key: key, count: count }),
  }

  // fraktor-added: the state stays as it is, so every state has a next one.
  action idle: bool = all {
    state' = state,
    lastAction' = Idle,
  }

  // fraktor-added: next-state relation of the model.
  action step: bool = {
    nondet key = KEYS.oneOf()
    nondet count = COUNTS.oneOf()
    any {
      update(key, count),
      all { state.sketchSize < SKETCH_SIZE_LIMIT, sketchAdd(key, count) },
      idle,
    }
  }

  // fraktor-added: negative control, a new value enters when its weight equals the lowest one.
  action mutantAdmitZeroWeight(key: int, count: int): bool = {
    val admitted = not(state.weights.keys().contains(key)) and count >= state.lowestWeight
    nondet gone = dropChoices(state, admitted, state.lowestWeight).oneOf()
    all {
      state' = updatedTo(state, { key: key, count: count }, admitted, gone),
      lastAction' = Update({ key: key, count: count }),
    }
  }

  // fraktor-added: negative control, a lower weight of a held value leaves the lowest weight as it was.
  action mutantKeepStaleLowestWeight(key: int, count: int): bool = all {
    state.weights.keys().contains(key),
    state' = {
      ...updatedTo(state, { key: key, count: count }, false, Set()),
      lowestWeight: state.lowestWeight,
    },
    lastAction' = Update({ key: key, count: count }),
  }

  // fraktor-added: negative control, a new value takes the place of the value with the highest weight.
  action mutantDropHeaviest(key: int, count: int): bool = {
    val admitted = qualifies(state, key, count)
    val held = state.weights.keys()
    val highest = held.fold(0, (most, other) => if (state.weights.get(other) > most) state.weights.get(other) else most)
    nondet gone = dropChoices(state, admitted, highest).oneOf()
    all {
      state' = updatedTo(state, { key: key, count: count }, admitted, gone),
      lastAction' = Update({ key: key, count: count }),
    }
  }

  // fraktor-added: negative control, the sketch forgets the counts of its earlier calls in its size.
  action mutantSketchSizeOfOneCall(key: int, count: int): bool = all {
    state' = { ...addedTo(state, key, count), sketchSize: count },
    lastAction' = SketchAdd({ key: key, count: count }),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/compress/TopHeavyHitters.scala:35-418
  val invariant: bool = contractHolds(state)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/test/scala/org/apache/pekko/remote/artery/compress/HeavyHittersSpec.scala:161-171
  run evictLowestAndRejectSmallTest = initWith(2)
    .then(update(1, 10)).expect(state.lastAdmitted and state.lowestWeight == 0 and invariant)
    .then(update(2, 20)).expect(state.lastAdmitted and state.lowestWeight == 10 and invariant)
    .then(update(3, 5)).expect(not(state.lastAdmitted) and state.lowestWeight == 10 and invariant)
    .then(update(3, 15)).expect(state.lastAdmitted and state.lowestWeight == 15 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/test/scala/org/apache/pekko/remote/artery/compress/HeavyHittersSpec.scala:173-187
  run weightDecreaseBubblesUpTest = initWith(2)
    .then(update(1, 10)).expect(state.lastAdmitted and state.lowestWeight == 0 and invariant)
    .then(update(2, 20)).expect(state.lastAdmitted and state.lowestWeight == 10 and invariant)
    .then(update(2, 5)).expect(not(state.lastAdmitted) and state.lowestWeight == 5 and invariant)
    .then(update(3, 8)).expect(state.lastAdmitted and state.lowestWeight == 8 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/test/scala/org/apache/pekko/remote/artery/compress/HeavyHittersSpec.scala:140-145
  run discardZeroWeightTest = initWith(2)
    .then(update(1, 0)).expect(not(state.lastAdmitted) and state.lowestWeight == 0 and invariant)
    .then(update(2, 1)).expect(state.lastAdmitted and state.lowestWeight == 0 and invariant)
    .then(update(1, 0)).expect(not(state.lastAdmitted) and state.lowestWeight == 0 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/test/scala/org/apache/pekko/remote/artery/compress/HeavyHittersSpec.scala:207-215
  run disabledMaxZeroTest = initWith(0)
    .then(update(1, 10)).expect(state.lastAdmitted and state.lowestWeight == 10 and invariant)
    .then(update(2, 5)).expect(not(state.lastAdmitted) and state.lowestWeight == 10 and invariant)
    .then(update(3, 15)).expect(state.lastAdmitted and state.lowestWeight == 15 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/java/org/apache/pekko/remote/artery/compress/CountMinSketch.java:72-86
  run sketchMonotonicityTest = initWith(2)
    .then(sketchAdd(1, 3)).expect(state.sketchSize == 3 and state.lastEstimate == 3 and invariant)
    .then(sketchAdd(1, 4)).expect(state.sketchSize == 7 and state.lastEstimate == 7 and invariant)

  // fraktor-added: the replay rejects its last step.
  run mutantAdmitZeroWeightTest = initWith(2)
    .then(mutantAdmitZeroWeight(1, 0)).expect(not(admittedPositive(state)))

  // fraktor-added: the replay rejects its last step.
  run mutantKeepStaleLowestWeightTest = initWith(2)
    .then(update(1, 10)).then(update(2, 20)).expect(invariant)
    .then(mutantKeepStaleLowestWeight(2, 5)).expect(not(lowestWeightAccurate(state)))

  // fraktor-added: the replay rejects its last step.
  run mutantDropHeaviestTest = initWith(2)
    .then(update(1, 10)).then(update(2, 20)).expect(invariant)
    .then(mutantDropHeaviest(3, 15)).expect(not(droppedLeastWeight(state)))

  // fraktor-added: the replay rejects its last step.
  run mutantSketchSizeOfOneCallTest = initWith(2)
    .then(sketchAdd(1, 3)).expect(invariant)
    .then(mutantSketchSizeOfOneCall(1, 4)).expect(not(rowHoldsEveryCount(state)) and not(sketchEstimateBounded(state)))
}
