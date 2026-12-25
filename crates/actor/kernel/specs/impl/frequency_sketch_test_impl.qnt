// spec-kind: impl
// Instances and tests of the model in frequency_sketch.qnt.
//
// The instances follow the shapes the sketches take:
// - `narrow`: 2-bit counters (32 per word, maximum 3) in a row narrower than
//   one word, so the counter index is not masked to the width, and counters
//   saturate early.
// - `fast`: the fixed shape of `FastFrequencySketch`, four rows of 4-bit
//   counters (16 per word, maximum 15), width 16.
// - `wide`: three rows of 8-bit counters (8 per word, maximum 255) over four
//   words, so the word index matters.
// - `noReset`: a reset size of zero, which never resets.
// - `single`: one row of 2-bit counters, where the size is the row's size.
// - `noRows`: depth zero.
// The `bug*` instances are the negative controls. Each must violate `inv`.

module narrow {
  import frequency_sketch_model(Depth = 2, Width = 4, Slots = 32, MaxCount = 3, ResetSize = 10, Bug = "none").*
    from "./frequency_sketch_impl"

  // Two values on distinct counters: the counts are exact until the maximum.
  run incrementCountersToMaxValue =
    init
      .then({
        val p = Set((0, 0), (0, 1), (1, 0), (1, 1), (2, 0), (2, 1), (3, 0), (3, 1))
          .mapBy(k => if (k._1 == 0) 1 else 2)
        all {
          place' = p,
          cell' = cellsFromPlace(p),
          counters' = counters, rowSizes' = rowSizes, updatedSize' = updatedSize, ghost' = ghost, saturated' = saturated,
        }
      })
      .then(increment(0))
      .then(increment(0))
      .then(increment(0))
      .then(increment(0))
      .then(increment(0))
      .then(all {
        assert(frequency(0) == 3),
        assert(updatedSize == 3),
        assert(saturated == Set((0, 1), (1, 1))),
        assert(inv),
        counters' = counters, rowSizes' = rowSizes, updatedSize' = updatedSize, place' = place, cell' = cell,
        ghost' = ghost, saturated' = saturated,
      })

  // Ten updates on four counters, 3, 3, 3 and 1: the tenth halves them to 1,
  // 1, 1 and 0, and each row's size drops its four odd counters first:
  // (10 - 4) / 2 = 3.
  run resetHalvesAndAdjustsForOddCounters =
    init
      .then({
        val p = Set((0, 0), (0, 1), (1, 0), (1, 1), (2, 0), (2, 1), (3, 0), (3, 1))
          .mapBy(k => if (k._1 == 3) 3 else k._1)
        all {
          place' = p,
          cell' = cellsFromPlace(p),
          counters' = counters, rowSizes' = rowSizes, updatedSize' = updatedSize, ghost' = ghost, saturated' = saturated,
        }
      })
      .then(increment(0))
      .then(increment(0))
      .then(increment(0))
      .then(increment(1))
      .then(increment(1))
      .then(increment(1))
      .then(increment(2))
      .then(increment(2))
      .then(increment(2))
      .then(all {
        assert(updatedSize == 9),
        assert(saturated == Set()),
        counters' = counters, rowSizes' = rowSizes, updatedSize' = updatedSize, place' = place, cell' = cell,
        ghost' = ghost, saturated' = saturated,
      })
      .then(increment(3))
      .then(all {
        assert(updatedSize == 3),
        assert(rowSizes == Map(0 -> 3, 1 -> 3)),
        assert(frequency(0) == 1),
        assert(frequency(3) == 0),
        assert(inv),
        counters' = counters, rowSizes' = rowSizes, updatedSize' = updatedSize, place' = place, cell' = cell,
        ghost' = ghost, saturated' = saturated,
      })
}

module fast {
  import frequency_sketch_model(Depth = 4, Width = 16, Slots = 16, MaxCount = 15, ResetSize = 20, Bug = "none").*
    from "./frequency_sketch_impl"
}

module wide {
  import frequency_sketch_model(Depth = 3, Width = 32, Slots = 8, MaxCount = 255, ResetSize = 12, Bug = "none").*
    from "./frequency_sketch_impl"
}

module noReset {
  import frequency_sketch_model(Depth = 2, Width = 4, Slots = 32, MaxCount = 3, ResetSize = 0, Bug = "none").*
    from "./frequency_sketch_impl"
}

module single {
  import frequency_sketch_model(Depth = 1, Width = 4, Slots = 32, MaxCount = 3, ResetSize = 10, Bug = "none").*
    from "./frequency_sketch_impl"
}

module noRows {
  import frequency_sketch_model(Depth = 0, Width = 4, Slots = 16, MaxCount = 15, ResetSize = 5, Bug = "none").*
    from "./frequency_sketch_impl"
}

module bugNoOddAdjust {
  import frequency_sketch_model(Depth = 2, Width = 4, Slots = 32, MaxCount = 3, ResetSize = 10, Bug = "noOddAdjust").*
    from "./frequency_sketch_impl"
}

module bugNoSaturation {
  import frequency_sketch_model(Depth = 2, Width = 4, Slots = 32, MaxCount = 3, ResetSize = 10, Bug = "noSaturation").*
    from "./frequency_sketch_impl"
}

module bugStaleSize {
  import frequency_sketch_model(Depth = 2, Width = 4, Slots = 32, MaxCount = 3, ResetSize = 10, Bug = "staleSize").*
    from "./frequency_sketch_impl"
}

module bugFirstRowSize {
  import frequency_sketch_model(Depth = 2, Width = 4, Slots = 32, MaxCount = 3, ResetSize = 10, Bug = "firstRowSize").*
    from "./frequency_sketch_impl"
}

module bugCountSaturated {
  import frequency_sketch_model(Depth = 1, Width = 4, Slots = 32, MaxCount = 3, ResetSize = 10, Bug = "countSaturated").*
    from "./frequency_sketch_impl"
}

module bugMaxFrequency {
  import frequency_sketch_model(Depth = 2, Width = 4, Slots = 32, MaxCount = 3, ResetSize = 10, Bug = "maxFrequency").*
    from "./frequency_sketch_impl"
}

module frequency_sketch_test {
  import frequency_sketch_model(Depth = 2, Width = 4, Slots = 4, MaxCount = 3, ResetSize = 10, Bug = "none").*
    from "./frequency_sketch_impl"

  val invariant = inv

  run incrementCountersToMaxValueTest =
    init
      .then({
        val p = Set((0, 0), (0, 1), (1, 0), (1, 1), (2, 0), (2, 1), (3, 0), (3, 1))
          .mapBy(k => if (k._1 == 0) 1 else 2)
        all {
          place' = p,
          cell' = cellsFromPlace(p),
          counters' = counters, rowSizes' = rowSizes, updatedSize' = updatedSize, ghost' = ghost, saturated' = saturated,
        }
      })
      .then(increment(0))
      .then(increment(0))
      .then(increment(0))
      .then(increment(0))
      .then(increment(0))
      .then(all {
        assert(frequency(0) == 3),
        assert(updatedSize == 3),
        assert(saturated == Set((0, 1), (1, 1))),
        assert(inv),
        counters' = counters, rowSizes' = rowSizes, updatedSize' = updatedSize, place' = place, cell' = cell,
        ghost' = ghost, saturated' = saturated,
      })

  run resetHalvesAndAdjustsForOddCountersTest =
    init
      .then({
        val p = Set((0, 0), (0, 1), (1, 0), (1, 1), (2, 0), (2, 1), (3, 0), (3, 1))
          .mapBy(k => if (k._1 == 3) 3 else k._1)
        all {
          place' = p,
          cell' = cellsFromPlace(p),
          counters' = counters, rowSizes' = rowSizes, updatedSize' = updatedSize, ghost' = ghost, saturated' = saturated,
        }
      })
      .then(increment(0))
      .then(increment(0))
      .then(increment(0))
      .then(increment(1))
      .then(increment(1))
      .then(increment(1))
      .then(increment(2))
      .then(increment(2))
      .then(increment(2))
      .then(all {
        assert(updatedSize == 9),
        assert(saturated == Set()),
        counters' = counters, rowSizes' = rowSizes, updatedSize' = updatedSize, place' = place, cell' = cell,
        ghost' = ghost, saturated' = saturated,
      })
      .then(increment(3))
      .then(all {
        assert(updatedSize == 3),
        assert(rowSizes == Map(0 -> 3, 1 -> 3)),
        assert(frequency(0) == 1),
        assert(frequency(3) == 0),
        assert(inv),
        counters' = counters, rowSizes' = rowSizes, updatedSize' = updatedSize, place' = place, cell' = cell,
        ghost' = ghost, saturated' = saturated,
      })
}
