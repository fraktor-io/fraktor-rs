// spec-kind: impl
// A model of the counter matrix in crates/fraktor-actor/src/kernel/frequency_sketch
// (PR #205): `CounterMatrix`, which both `FrequencySketch` and
// `FastFrequencySketch` keep, and the increment and frequency of the sketches
// on top of it.
//
// The sketches differ only in how a value becomes a position in each row (a
// hash). The model does not compute hashes: each value gets one position per
// row, chosen freely in `init`, so every placement, including collisions and
// positions beyond the width, is explored. The hashes themselves are pinned to
// the JVM by the unit tests (see the design document).
//
// The 64-bit words are unpacked: a row is the list of its counters, word by
// word, `Slots` counters per word. A position picks its word and its counter
// in the word as `CounterMatrix::locate` does: the word by the position masked
// to the width and shifted past the counters in one word, the counter by the
// low bits of the position alone (not masked to the width).
//
// The invariants say that counters stay in their range, that each row's size
// is the sum of its counters (the odd-counter adjustment of the reset keeps
// this exact), that the sketch's size covers every row's size and stays below
// the reset size, that a value's frequency is its smallest counter, and,
// through a ghost of the true counts halved at every reset, that no counter
// that has never saturated, and no value whose counters have never saturated,
// is underestimated.
//
// `Bug` selects a broken variant for the negative controls in
// frequency_sketch_test.qnt: "none" is the code.
module frequency_sketch_model {
  // The number of rows (`SketchDepth`).
  const Depth: int
  // The number of counters per row (`SketchWidth`), a positive power of two.
  const Width: int
  // The number of counters per 64-bit word, 64 / counter bits.
  const Slots: int
  // The largest value a counter holds (`CounterBits::max_value`).
  const MaxCount: int
  // The size at which the reset runs (`ResetSize`). Zero or less disables it.
  const ResetSize: int
  // "none", "noOddAdjust", "noSaturation", "staleSize", "firstRowSize",
  // "countSaturated" or "maxFrequency".
  const Bug: str

  pure val Values: Set[int] = Set(0, 1, 2, 3)
  pure val Rows: Set[int] = 0.to(Depth - 1)
  // Positions reach past both the width and one word, so that the masking of
  // the word index and of the counter index are both exercised.
  pure val Positions: Set[int] = 0.to(2 * (if (Width > Slots) Width else Slots) - 1)
  pure val RowWidth: int = if (Width / Slots > 1) Width / Slots else 1
  pure val Cells: int = RowWidth * Slots
  pure val CellIndices: Set[int] = 0.to(Cells - 1)
  pure val RowCells: Set[(int, int)] = tuples(Rows, CellIndices)

  // The counters of each row, keyed by (row, index in the row).
  var counters: (int, int) -> int
  // `row_sizes`, keyed by row.
  var rowSizes: int -> int
  // `updated_size`, what `size()` returns.
  var updatedSize: int
  // The position of each value in each row, as its hash would give.
  var place: (int, int) -> int
  // The located cell index `cellOf(place.get((v, r)))` cached per (value, row).
  var cell: (int, int) -> int
  // The true number of increments of each value, halved at every reset.
  var ghost: int -> int
  // The counters, as (row, index in the row), that an increment ever met at
  // their maximum.
  var saturated: Set[(int, int)]

  // --- positions -------------------------------------------------------------

  // `locate`: the word and the counter in the word, as one index in the row.
  // When `Width <= Slots`, `(p % Width) / Slots` is always 0, so the word index
  // is 0 and `cellOf(p)` reduces to `p % Slots`.
  pure def cellOf(p: int): int =
    if (Width <= Slots) p % Slots
    else ((p % Width) / Slots) * Slots + (p % Slots)

  pure def cellsFromPlace(p: (int, int) -> int): (int, int) -> int =
    tuples(Values, Rows).mapBy(k => cellOf(p.get(k)))

  def cellOfValue(v: int, r: int): int = cell.get((v, r))

  // --- helpers -----------------------------------------------------------------

  pure def sumOfRow(m: (int, int) -> int, r: int): int =
    CellIndices.fold(0, (acc, i) => acc + m.get((r, i)))

  pure def maxRowSize(rs: int -> int, otherwise: int): int =
    if (Depth == 0) otherwise
    else Rows.fold(rs.get(0), (acc, r) => if (rs.get(r) > acc) rs.get(r) else acc)

  pure def oddCountRow(m: (int, int) -> int, r: int): int =
    CellIndices.fold(0, (acc, i) => if (m.get((r, i)) % 2 == 1) acc + 1 else acc)

  // `frequency`: the smallest counter of the value, `i32::MAX` without rows,
  // unless it is broken to take the largest.
  def frequency(v: int): int =
    if (Bug == "maxFrequency")
      Rows.fold(0, (acc, r) => {
        val c = counters.get((r, cellOfValue(v, r)))
        if (c > acc) c else acc
      })
    else
      Rows.fold(2147483647, (acc, r) => {
        val c = counters.get((r, cellOfValue(v, r)))
        if (c < acc) c else acc
      })

  // --- the transition -----------------------------------------------------------

  // Whether `increment` raises the counter: below its maximum, unless the
  // saturation check is broken.
  pure def raises(c: int): bool = Bug == "noSaturation" or c < MaxCount

  // `incrementNoReset(v)`: increment without triggering a reset.
  action incrementNoReset(v: int): bool = {
    val rows1 = RowCells.mapBy(rc => {
      val c = counters.get(rc)
      if (rc._2 == cellOfValue(v, rc._1) and raises(c)) c + 1 else c
    })
    val sizes1 = Rows.mapBy(r => {
      val c = counters.get((r, cellOfValue(v, r)))
      if (raises(c)) rowSizes.get(r) + 1 else rowSizes.get(r)
    })
    // An update counts when a row changed, unless it is broken to count every
    // update of a sketch with rows, saturated or not.
    val updated =
      if (Bug == "countSaturated") Depth > 0
      else Rows.exists(r => raises(counters.get((r, cellOfValue(v, r)))))
    val updatedSize1 = if (updated) updatedSize + 1 else updatedSize
    val ghost1 = ghost.set(v, ghost.get(v) + 1)
    val resets = updated and updatedSize1 == ResetSize
    all {
      not(resets),
      saturated' = saturated.union(
        Rows.filter(r => counters.get((r, cellOfValue(v, r))) >= MaxCount).map(r => (r, cellOfValue(v, r)))
      ),
      place' = place,
      cell' = cell,
      counters' = rows1,
      rowSizes' = sizes1,
      updatedSize' = updatedSize1,
      ghost' = ghost1,
    }
  }

  // `incrementAndReset(v)`: increment that reaches `ResetSize` and halves counters.
  action incrementAndReset(v: int): bool = {
    val rows1 = RowCells.mapBy(rc => {
      val c = counters.get(rc)
      if (rc._2 == cellOfValue(v, rc._1) and raises(c)) c + 1 else c
    })
    val sizes1 = Rows.mapBy(r => {
      val c = counters.get((r, cellOfValue(v, r)))
      if (raises(c)) rowSizes.get(r) + 1 else rowSizes.get(r)
    })
    val updated =
      if (Bug == "countSaturated") Depth > 0
      else Rows.exists(r => raises(counters.get((r, cellOfValue(v, r)))))
    val updatedSize1 = if (updated) updatedSize + 1 else updatedSize
    val ghost1 = ghost.set(v, ghost.get(v) + 1)
    val resets = updated and updatedSize1 == ResetSize
    // `reset`: halve every counter, and drop each row's size by its odd
    // counters before halving it, then take the largest row size.
    val rows2 = RowCells.mapBy(rc => rows1.get(rc) / 2)
    val sizes2 = Rows.mapBy(r =>
      if (Bug == "noOddAdjust") sizes1.get(r) / 2
      else (sizes1.get(r) - oddCountRow(rows1, r)) / 2
    )
    all {
      resets,
      saturated' = saturated.union(
        Rows.filter(r => counters.get((r, cellOfValue(v, r))) >= MaxCount).map(r => (r, cellOfValue(v, r)))
      ),
      place' = place,
      cell' = cell,
      counters' = rows2,
      rowSizes' = sizes2,
      updatedSize' =
        if (Bug == "staleSize") updatedSize1
        else if (Bug == "firstRowSize") sizes2.get(0)
        else maxRowSize(sizes2, updatedSize1),
      ghost' = Values.mapBy(x => ghost1.get(x) / 2),
    }
  }

  // `increment(v)`: raise each row's counter of the value below its maximum,
  // count the update if any row changed, and reset when the size reaches the
  // reset size.
  action increment(v: int): bool = any {
    incrementNoReset(v),
    incrementAndReset(v),
  }

  action init = {
    nondet p = tuples(Values, Rows).setOfMaps(Positions).oneOf()
    all {
      counters' = RowCells.mapBy(_rc => 0),
      rowSizes' = Rows.mapBy(_r => 0),
      updatedSize' = 0,
      place' = p,
      cell' = cellsFromPlace(p),
      ghost' = Values.mapBy(_x => 0),
      saturated' = Set(),
    }
  }

  action stepNoReset = {
    nondet v = Values.oneOf()
    incrementNoReset(v)
  }

  action stepAndReset = {
    nondet v = Values.oneOf()
    incrementAndReset(v)
  }

  action step = any {
    stepNoReset,
    stepAndReset,
  }

  // --- invariants ------------------------------------------------------------------

  // Every position lands inside its row.
  val positionsInRange: bool = Positions.forall(p => cellOf(p) >= 0 and cellOf(p) < Cells)

  // Counters stay between zero and their maximum.
  val countersBounded: bool =
    RowCells.forall(rc => counters.get(rc) >= 0 and counters.get(rc) <= MaxCount)

  // Each row's size is the sum of its counters.
  val rowSizeIsCounterSum: bool = Rows.forall(r => rowSizes.get(r) == sumOfRow(counters, r))

  // The sketch's size covers every row's size: a row changes at most once per
  // counted update, and the reset takes the largest row size.
  val rowSizesWithinSize: bool = Rows.forall(r => rowSizes.get(r) <= updatedSize)

  // The size stays below an enabled reset size, so the reset runs at the size
  // itself and not later.
  val sizeBelowResetSize: bool = updatedSize >= 0 and (ResetSize < 1 or updatedSize < ResetSize)

  // A sketch without rows counts nothing.
  val noRowsNoSize: bool = Depth > 0 or updatedSize == 0

  // With a single row, the sketch's size is that row's size: an update counts
  // exactly when it raises the row's counter, and the reset takes the row's
  // size.
  val oneRowSizeIsTheSize: bool = Depth != 1 or updatedSize == rowSizes.get(0)

  // A value's frequency is its smallest counter: no larger than any of its
  // counters, and equal to one of them.
  val frequencyIsTheSmallestCounter: bool = Depth == 0 or Values.forall(v => {
    val f = frequency(v)
    and {
      Rows.forall(r => f <= counters.get((r, cellOfValue(v, r)))),
      Rows.exists(r => f == counters.get((r, cellOfValue(v, r)))),
    }
  })

  // A counter that has never saturated is at least the halved true counts of
  // the values placed on it, and a value none of whose counters has saturated
  // is not underestimated.
  val noUnderestimateWhileUnsaturated: bool = and {
    RowCells.forall(rc =>
      saturated.contains(rc)
        or counters.get(rc) >= Values.filter(v => cellOfValue(v, rc._1) == rc._2).fold(0, (acc, v) => acc + ghost.get(v))),
    Values.forall(v =>
      Rows.exists(r => saturated.contains((r, cellOfValue(v, r)))) or frequency(v) >= ghost.get(v)),
  }

  val inv: bool = and {
    positionsInRange,
    countersBounded,
    rowSizeIsCounterSum,
    rowSizesWithinSize,
    sizeBelowResetSize,
    noRowsNoSize,
    oneRowSizeIsTheSize,
    frequencyIsTheSmallestCounter,
    noUnderestimateWhileUnsaturated,
  }
}

module frequency_sketch {
  import frequency_sketch_model(Depth = 2, Width = 2, Slots = 4, MaxCount = 3, ResetSize = 10, Bug = "none").*

  val invariant = inv

  run incrementSmokeTest =
    init
      .then(increment(0))
      .expect(inv)
}
