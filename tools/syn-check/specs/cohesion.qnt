// SPDX-License-Identifier: Apache-2.0
// spec-kind: boundary
// Two checkouts: the base the checker was built from, and the scanned candidate.
// Directory A is locked in the base by one prefix row; directory B is unlocked.
// Every leaf carries the row's prefix, so the prefix limit (5) decides. A zero
// row is no row.
//
// The leaf universe is bounded: the six base leaves of A and two new files. The
// checker observes a directory's leaf set only through its size and whether it
// holds a file the base directory lacks, so each directory's set is kept as the
// number of base-A leaves and of new leaves it holds. The replay names the files.
module cohesion {
  pure val LIMIT = 5
  pure val BASE_LEAVES = 6
  pure val NEW_LEAVES = 2
  pure val BASE_ROW_A = 6

  type Dir = { base: int, fresh: int }
  var a: Dir
  var b: Dir
  var rowA: int
  var rowB: int
  var shim: bool
  var event: str
  // What the base binary reports on the candidate checkout.
  var verdictA: str
  var verdictB: str
  // What the candidate binary reports on its own checkout.
  var candVerdictA: str
  var candVerdictB: str
  // A scan from a directory above a checkout with or without its own lock.
  var aboveLock: bool
  var aboveVerdict: str

  pure def judge(count: int, baseRow: int, row: int, added: bool): str =
    if (row == 0) (if (count > LIMIT) "overflow" else "clean")
    else if (baseRow == 0) "newRow"
    else if (row > baseRow) "raisedRow"
    else if (count <= LIMIT) "stale"
    else if (added) "closedDirAddition"
    else if (count > row) "growth"
    else if (count < row) "tighten"
    else "clean"

  pure def leafCount(d: Dir): int = d.base + d.fresh
  pure def baselineVerdict(explicit: bool, checkoutLock: bool): str =
    if (explicit) (if (checkoutLock) "refused" else "accepted") else "embedded"
  pure def debt(row: int): int = if (row > LIMIT) row - LIMIT else 0
  pure def take(d: Dir, fromBase: bool, n: int): Dir =
    if (fromBase) d.with("base", d.base + n) else d.with("fresh", d.fresh + n)
  val accepted = all {
    verdictA == "clean", verdictB == "clean", candVerdictA == "clean", candVerdictB == "clean", not(shim),
  }
  def unused(fromBase: bool): int =
    if (fromBase) BASE_LEAVES - a.base - b.base else NEW_LEAVES - a.fresh - b.fresh
  def dir(inA: bool): Dir = if (inA) a else b
  def row(inA: bool): int = if (inA) rowA else rowB

  action observe(name: str, na: Dir, nb: Dir, ra: int, rb: int, s: bool): bool = all {
    a' = na, b' = nb, rowA' = ra, rowB' = rb, shim' = s, event' = name,
    // Only base-A leaves belong to A's base; B's base directory is empty.
    verdictA' = judge(leafCount(na), BASE_ROW_A, ra, na.fresh > 0),
    verdictB' = judge(leafCount(nb), 0, rb, leafCount(nb) > 0),
    candVerdictA' = judge(leafCount(na), ra, ra, false),
    candVerdictB' = judge(leafCount(nb), rb, rb, false),
    aboveLock' = false,
    aboveVerdict' = baselineVerdict(true, false),
  }
  action probeAbove(name: str, lock: bool): bool = all {
    a' = a, b' = b, rowA' = rowA, rowB' = rowB, shim' = shim, event' = name,
    verdictA' = verdictA, verdictB' = verdictB,
    candVerdictA' = candVerdictA, candVerdictB' = candVerdictB,
    aboveLock' = lock, aboveVerdict' = baselineVerdict(true, lock),
  }
  action init = observe("init", { base: BASE_LEAVES, fresh: 0 }, { base: 0, fresh: 0 }, BASE_ROW_A, 0, false)
  action leaves(name: str, inA: bool, d: Dir): bool =
    observe(name, if (inA) d else a, if (inA) b else d, rowA, rowB, shim)
  action setRow(name: str, inA: bool, cap: int): bool =
    observe(name, a, b, if (inA) cap else rowA, if (inA) rowB else cap, shim)

  action addLeaf(inA: bool, fromBase: bool): bool = all { unused(fromBase) > 0, leaves("addLeaf", inA, take(dir(inA), fromBase, 1)) }
  action removeLeaf(inA: bool, fromBase: bool): bool = all {
    take(dir(inA), fromBase, -1).base >= 0, take(dir(inA), fromBase, -1).fresh >= 0,
    leaves("removeLeaf", inA, take(dir(inA), fromBase, -1)),
  }
  // Replace one leaf of the directory with an unused file of the other origin.
  action swapLeaf(inA: bool, outBase: bool): bool = all {
    take(dir(inA), outBase, -1).base >= 0, take(dir(inA), outBase, -1).fresh >= 0, unused(not(outBase)) > 0,
    leaves("swapLeaf", inA, take(take(dir(inA), outBase, -1), not(outBase), 1)),
  }
  action moveCluster(fromA: bool): bool = all {
    leafCount(dir(fromA)) > 0,
    val merged = { base: a.base + b.base, fresh: a.fresh + b.fresh }
    val empty = { base: 0, fresh: 0 }
    observe("moveCluster", if (fromA) empty else merged, if (fromA) merged else empty, rowA, rowB, shim),
  }
  action addRow(inA: bool): bool = all { row(inA) == 0, leafCount(dir(inA)) > LIMIT, setRow("addRow", inA, leafCount(dir(inA))) }
  action raiseRow(inA: bool): bool = all { row(inA) > 0, row(inA) < BASE_LEAVES + NEW_LEAVES, setRow("raiseRow", inA, row(inA) + 1) }
  action lowerRow(inA: bool): bool = all {
    leafCount(dir(inA)) > LIMIT, row(inA) > leafCount(dir(inA)), setRow("lowerRow", inA, leafCount(dir(inA))),
  }
  action deleteRow(inA: bool): bool = all { row(inA) > 0, setRow("deleteRow", inA, 0) }
  action addShim = all { not(shim), observe("addShim", a, b, rowA, rowB, true) }
  action removeShim = all { shim, observe("removeShim", a, b, rowA, rowB, false) }

  action step = {
    nondet inA = Set(true, false).oneOf()
    nondet fromBase = Set(true, false).oneOf()
    nondet lock = Set(true, false).oneOf()
    any {
      addLeaf(inA, fromBase), removeLeaf(inA, fromBase), swapLeaf(inA, fromBase), moveCluster(inA),
      addRow(inA), raiseRow(inA), lowerRow(inA), deleteRow(inA), addShim, removeShim,
      probeAbove("above", lock),
    }
  }

  // An accepted candidate owes no more than the base, and a locked directory gained no leaf.
  val debtNonIncreasing = accepted implies debt(rowA) + debt(rowB) <= debt(BASE_ROW_A)
  val lockedDirsClosed = accepted implies ((rowA > 0 implies a.fresh == 0) and (rowB > 0 implies leafCount(b) == 0))
  val rowsAgainstBaseDominate = all {
    rowB > 0 implies verdictB == "newRow",
    rowA > BASE_ROW_A implies verdictA == "raisedRow",
  }
  val candidateRoleWeaker = all {
    verdictA == "clean" implies candVerdictA == "clean",
    verdictB == "clean" implies candVerdictB == "clean",
  }
  val shimRejected = shim implies not(accepted)
  val bounded = all {
    a.base >= 0, a.fresh >= 0, b.base >= 0, b.fresh >= 0, unused(true) >= 0, unused(false) >= 0,
  }
  val aboveBaseline = all {
    aboveLock implies aboveVerdict == "refused",
    not(aboveLock) implies aboveVerdict == "accepted",
  }
  val invariant = all {
    debtNonIncreasing, lockedDirsClosed, rowsAgainstBaseDominate, candidateRoleWeaker, shimRejected, bounded,
    aboveBaseline,
  }

  run swapTest = init.then(swapLeaf(true, true)).expect(verdictA == "closedDirAddition" and candVerdictA == "clean")
  run addTest = init.then(addLeaf(true, false)).expect(verdictA == "closedDirAddition" and candVerdictA == "growth")
  run moveIntoLockedTest = init.then(addLeaf(false, false)).then(moveCluster(false))
    .expect(verdictA == "closedDirAddition" and verdictB == "clean")
  run moveOutTest = init.then(moveCluster(true)).then(all { verdictB == "overflow", verdictA == "stale", deleteRow(true) })
    .then(addRow(false)).expect(verdictA == "clean" and verdictB == "newRow" and candVerdictB == "clean")
  run raiseTest = init.then(raiseRow(true)).expect(verdictA == "raisedRow" and candVerdictA == "tighten")
  run lowerTest = init.then(removeLeaf(true, true)).then(all { verdictA == "stale", deleteRow(true) })
    .then(addLeaf(true, true)).expect(verdictA == "overflow")
  run returnTest = init.then(addLeaf(false, false)).then(addLeaf(false, false)).then(removeLeaf(true, true))
    .then(addLeaf(false, true)).then(removeLeaf(false, true)).then(addLeaf(true, true))
    .expect(verdictA == "clean" and verdictB == "clean")
  run readdRowTest = init.then(deleteRow(true)).then(all { verdictA == "overflow", addRow(true) }).expect(verdictA == "clean")
  run shimTest = init.then(addShim).then(all { not(accepted), removeShim }).expect(accepted)
  run tightenTest = init.then(raiseRow(true)).then(all { candVerdictA == "tighten", lowerRow(true) }).expect(accepted)
  run verifyAboveTest = init.then(probeAbove("aboveLocked", true)).then(probeAbove("aboveExternal", false))
    .expect(aboveLock == false and aboveVerdict == "accepted" and invariant)
}
