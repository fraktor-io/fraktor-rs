// SPDX-License-Identifier: Apache-2.0
// Two checkouts: the base the checker was built from, and the scanned candidate.
// Function F is locked in the base by a cyclomatic and a cognitive row; function G
// is unlocked and starts at the limit. TWIN is a second definition with F's name in
// F's file, so F's key measures the higher of the two. A zero score is a deleted
// function, and a zero row is no row. A live function keeps cyclomatic >= 2 and cognitive >= 1,
// the smallest scores the replay builds with one `if`.
module complexity {
  pure val LIMIT = 15
  pure val MAX = 19
  type Pair = { cyc: int, cog: int }
  pure val BASE_F: Pair = { cyc: 17, cog: 16 }
  pure val START_G: Pair = { cyc: LIMIT, cog: LIMIT }
  pure val NONE: Pair = { cyc: 0, cog: 0 }
  type Verdicts = { fCyc: str, fCog: str, gCyc: str, gCog: str }

  var f: Pair
  var twin: Pair
  var g: Pair
  var rowF: Pair
  var rowG: Pair
  var event: str
  // What the base binary reports on the candidate checkout.
  var verdicts: Verdicts
  // What the candidate binary reports on its own checkout.
  var candVerdicts: Verdicts

  pure def judge(score: int, baseRow: int, row: int, shared: bool): str =
    if (row == 0) (if (score > LIMIT) "overflow" else "clean")
    else if (baseRow == 0) "newRow"
    else if (row > baseRow) "raisedRow"
    else if (score <= LIMIT) "stale"
    else if (shared) "sharedRow"
    else if (score > row) "growth"
    else if (score < row) "tighten"
    else "clean"

  pure def higher(a: Pair, b: Pair): Pair = {
    cyc: if (a.cyc > b.cyc) a.cyc else b.cyc, cog: if (a.cog > b.cog) a.cog else b.cog,
  }
  pure def judgeAll(nf: Pair, nt: Pair, ng: Pair, rf: Pair, rg: Pair, bf: Pair, bg: Pair): Verdicts = {
    val mf = higher(nf, nt)
    val shared = nf.cyc > 0 and nt.cyc > 0
    {
      fCyc: judge(mf.cyc, bf.cyc, rf.cyc, shared), fCog: judge(mf.cog, bf.cog, rf.cog, shared),
      gCyc: judge(ng.cyc, bg.cyc, rg.cyc, false), gCog: judge(ng.cog, bg.cog, rg.cog, false),
    }
  }
  pure def metric(p: Pair, cyc: bool): int = if (cyc) p.cyc else p.cog
  pure def withMetric(p: Pair, cyc: bool, v: int): Pair = if (cyc) p.with("cyc", v) else p.with("cog", v)
  pure def floor(cyc: bool): int = if (cyc) 2 else 1
  pure def debt(row: int): int = if (row > LIMIT) row - LIMIT else 0
  pure def clean(v: Verdicts): bool = all { v.fCyc == "clean", v.fCog == "clean", v.gCyc == "clean", v.gCog == "clean" }
  val accepted = clean(verdicts) and clean(candVerdicts)
  def score(isF: bool): Pair = if (isF) f else g
  def row(isF: bool): Pair = if (isF) rowF else rowG
  // What the checker measures for F's key.
  val measuredF = higher(f, twin)

  action observe(name: str, nf: Pair, nt: Pair, ng: Pair, rf: Pair, rg: Pair): bool = all {
    f' = nf, twin' = nt, g' = ng, rowF' = rf, rowG' = rg, event' = name,
    verdicts' = judgeAll(nf, nt, ng, rf, rg, BASE_F, NONE),
    candVerdicts' = judgeAll(nf, nt, ng, rf, rg, rf, rg),
  }
  action init = observe("init", BASE_F, NONE, START_G, BASE_F, NONE)
  action setScore(name: str, isF: bool, p: Pair): bool =
    observe(name, if (isF) p else f, twin, if (isF) g else p, rowF, rowG)
  action setRow(name: str, isF: bool, cyc: bool, cap: int): bool = {
    val r = withMetric(row(isF), cyc, cap)
    observe(name, f, twin, g, if (isF) r else rowF, if (isF) rowG else r)
  }
  action addTwin(p: Pair): bool = all { twin.cyc == 0, observe("addTwin", f, p, g, rowF, rowG) }
  action removeTwin = all { twin.cyc > 0, observe("removeTwin", f, NONE, g, rowF, rowG) }
  // A new same-named function takes over F's scores and F is hollowed out.
  action swapFn = all { f.cyc > 0, twin.cyc == 0, observe("swapFn", { cyc: 2, cog: 1 }, f, g, rowF, rowG) }

  action grow(isF: bool, cyc: bool): bool = all {
    score(isF).cyc > 0, metric(score(isF), cyc) < MAX,
    setScore("grow", isF, withMetric(score(isF), cyc, metric(score(isF), cyc) + 1)),
  }
  action shrink(isF: bool, cyc: bool): bool = all {
    score(isF).cyc > 0, metric(score(isF), cyc) > floor(cyc),
    setScore("shrink", isF, withMetric(score(isF), cyc, metric(score(isF), cyc) - 1)),
  }
  action removeFn(isF: bool): bool = all { score(isF).cyc > 0, setScore("removeFn", isF, NONE) }
  action restoreFn(isF: bool): bool = all {
    score(isF).cyc == 0, setScore("restoreFn", isF, if (isF) BASE_F else START_G),
  }
  action addRow(isF: bool, cyc: bool): bool = all {
    metric(row(isF), cyc) == 0, metric(score(isF), cyc) > LIMIT, setRow("addRow", isF, cyc, metric(score(isF), cyc)),
  }
  action raiseRow(isF: bool, cyc: bool): bool = all {
    metric(row(isF), cyc) > 0, metric(row(isF), cyc) < MAX, setRow("raiseRow", isF, cyc, metric(row(isF), cyc) + 1),
  }
  action lowerRow(isF: bool, cyc: bool): bool = all {
    metric(score(isF), cyc) > LIMIT, metric(row(isF), cyc) > metric(score(isF), cyc),
    setRow("lowerRow", isF, cyc, metric(score(isF), cyc)),
  }
  action deleteRow(isF: bool, cyc: bool): bool = all { metric(row(isF), cyc) > 0, setRow("deleteRow", isF, cyc, 0) }

  action step = {
    nondet isF = Set(true, false).oneOf()
    nondet cyc = Set(true, false).oneOf()
    nondet twinScores = Set(START_G, BASE_F).oneOf()
    any {
      grow(isF, cyc), shrink(isF, cyc), removeFn(isF), restoreFn(isF),
      addRow(isF, cyc), raiseRow(isF, cyc), lowerRow(isF, cyc), deleteRow(isF, cyc),
      addTwin(twinScores), removeTwin, swapFn,
    }
  }

  // An accepted candidate owes no more than the base.
  val debtNonIncreasing =
    accepted implies debt(rowF.cyc) + debt(rowF.cog) + debt(rowG.cyc) + debt(rowG.cog) <= debt(BASE_F.cyc) + debt(BASE_F.cog)
  // No accepted function scores above its base row, or above the limit when the base has no row.
  val scoresBounded = accepted implies all {
    measuredF.cyc <= BASE_F.cyc, measuredF.cog <= BASE_F.cog, g.cyc <= LIMIT, g.cog <= LIMIT,
  }
  // An accepted row records the exact score of a function still over the limit.
  val rowsExact = accepted implies all {
    rowF.cyc > 0 implies rowF.cyc == measuredF.cyc, rowF.cog > 0 implies rowF.cog == measuredF.cog,
    rowG.cyc == 0, rowG.cog == 0,
  }
  val rowsAgainstBaseDominate = all {
    rowG.cyc > 0 implies verdicts.gCyc == "newRow", rowG.cog > 0 implies verdicts.gCog == "newRow",
    rowF.cyc > BASE_F.cyc implies verdicts.fCyc == "raisedRow", rowF.cog > BASE_F.cog implies verdicts.fCog == "raisedRow",
  }
  val candidateRoleWeaker = all {
    verdicts.fCyc == "clean" implies candVerdicts.fCyc == "clean",
    verdicts.fCog == "clean" implies candVerdicts.fCog == "clean",
    verdicts.gCyc == "clean" implies candVerdicts.gCyc == "clean",
    verdicts.gCog == "clean" implies candVerdicts.gCog == "clean",
  }
  // An accepted locked name has a single definition, so no function hides under another's row.
  val lockedNameSingle = accepted implies ((rowF.cyc > 0 or rowF.cog > 0) implies not(f.cyc > 0 and twin.cyc > 0))
  val bounded = all {
    f.cyc <= MAX, f.cog <= MAX, g.cyc <= MAX, g.cog <= MAX, twin.cyc <= MAX, twin.cog <= MAX,
    f.cyc == 0 iff f.cog == 0, g.cyc == 0 iff g.cog == 0, twin.cyc == 0 iff twin.cog == 0,
  }
  val invariant = all {
    debtNonIncreasing, scoresBounded, rowsExact, lockedNameSingle, rowsAgainstBaseDominate, candidateRoleWeaker, bounded,
  }

  run overflowTest = init.then(grow(false, true)).expect(verdicts.gCyc == "overflow" and candVerdicts.gCyc == "overflow")
  run newRowTest = init.then(grow(false, false)).then(addRow(false, false))
    .expect(verdicts.gCog == "newRow" and candVerdicts.gCog == "clean")
  run raiseTest = init.then(raiseRow(true, true)).expect(verdicts.fCyc == "raisedRow" and candVerdicts.fCyc == "tighten")
  run growthTest = init.then(grow(true, false)).expect(verdicts.fCog == "growth" and candVerdicts.fCog == "growth")
  run tightenTest = init.then(shrink(true, true)).then(all { verdicts.fCyc == "tighten", lowerRow(true, true) })
    .expect(accepted)
  run staleTest = init.then(shrink(true, false)).then(all { verdicts.fCog == "stale", deleteRow(true, false) })
    .expect(accepted)
  run removeTest = init.then(removeFn(true)).then(all { verdicts.fCyc == "stale", verdicts.fCog == "stale", deleteRow(true, true) })
    .then(deleteRow(true, false)).expect(accepted)
  run readdTest = init.then(deleteRow(true, true)).then(all { verdicts.fCyc == "overflow", addRow(true, true) }).expect(accepted)
  run swapTest = init.then(swapFn)
    .expect(verdicts.fCyc == "sharedRow" and verdicts.fCog == "sharedRow" and candVerdicts.fCyc == "sharedRow")
  run twinTest = init.then(addTwin(START_G)).then(all { verdicts.fCog == "sharedRow", candVerdicts.fCog == "sharedRow", removeTwin })
    .expect(accepted)
  run restoreTest = init.then(removeFn(true)).then(restoreFn(true)).expect(accepted)
}
