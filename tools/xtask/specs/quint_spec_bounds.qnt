// SPDX-License-Identifier: Apache-2.0
// spec-kind: boundary
// Size of the Quint specs (Refs #2222):
// - A spec has at most 600 lines, or at most the cap of its row in the list of oversized specs.
// - A spec with a row has no more lines than in the base.
// - Rows are only lowered or deleted. A cap is the smallest multiple of 50 the spec fits.
// - A spec that already exceeded its limit in the base passes while it does not grow. Without a
//   base (the scheduled run on main) nothing excuses it.
// - A change that makes a listed spec shorter adds no spec.
module quint_spec_bounds {
  // lines, cap: the spec and its row in the change. lines -1: deleted. cap 0: no row.
  // baseLines, baseCap: the same in the base. baseLines -1: the base has no such spec.
  type Spec = { id: int, lines: int, cap: int, baseLines: int, baseCap: int }

  // hasBase: false in a run on main.
  // baseChecks: the base has this check. The change that adds the check brings the first rows.
  type Case = { hasBase: bool, baseChecks: bool, specs: List[Spec] }

  var index: int
  var lastCase: Case
  var lastVerdicts: int -> str
  var lastExit: int

  pure val CEILING = 600
  pure val STEP = 50
  pure val passing = Set("within", "oversized-quint-spec", "inherited-overflow")

  pure def limitOf(cap: int): int = if (cap == 0) CEILING else cap

  pure def baseCapOf(c: Case, s: Spec): int = if (c.baseChecks) s.baseCap else s.cap

  pure def isInherited(c: Case, s: Spec): bool = and {
    c.hasBase,
    s.baseLines > limitOf(baseCapOf(c, s)),
    s.lines <= s.baseLines,
    limitOf(s.cap) == limitOf(baseCapOf(c, s)),
  }

  pure def verdictOf(c: Case, s: Spec): str =
    if (s.cap != 0 and (s.cap <= CEILING or s.cap % STEP != 0)) "malformed-row"
    else if (s.cap != 0 and s.lines <= CEILING) "needless-row"
    else if (s.cap != 0 and c.hasBase and (s.baseLines < 0 or baseCapOf(c, s) == 0)) "new-row"
    else if (s.cap != 0 and c.hasBase and s.cap > baseCapOf(c, s)) "raised-row"
    else if (s.cap != 0 and c.hasBase and s.lines > s.baseLines) "grown-spec"
    else if (s.cap - s.lines >= STEP) "loose-row"
    else if (s.lines > limitOf(s.cap)) { if (isInherited(c, s)) "inherited-overflow" else "too-long" }
    else if (s.cap != 0) "oversized-quint-spec"
    else "within"

  pure def specsOf(c: Case): Set[Spec] = c.specs.foldl(Set(), (acc, s) => acc.union(Set(s)))

  pure def shrank(c: Case, s: Spec): bool =
    c.hasBase and s.baseLines >= 0 and baseCapOf(c, s) != 0 and s.lines < s.baseLines

  pure def isUncheckedSplit(c: Case): bool = and {
    specsOf(c).exists(s => shrank(c, s)),
    c.hasBase and specsOf(c).exists(s => s.baseLines < 0),
  }

  pure def verdictsOf(c: Case): int -> str =
    specsOf(c).filter(s => s.lines >= 0).map(s => (s.id, verdictOf(c, s))).setToMap()

  pure def spec(lines: int, cap: int, baseLines: int, baseCap: int): Spec =
    { id: 0, lines: lines, cap: cap, baseLines: baseLines, baseCap: baseCap }

  pure def change(s: Spec): Case = { hasBase: true, baseChecks: true, specs: [s] }

  pure def onMain(s: Spec): Case = { hasBase: false, baseChecks: true, specs: [s] }

  pure val cases: List[Case] = [
    // 0, 1: a new spec at the ceiling and one line over it
    change(spec(600, 0, -1, 0)),
    change(spec(601, 0, -1, 0)),
    // 2: a listed spec grows within its cap
    change(spec(650, 650, 640, 650)),
    // 3: a listed spec grows beyond its cap
    change(spec(651, 650, 650, 650)),
    // 4, 5, 6: a spec that exceeded the ceiling in the base stays, shrinks or grows by one line
    change(spec(640, 0, 640, 0)),
    change(spec(620, 0, 640, 0)),
    change(spec(641, 0, 640, 0)),
    // 7: the same spec on main
    onMain(spec(640, 0, 640, 0)),
    // 8: deleting the row does not turn the spec into an inherited overflow
    change(spec(700, 0, 700, 700)),
    // 9: a row for a spec that had none
    change(spec(640, 650, 640, 0)),
    // 10: a row for a new spec
    change(spec(640, 650, -1, 0)),
    // 11: a cap raised for a spec that exceeded it in the base
    change(spec(655, 700, 655, 650)),
    // 12, 13: a listed spec shrinks to a lower multiple of 50, with the old and with the new cap
    change(spec(650, 700, 690, 700)),
    change(spec(650, 650, 690, 700)),
    // 14, 15: a listed spec shrinks to the ceiling, with and without its row
    change(spec(600, 650, 640, 650)),
    change(spec(600, 0, 640, 650)),
    // 16: a cap that is no multiple of 50
    change(spec(640, 640, 640, 650)),
    // 17: the change that adds the check brings the first rows
    { hasBase: true, baseChecks: false, specs: [spec(640, 650, 640, 0)] },
    // 18: a listed spec is split
    { hasBase: true, baseChecks: true, specs: [spec(600, 0, 700, 700), { ...spec(100, 0, -1, 0), id: 1 }] },
    // 19: a listed spec is deleted and a spec is added
    { hasBase: true, baseChecks: true, specs: [spec(-1, 0, 700, 700), { ...spec(100, 0, -1, 0), id: 1 }] },
    // 20: a spec is added beside a listed one
    { hasBase: true, baseChecks: true, specs: [spec(700, 700, 700, 700), { ...spec(100, 0, -1, 0), id: 1 }] },
    // 21: a listed spec over its cap in the base shrinks but still exceeds it
    change(spec(655, 650, 660, 650)),
    // 22, 23: a listed spec on main, within its cap and one line over it
    onMain(spec(650, 650, 640, 650)),
    onMain(spec(651, 650, 640, 650)),
  ]

  action init = all {
    index' = 0,
    lastCase' = { hasBase: true, baseChecks: true, specs: [] },
    lastVerdicts' = Map(),
    lastExit' = -1,
  }

  action apply(c: Case): bool = {
    val verdicts = verdictsOf(c)
    val green = verdicts.keys().forall(i => passing.contains(verdicts.get(i))) and not(isUncheckedSplit(c))
    all {
      index' = index + 1,
      lastCase' = c,
      lastVerdicts' = verdicts,
      lastExit' = if (green) 0 else 1,
    }
  }

  pure val sizes = Set(-1, 600, 601, 640, 650, 651, 660, 700)
  pure val caps = Set(0, 600, 640, 650, 700)

  action step = {
    nondet hasBase = Set(true, false).oneOf()
    nondet baseChecks = Set(true, false).oneOf()
    nondet lines = sizes.exclude(Set(-1)).oneOf()
    nondet cap = caps.oneOf()
    nondet baseLines = sizes.oneOf()
    nondet baseCap = caps.oneOf()
    nondet added = Set(true, false).oneOf()
    val main = spec(lines, cap, baseLines, baseCap)
    apply({
      hasBase: hasBase,
      baseChecks: baseChecks,
      specs: [main, { id: 1, lines: 100, cap: 0, baseLines: if (added) -1 else 100, baseCap: 0 }],
    })
  }

  action replay = apply(cases[index % cases.length()])

  val present = specsOf(lastCase).filter(s => s.lines >= 0)

  // A spec over its limit passes only when the base had the same limit and no fewer lines.
  val overflowNeverGrows = lastExit == 0 implies present.forall(s =>
    s.lines > limitOf(s.cap) implies and {
      lastCase.hasBase,
      s.lines <= s.baseLines,
      limitOf(s.cap) == limitOf(baseCapOf(lastCase, s)),
    })

  // A listed spec of a passing change has not grown, even within its cap.
  val listedNeverGrows = (lastExit == 0 and lastCase.hasBase) implies present.forall(s =>
    s.cap != 0 implies s.lines <= s.baseLines)

  // A passing change has no row the base lacks and no higher cap.
  val capsNeverRise = (lastExit == 0 and lastCase.hasBase) implies present.forall(s =>
    s.cap != 0 implies s.baseLines >= 0 and s.cap <= baseCapOf(lastCase, s))

  // A row that passes belongs to an oversized spec, and no lower multiple of 50 fits it.
  val rowsAreTight = lastExit == 0 implies present.forall(s =>
    s.cap != 0 implies s.lines > CEILING and s.cap % STEP == 0 and s.cap - s.lines < STEP)

  val noUncheckedSplit = lastExit == 0 implies not(isUncheckedSplit(lastCase))

  // The check is red only for a reason it names.
  val redHasAReason = lastExit == 1 implies or {
    isUncheckedSplit(lastCase),
    lastVerdicts.keys().exists(i => not(passing.contains(lastVerdicts.get(i)))),
  }

  val safe = and {
    overflowNeverGrows,
    listedNeverGrows,
    capsNeverRise,
    rowsAreTight,
    noUncheckedSplit,
    redHasAReason,
  }

  run ceilingTest = init
    .then(apply(cases[0])).expect(lastVerdicts == Map(0 -> "within") and lastExit == 0)
    .then(apply(cases[1])).expect(lastVerdicts == Map(0 -> "too-long") and lastExit == 1)

  run listedSpecNeverGrowsTest = init
    .then(apply(cases[2])).expect(lastVerdicts == Map(0 -> "grown-spec") and lastExit == 1)
    .then(apply(cases[3])).expect(lastVerdicts == Map(0 -> "grown-spec") and lastExit == 1)
    .then(apply(cases[22])).expect(lastVerdicts == Map(0 -> "oversized-quint-spec") and lastExit == 0)
    .then(apply(cases[23])).expect(lastVerdicts == Map(0 -> "too-long") and lastExit == 1)

  run overflowOfTheBaseMayOnlyShrinkTest = init
    .then(apply(cases[4])).expect(lastVerdicts == Map(0 -> "inherited-overflow") and lastExit == 0)
    .then(apply(cases[5])).expect(lastVerdicts == Map(0 -> "inherited-overflow") and lastExit == 0)
    .then(apply(cases[6])).expect(lastVerdicts == Map(0 -> "too-long") and lastExit == 1)
    .then(apply(cases[21])).expect(lastVerdicts == Map(0 -> "inherited-overflow") and lastExit == 0)

  run mainHasNoExcuseTest = init
    .then(apply(cases[7])).expect(lastVerdicts == Map(0 -> "too-long") and lastExit == 1)

  run rowsAreNeverAddedOrRaisedTest = init
    .then(apply(cases[8])).expect(lastVerdicts == Map(0 -> "too-long") and lastExit == 1)
    .then(apply(cases[9])).expect(lastVerdicts == Map(0 -> "new-row") and lastExit == 1)
    .then(apply(cases[10])).expect(lastVerdicts == Map(0 -> "new-row") and lastExit == 1)
    .then(apply(cases[11])).expect(lastVerdicts == Map(0 -> "raised-row") and lastExit == 1)
    .then(apply(cases[16])).expect(lastVerdicts == Map(0 -> "malformed-row") and lastExit == 1)
    .then(apply(cases[17])).expect(lastVerdicts == Map(0 -> "oversized-quint-spec") and lastExit == 0)

  run rowsFollowAShorterSpecTest = init
    .then(apply(cases[12])).expect(lastVerdicts == Map(0 -> "loose-row") and lastExit == 1)
    .then(apply(cases[13])).expect(lastVerdicts == Map(0 -> "oversized-quint-spec") and lastExit == 0)
    .then(apply(cases[14])).expect(lastVerdicts == Map(0 -> "needless-row") and lastExit == 1)
    .then(apply(cases[15])).expect(lastVerdicts == Map(0 -> "within") and lastExit == 0)

  run splitWaitsForItsCheckTest = init
    .then(apply(cases[18])).expect(lastVerdicts == Map(0 -> "within", 1 -> "within") and lastExit == 1)
    .then(apply(cases[19])).expect(lastVerdicts == Map(1 -> "within") and lastExit == 1)
    .then(apply(cases[20])).expect(lastVerdicts == Map(0 -> "oversized-quint-spec", 1 -> "within") and lastExit == 0)
}
