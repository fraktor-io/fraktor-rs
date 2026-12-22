// SPDX-License-Identifier: Apache-2.0
// spec-kind: boundary
// Execution of the named runs of the specs under tools/ (Refs #2279):
// - A pull request checks the specs whose content, imports or registration changed.
//   Every other event checks every spec.
// - A checked spec passes only when quint read it, it defines a run, and every run of every
//   module of the file was executed and passed.
// - The check exits 0 only when every checked spec passed.
module quint_tool_runs {
  // One spec under tools/, numbered by `id` within its repository.
  // selected: the change selection of #2244 names the spec.
  // readable: `quint parse` exits 0.
  // mainRuns: passing runs in the main module.
  // otherRuns: passing runs in another module of the same file.
  // unnamedRuns: runs whose name does not end in `Test`; `quint test` leaves them out.
  // failingRuns: runs in the main module whose expectation is false.
  type Spec = {
    id: int,
    selected: bool,
    readable: bool,
    mainRuns: int,
    otherRuns: int,
    unnamedRuns: int,
    failingRuns: int,
  }

  type Case = { pullRequest: bool, specs: List[Spec] }

  var index: int
  var lastCase: Case
  var lastVerdicts: int -> str
  var lastExit: int

  pure def isChecked(pullRequest: bool, selected: bool): bool =
    not(pullRequest) or selected

  pure def verdictOf(s: Spec): str =
    if (not(s.readable)) "unreadable"
    else if (s.mainRuns + s.otherRuns + s.unnamedRuns + s.failingRuns == 0) "no-run"
    else if (s.unnamedRuns > 0) "not-executed"
    else if (s.failingRuns > 0) "failed"
    else "passed"

  pure def specsOf(c: Case): Set[Spec] = c.specs.foldl(Set(), (acc, s) => acc.union(Set(s)))

  pure def verdictsOf(c: Case): int -> str = {
    val checked = specsOf(c).filter(s => isChecked(c.pullRequest, s.selected))
    checked.map(s => (s.id, verdictOf(s))).setToMap()
  }

  pure def spec(id: int, selected: bool, mainRuns: int, otherRuns: int, unnamedRuns: int, failingRuns: int): Spec = {
    id: id,
    selected: selected,
    readable: true,
    mainRuns: mainRuns,
    otherRuns: otherRuns,
    unnamedRuns: unnamedRuns,
    failingRuns: failingRuns,
  }

  pure val cases: List[Case] = [
    // 0: a pull request that changes no spec executes nothing
    { pullRequest: true, specs: [spec(0, false, 0, 0, 0, 1)] },
    // 1: a pull request executes only the changed spec
    { pullRequest: true, specs: [spec(0, true, 2, 0, 0, 0), spec(1, false, 0, 0, 0, 1)] },
    // 2: every other event executes every spec
    { pullRequest: false, specs: [spec(0, true, 1, 0, 0, 0), spec(1, false, 2, 0, 0, 0)] },
    // 3: a failing run fails the check, and the other spec is still reported
    { pullRequest: false, specs: [spec(0, false, 1, 0, 0, 0), spec(1, false, 1, 0, 0, 1)] },
    // 4: the runs are in a module other than the main one
    { pullRequest: true, specs: [spec(0, true, 0, 2, 0, 0)] },
    // 5: a run whose name quint does not select, beside one that passes
    { pullRequest: true, specs: [spec(0, true, 1, 0, 1, 0)] },
    // 6: a spec without a run
    { pullRequest: true, specs: [spec(0, true, 0, 0, 0, 0)] },
    // 7: a spec quint cannot read
    { pullRequest: false, specs: [{ ...spec(0, true, 1, 0, 0, 0), readable: false }] },
    // 8: an unexecuted run is reported before a failing one
    { pullRequest: false, specs: [spec(0, true, 0, 1, 1, 1)] },
  ]

  action init = all {
    index' = 0,
    lastCase' = { pullRequest: true, specs: [] },
    lastVerdicts' = Map(),
    lastExit' = -1,
  }

  action apply(c: Case): bool = {
    val verdicts = verdictsOf(c)
    all {
      index' = index + 1,
      lastCase' = c,
      lastVerdicts' = verdicts,
      lastExit' = if (verdicts.keys().forall(i => verdicts.get(i) == "passed")) 0 else 1,
    }
  }

  action step = {
    nondet pullRequest = Set(true, false).oneOf()
    nondet selected = Set(true, false).oneOf()
    nondet readable = Set(true, false).oneOf()
    nondet mainRuns = 0.to(2).oneOf()
    nondet otherRuns = 0.to(2).oneOf()
    nondet unnamedRuns = 0.to(1).oneOf()
    nondet failingRuns = 0.to(1).oneOf()
    nondet otherSelected = Set(true, false).oneOf()
    apply({
      pullRequest: pullRequest,
      specs: [
        { ...spec(0, selected, mainRuns, otherRuns, unnamedRuns, failingRuns), readable: readable },
        spec(1, otherSelected, 1, 0, 0, 0),
      ],
    })
  }

  action replay = apply(cases[index % cases.length()])

  // Off a pull request every spec is checked, and a changed spec always is.
  val nothingIsLeftOut = specsOf(lastCase).forall(s =>
    (not(lastCase.pullRequest) or s.selected) implies lastVerdicts.keys().contains(s.id))

  // A pull request executes no unchanged spec.
  val onlySelectedOnPullRequest = specsOf(lastCase).forall(s =>
    lastVerdicts.keys().contains(s.id) implies (not(lastCase.pullRequest) or s.selected))

  // A passed spec has a run, and quint executed all of them without a failure.
  val passedMeansAllRan = specsOf(lastCase).forall(s =>
    (lastVerdicts.keys().contains(s.id) and lastVerdicts.get(s.id) == "passed") iff and {
      lastVerdicts.keys().contains(s.id),
      s.readable,
      s.mainRuns + s.otherRuns > 0,
      s.unnamedRuns == 0,
      s.failingRuns == 0,
    })

  // The check is green only when every checked spec passed.
  val greenMeansPassed = index > 0 implies
    (lastExit == 0 iff lastVerdicts.keys().forall(i => lastVerdicts.get(i) == "passed"))

  val safe = and {
    nothingIsLeftOut,
    onlySelectedOnPullRequest,
    passedMeansAllRan,
    greenMeansPassed,
  }

  run pullRequestRunsOnlyChangedSpecsTest =
    init.then(apply(cases[1])).expect(lastVerdicts == Map(0 -> "passed") and lastExit == 0)

  run otherEventsRunEverySpecTest =
    init.then(apply(cases[2])).expect(lastVerdicts == Map(0 -> "passed", 1 -> "passed") and lastExit == 0)

  run failingRunFailsTest =
    init.then(apply(cases[3])).expect(lastVerdicts == Map(0 -> "passed", 1 -> "failed") and lastExit == 1)

  run otherModuleRunsCountTest =
    init.then(apply(cases[4])).expect(lastVerdicts == Map(0 -> "passed") and lastExit == 0)

  run unexecutedRunFailsTest =
    init.then(apply(cases[5])).expect(lastVerdicts == Map(0 -> "not-executed") and lastExit == 1)

  run specWithoutRunFailsTest =
    init.then(apply(cases[6])).expect(lastVerdicts == Map(0 -> "no-run") and lastExit == 1)

  run unreadableSpecFailsTest =
    init.then(apply(cases[7])).expect(lastVerdicts == Map(0 -> "unreadable") and lastExit == 1)

  run unexecutedBeforeFailedTest =
    init.then(apply(cases[8])).expect(lastVerdicts == Map(0 -> "not-executed") and lastExit == 1)
}
