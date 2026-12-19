// SPDX-License-Identifier: Apache-2.0
// spec-kind: boundary
// Which specs ci.yml's quint job checks on a pull request (Refs #1352): quint-pr-specs runs
// scripts/quint-check-specs.sh on the crates/*/specs/*.qnt files the pull request adds or
// modifies, and runs nothing when it changes none. The hourly run on main checks every spec.
module quint_pr_specs {
  // One path of `git diff --name-only <base> HEAD`, numbered by `id` within its pull request.
  // place:
  //   spec    crates/<crate>/specs/<name>.qnt, a file of the glob of scripts/quint-check-specs.sh
  //   nested  a .qnt in a directory under crates/<crate>/specs
  //   tools   a .qnt outside crates, such as tools/xtask/specs
  //   hidden  crates/<crate>/specs/.<name>.qnt, which the glob does not match
  //   other   a file that is not a .qnt, such as crates/<crate>/specs/<name>.json
  // present: the file exists at the head; false when the pull request deletes it.
  type Change = { id: int, place: str, present: bool }
  // base: git can diff the base against the head. scriptOk: the script exits 0.
  type Pr = { changes: List[Change], base: bool, scriptOk: bool }

  var index: int
  var lastPr: Pr
  var lastChecked: Set[int]
  var lastRan: bool
  var lastExit: int

  pure def checked(c: Change): bool = c.place == "spec" and c.present

  pure def selection(pr: Pr): Set[int] =
    if (pr.base) pr.changes.select(c => checked(c)).foldl(Set(), (s, c) => s.union(Set(c.id))) else Set()

  pure val prs: List[Pr] = [
    { changes: [], base: true, scriptOk: true },
    { changes: [{ id: 0, place: "other", present: true }], base: true, scriptOk: true },
    { changes: [{ id: 0, place: "spec", present: true }], base: true, scriptOk: true },
    { changes: [{ id: 0, place: "spec", present: false }], base: true, scriptOk: true },
    { changes: [{ id: 0, place: "nested", present: true }], base: true, scriptOk: true },
    { changes: [{ id: 0, place: "tools", present: true }], base: true, scriptOk: true },
    { changes: [{ id: 0, place: "hidden", present: true }], base: true, scriptOk: true },
    {
      changes: [
        { id: 0, place: "spec", present: true },
        { id: 1, place: "spec", present: false },
        { id: 2, place: "tools", present: true },
        { id: 3, place: "other", present: true },
        { id: 4, place: "spec", present: true },
      ],
      base: true,
      scriptOk: true,
    },
    { changes: [{ id: 0, place: "spec", present: true }], base: true, scriptOk: false },
    { changes: [{ id: 0, place: "spec", present: true }], base: false, scriptOk: true },
    {
      changes: [{ id: 0, place: "other", present: false }, { id: 1, place: "nested", present: false }],
      base: true,
      scriptOk: false,
    },
  ]

  action init = all {
    index' = 0,
    lastPr' = { changes: [], base: true, scriptOk: true },
    lastChecked' = Set(),
    lastRan' = false,
    lastExit' = -1,
  }

  action apply(pr: Pr): bool = {
    val chosen = selection(pr)
    val ran = chosen != Set()
    all {
      index' = index + 1,
      lastPr' = pr,
      lastChecked' = chosen,
      lastRan' = ran,
      lastExit' = if (not(pr.base)) 1 else if (ran and not(pr.scriptOk)) 1 else 0,
    }
  }

  action step = {
    nondet k = 0.to(prs.length() - 1).oneOf()
    apply(prs[k])
  }

  action replay = apply(prs[index % prs.length()])

  // Only a spec of the glob that the pull request leaves in place is checked: never a deleted
  // file, a nested or hidden one, a .qnt outside crates or a file that is not a .qnt.
  val onlyChangedSpecs = lastChecked.forall(i => lastPr.changes.foldl(false, (found, c) =>
    found or (c.id == i and c.place == "spec" and c.present)))

  // Every such spec is checked when the change can be read.
  val everyChangedSpec = lastPr.base implies lastPr.changes.foldl(true, (acc, c) =>
    acc and (c.place == "spec" and c.present implies lastChecked.contains(c.id)))

  // The script runs exactly when a spec is checked: a pull request that changes none runs nothing.
  val runsOnlyForSpecs = lastRan iff lastChecked != Set()

  // An unreadable change fails instead of passing as "no spec changed", and the script's failure
  // fails the step.
  val failClosed = index > 0 implies and {
    not(lastPr.base) implies (lastExit == 1 and not(lastRan)),
    lastExit == 0 iff (lastPr.base and (not(lastRan) or lastPr.scriptOk)),
  }

  val safe = onlyChangedSpecs and everyChangedSpec and runsOnlyForSpecs and failClosed

  run noSpecRunsNothingTest =
    init.then(apply(prs[1])).expect(not(lastRan) and lastExit == 0 and lastChecked == Set())

  run deletedSpecRunsNothingTest =
    init.then(apply(prs[3])).expect(not(lastRan) and lastExit == 0)

  run checksOnlyChangedSpecsTest =
    init.then(apply(prs[7])).expect(lastRan and lastChecked == Set(0, 4) and lastExit == 0)

  run unreadableDiffFailsTest =
    init.then(apply(prs[9])).expect(not(lastRan) and lastExit == 1)
}
