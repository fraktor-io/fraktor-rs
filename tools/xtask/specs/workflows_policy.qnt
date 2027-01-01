// SPDX-License-Identifier: Apache-2.0
// spec-kind: boundary
module workflows_policy_continue_on_error_model {
  type Edit = { name: str, yamlValue: str, atJob: bool }
  pure val continueOnErrorCases: List[List[Edit]] = [
    [],
    [{name: "schedule-gate", yamlValue: "true", atJob: true}],
    [{name: "id-allocator", yamlValue: "false", atJob: true}],
    [{name: "wasm-browser-runtime", yamlValue: "${{ false }}", atJob: true}],
    [{name: "windows", yamlValue: "null", atJob: true}],
    [{name: "Report candidate MBT replay selection", yamlValue: "false", atJob: false}],
    [{name: "id-allocator", yamlValue: "true", atJob: true}, {name: "windows", yamlValue: "true", atJob: true}]
  ]
  pure def rejectedJob(edits: List[Edit]): str =
    edits.foldl("", (first, edit) => if (first == "" and edit.atJob) edit.name else first)
  pure val continueOnErrorSafe = continueOnErrorCases.indices().forall(i => {
    val edits = continueOnErrorCases[i]
    (rejectedJob(edits) == "") iff not(edits.indices().exists(j => edits[j].atJob))
  })
}

module workflows_policy_continue_on_error {
  import workflows_policy_continue_on_error_model.*
  var visited: int
  var status: int
  var job: str

  action visit(i: int): bool = {
    nondet edits = Set(continueOnErrorCases[i]).oneOf()
    val rejected = rejectedJob(edits)
    all {
      visited' = i + 1,
      status' = if (rejected == "") 0 else 1,
      job' = rejected,
    }
  }
  action init = visit(0)
  action step = visit(visited % continueOnErrorCases.length())
  run continueOnErrorTest = init.expect(continueOnErrorSafe)
}

module workflows_policy_check_needs_model {
  // What `check` of ci.yml reads about the jobs in front of it: how check-tests-workspace,
  // check-loom, check-tests, check-lints and check-lints-build ended, and the shards that
  // check-tests-workspace had beside the number that matrix-plan named. `absent` stands for a job
  // that `needs` does not name.
  type Needs = {
    workspace: str, loom: str, tests: str, lints: str, lintsBuild: str, planned: int, shards: int
  }
  pure val GREEN: Needs = {
    workspace: "success", loom: "success", tests: "success", lints: "success", lintsBuild: "success",
    planned: 4, shards: 4
  }
  pure val checkNeedsCases: List[Needs] = [
    GREEN,
    { ...GREEN, workspace: "failure" }, { ...GREEN, workspace: "cancelled" },
    { ...GREEN, workspace: "skipped" }, { ...GREEN, workspace: "absent" },
    { ...GREEN, loom: "failure" }, { ...GREEN, loom: "cancelled" },
    { ...GREEN, loom: "skipped" }, { ...GREEN, loom: "absent" },
    { ...GREEN, tests: "failure" }, { ...GREEN, tests: "cancelled" },
    { ...GREEN, tests: "skipped" }, { ...GREEN, tests: "absent" },
    { ...GREEN, lints: "failure" }, { ...GREEN, lints: "cancelled" },
    { ...GREEN, lints: "skipped" }, { ...GREEN, lints: "absent" },
    { ...GREEN, lintsBuild: "failure" }, { ...GREEN, lintsBuild: "cancelled" },
    { ...GREEN, lintsBuild: "skipped" }, { ...GREEN, lintsBuild: "absent" },
    // The matrix lost a shard, got one too many, or had a number that no plan gives.
    { ...GREEN, shards: 3 }, { ...GREEN, shards: 5 }, { ...GREEN, planned: 3, shards: 3 },
    { ...GREEN, planned: 1, shards: 1 },
    { ...GREEN, loom: "failure", shards: 3 },
  ]
  // `check` also runs after one of these jobs failed or never ran, so it asks for each by its name.
  // This is what stops it first: a job without success, then the shards. Nothing is "".
  pure def refusedBy(needs: Needs): str =
    if (needs.workspace != "success") "check-tests-workspace"
    else if (needs.loom != "success") "check-loom"
    else if (needs.tests != "success") "check-tests"
    else if (needs.lints != "success") "check-lints"
    else if (needs.lintsBuild != "success") "check-lints-build"
    else if (needs.shards != needs.planned or not(needs.planned.in(Set(1, 2, 4, 8, 16)))) "shards"
    else ""
  // `check` passes exactly when every job in front of it succeeded with every shard of the plan.
  pure val checkNeedsSafe: bool = checkNeedsCases.foldl(true, (safe, needs) => safe and
    ((refusedBy(needs) == "") iff and {
      Set(needs.workspace, needs.loom, needs.tests, needs.lints, needs.lintsBuild) == Set("success"),
      Set(1, 2, 4, 8, 16).exists(count => needs.planned == count and needs.shards == count),
    }))
}

module workflows_policy_check_needs {
  import workflows_policy_check_needs_model.*
  var visited: int
  var refused: str

  action visit(i: int): bool = {
    nondet needs = Set(checkNeedsCases[i]).oneOf()
    all { visited' = i + 1, refused' = refusedBy(needs) }
  }
  action init = visit(0)
  action step = visit(visited % checkNeedsCases.length())
  run checkNeedsTest = init.expect(checkNeedsSafe)
}

module workflows_policy_model {
  import workflows_policy_continue_on_error_model.continueOnErrorSafe
  import workflows_policy_check_needs_model.checkNeedsSafe
  // One cargo-mutants shard artifact as the aggregate reads it: shard.txt, exit-code.txt, the
  // length of mutants.json, and outcomes.json when cargo-mutants tested anything.
  type Shard = {
    dir: int, index: int, count: int, exit: int, outcomes: bool,
    listed: int, entries: int, total: int,
    caught: int, missed: int, timeout: int, unviable: int
  }
  type CargoRun = { baseline: str, shards: str, expected: int, artifacts: List[Shard] }
  // The baseline's measurements as the plan step reads them.
  type PlanRun = { mbt: bool, filter: str, factor: int, passed: int, secs: int, mutants: int, shards: int }
  type PolicyCase = {
    steps: int, distinct: int, skipped: int, write: bool, push: bool, main: bool,
    digits: int, pr: str, mq: str, fork: str, needs: int, tests: str, lints: str,
    producers: Set[str], receipts: int,
    leanIsolated: bool, leanSerial: bool, leanQueue: bool,
    ruleOk: bool
  }

  pure def shard(index: int, count: int, exit: int, caught: int, missed: int, timeout: int, unviable: int): Shard = {
    dir: index, index: index, count: count, exit: exit, outcomes: true,
    listed: caught + missed + timeout + unviable, entries: caught + missed + timeout + unviable,
    total: caught + missed + timeout + unviable,
    caught: caught, missed: missed, timeout: timeout, unviable: unviable
  }
  pure def emptyShard(index: int, count: int): Shard = shard(index, count, 0, 0, 0, 0, 0).with("outcomes", false)
  pure val cmRun: CargoRun = { baseline: "success", shards: "success", expected: 2,
    artifacts: [shard(0, 2, 0, 2, 0, 0, 1), emptyShard(1, 2)] }
  pure val cpRun: PlanRun = { mbt: false, filter: "absent", factor: 3, passed: 1657, secs: 11, mutants: 10713, shards: 64 }
  pure val clean: PolicyCase = {
    steps: 24, distinct: 24, skipped: 0, write: true, push: true, main: true,
    digits: 40, pr: "pr", mq: "mq", fork: "hosted", needs: 2, tests: "success", lints: "success",
    producers: Set("tests", "lints"), receipts: 2,
    leanIsolated: true, leanSerial: true, leanQueue: true,
    ruleOk: true
  }
  // Scenarios that violate a single boolean policy gate on an otherwise clean workflow.
  // Shapes that narrow only the real syn-check scan, and one the runs cannot see (#1873), are included.
  pure val singleFlagFaults: Set[str] = Set(
    "gate", "outputs", "guard", "unguarded", "unsharded", "cancelling", "regrouped",
    "heavy-push", "unscheduled", "bloated", "smoke-unsharded",
    "make-script", "make-core", "make-workspace", "make-shell", "make-rebound",
    "make-substitution", "make-second-command", "make-spacing", "make-latest", "make-no-command",
    "make-no-run", "make-dropped-flag", "make-swallowed-failure", "make-working-directory",
    "syn-twice", "syn-rules", "syn-layout", "syn-examples", "syn-swallowed", "syn-exit-one",
    "syn-ci", "syn-listed", "syn-trailing", "syn-env",
    "base-syn-unpinned", "base-syn-other-events", "cm-workflow"
  )
  pure val scenarios: List[str] = [
    "valid", "missing", "cache", "tag", "pr", "mq", "fork", "gate", "outputs", "needs", "guard",
    "duplicate", "skip", "cancelled", "late", "lost", "failed", "reentrant", "complete",
    "unguarded", "unsharded", "cancelling", "regrouped", "heavy-push", "unscheduled", "bloated",
    "smoke-unsharded", "make-script", "make-core", "make-workspace", "make-shell", "make-rebound",
    "make-substitution", "make-second-command", "make-spacing", "make-latest", "make-no-command",
    "make-no-run", "make-dropped-flag", "make-swallowed-failure", "make-working-directory",
    "syn-twice", "syn-rules", "syn-layout", "syn-examples", "syn-swallowed", "syn-exit-one",
    "syn-ci", "syn-listed", "syn-trailing", "syn-env", "lean-shared-run", "lean-parallel",
    "lean-single", "base-syn-unpinned", "base-syn-other-events",
    "cm-valid", "cm-baseline", "cm-shards-failure", "cm-shards-cancelled", "cm-shards-skipped",
    "cm-shard-failed", "cm-missing-shard", "cm-unexpected-shard", "cm-no-mutants", "cm-unrecorded",
    "cm-offset", "cm-exit-mismatch", "cm-timeout", "cm-missed", "cm-timeout-first", "cm-all-unviable",
    "cp-over-budget", "cp-edge-fits", "cp-edge-over", "cp-no-tests", "cp-no-mutants",
    "cm-shard-failed-rerun", "cp-filter-option", "cp-unfiltered-mbt", "cp-mbt-wait",
    "cp-long-baseline", "cm-workflow"
  ]

  pure def caseFor(s: str): PolicyCase =
    if (s == "missing") clean.with("steps", 23)
    else if (s == "cache") clean.with("main", false)
    else if (s == "tag") clean.with("digits", 0)
    else if (s == "pr") clean.with("pr", "mq")
    else if (s == "mq") clean.with("mq", "pr")
    else if (s == "fork") clean.with("fork", "pr")
    else if (s == "needs") clean.with("needs", 1)
    else if (s == "duplicate") clean.with("steps", 25)
    else if (s == "skip") clean.with("skipped", 1)
    else if (s == "cancelled") clean.with("tests", "cancelled")
    else if (s == "late") clean.with("lints", "cancelled")
    else if (s == "lost") clean.with("receipts", 1)
    else if (s == "failed") clean.with("lints", "failure")
    else if (s == "reentrant") clean.with("producers", Set("tests"))
    else if (s == "complete") clean.with("write", false).with("push", false)
    else if (s == "lean-shared-run") clean.with("leanIsolated", false)
    else if (s == "lean-parallel") clean.with("leanSerial", false)
    else if (s == "lean-single") clean.with("leanQueue", false)
    else if (singleFlagFaults.contains(s)) clean.with("ruleOk", false)
    else clean

  pure def cmFor(s: str): CargoRun =
    if (s == "cm-baseline") cmRun.with("baseline", "failure").with("shards", "skipped").with("artifacts", [])
    else if (s == "cm-shards-failure") cmRun.with("shards", "failure")
    else if (s == "cm-shards-cancelled") cmRun.with("shards", "cancelled")
    else if (s == "cm-shards-skipped") cmRun.with("shards", "skipped")
    else if (s == "cm-shard-failed") cmRun.with("shards", "failure")
      .with("artifacts", [shard(0, 2, 0, 2, 0, 0, 1), emptyShard(1, 2).with("exit", 1)])
    else if (s == "cm-missing-shard") cmRun.with("artifacts", [shard(0, 2, 0, 2, 0, 0, 1)])
    else if (s == "cm-unexpected-shard") cmRun.with("artifacts",
      [shard(0, 2, 0, 2, 0, 0, 1), emptyShard(1, 2), emptyShard(1, 2).with("dir", 2)])
    else if (s == "cm-no-mutants") cmRun.with("artifacts", [emptyShard(0, 2), emptyShard(1, 2)])
    else if (s == "cm-unrecorded") cmRun.with("artifacts",
      [shard(0, 2, 0, 0, 0, 0, 0).with("listed", 1), shard(1, 2, 0, 3, 0, 0, 0)])
    else if (s == "cm-offset") cmRun.with("artifacts",
      [shard(0, 2, 0, 3, 0, 0, 0).with("caught", 2), shard(1, 2, 0, 3, 0, 0, 0).with("caught", 4)])
    else if (s == "cm-exit-mismatch") cmRun.with("artifacts",
      [shard(0, 2, 2, 2, 0, 0, 1), emptyShard(1, 2)])
    else if (s == "cm-timeout") cmRun.with("artifacts",
      [shard(0, 2, 3, 2, 0, 1, 0), emptyShard(1, 2)])
    else if (s == "cm-missed") cmRun.with("artifacts",
      [shard(0, 2, 2, 2, 1, 0, 0), emptyShard(1, 2)])
    else if (s == "cm-timeout-first") cmRun.with("artifacts",
      [shard(0, 2, 3, 1, 1, 1, 0), emptyShard(1, 2)])
    else if (s == "cm-all-unviable") cmRun.with("artifacts",
      [shard(0, 2, 0, 0, 0, 0, 3), emptyShard(1, 2)])
    else if (s == "cm-shard-failed-rerun") cmRun
      .with("artifacts", [shard(0, 2, 0, 2, 0, 0, 1), emptyShard(1, 2).with("exit", 1)])
    else cmRun

  pure def cpFor(s: str): PlanRun =
    if (s == "cp-over-budget") cpRun.with("passed", 1840).with("secs", 600)
    else if (s == "cp-edge-fits") cpRun.with("secs", 117)
    else if (s == "cp-edge-over") cpRun.with("secs", 118)
    else if (s == "cp-no-tests") cpRun.with("passed", 0)
    else if (s == "cp-no-mutants") cpRun.with("mutants", 0)
    else if (s == "cp-filter-option") cpRun.with("filter", "option")
    else if (s == "cp-unfiltered-mbt") cpRun.with("mbt", true)
    else if (s == "cp-mbt-wait") cpRun.with("mbt", true).with("filter", "name").with("passed", 12).with("secs", 30)
    else if (s == "cp-long-baseline") cpRun.with("secs", 41)
    else cpRun

  var index: int
  var scenario: str
  var accepted: bool
  pure def verdict(a: Shard): str =
    if (not(Set(0, 2, 3).contains(a.exit))) "failed"
    else if (not(a.outcomes)) (if (a.exit == 0 and a.listed == 0) "empty" else "unaccounted")
    else if (a.entries != a.listed or a.total != a.listed
      or a.caught + a.missed + a.timeout + a.unviable != a.total) "unaccounted"
    else if (a.exit != (if (a.timeout > 0) 3 else if (a.missed > 0) 2 else 0)) "exit-mismatch"
    else if (a.unviable == a.total) "empty"
    else "tested"
  pure def judged(r) = r.artifacts.foldl(
    { seen: Set(), stray: false, failed: false, unaccounted: false, mismatch: false,
      tested: false, timeout: false, missed: false },
    (acc, a) =>
      if (a.count != r.expected or a.index >= r.expected or acc.seen.contains(a.index)) acc.with("stray", true)
      else {
        val v = verdict(a)
        acc.with("seen", acc.seen.union(Set(a.index)))
          .with("failed", acc.failed or v == "failed")
          .with("unaccounted", acc.unaccounted or v == "unaccounted")
          .with("mismatch", acc.mismatch or v == "exit-mismatch")
          .with("tested", acc.tested or v == "tested")
          .with("timeout", acc.timeout or (v == "tested" and a.timeout > 0))
          .with("missed", acc.missed or (v == "tested" and a.missed > 0))
      })
  pure def cargoFault(r: CargoRun): str = {
    val j = judged(r)
    if (r.baseline != "success") "cargo-mutants aggregate: baseline failed"
    else if (r.shards != "success") "cargo-mutants aggregate: a shard job did not succeed"
    else if (j.failed) "cargo-mutants aggregate: a shard failed"
    else if (j.seen.size() < r.expected) "cargo-mutants aggregate: a shard artifact is missing"
    else if (j.stray or j.seen.size() > r.expected) "cargo-mutants aggregate: unexpected shard count"
    else if (j.unaccounted) "cargo-mutants aggregate: mutant outcomes do not add up"
    else if (j.mismatch) "cargo-mutants aggregate: a shard's exit code disagrees with its outcomes"
    else if (not(j.tested)) "cargo-mutants aggregate: no mutants were tested"
    else if (j.timeout) "cargo-mutants aggregate: one or more mutants timed out"
    else if (j.missed) "cargo-mutants aggregate: one or more mutants were missed"
    else "none"
  }
  pure def largestShard(p: PlanRun): int =
    if (p.shards == 0) p.mutants else (p.mutants + p.shards - 1) / p.shards
  pure def baselineSecs(p: PlanRun): int = if (p.secs > 1800) 1800 else p.secs
  pure def filterFault(p: PlanRun): str =
    if (p.filter == "option")
      "cargo-mutants baseline: test_filter starts with '-', so Cargo would read it as an option"
    else if (p.mbt and p.filter == "absent")
      "cargo-mutants baseline: mbt=true needs a test_filter: every ignored replay takes about ten minutes"
    else "none"
  pure def planFault(p: PlanRun): str = {
    val f = filterFault(p)
    if (f != "none") f
    else if (p.passed == 0) "cargo-mutants plan: the baseline ran no test, so every mutant would be missed"
    else if (p.mutants == 0) "cargo-mutants plan: the files select no mutant"
    else if (largestShard(p) * baselineSecs(p) > 19800)
      "cargo-mutants plan: the largest shard needs more than 330 minutes even if each mutant only reran the baseline tests"
    else "none"
  }
  // Five times the baseline, but at least the longest dilated wait (60s, or 600s in the MBT
  // replays) times the time factor, plus cargo-mutants' 20s minimum.
  pure def planTimeout(p: PlanRun): int = {
    val floor = (if (p.mbt) 600 else 60) * p.factor + 20
    val five = baselineSecs(p) * 5
    if (five < floor) floor else five
  }
  pure def accepts(v: PolicyCase): bool = and {
    v.steps == 24, v.distinct == v.steps, v.skipped == 0, v.write implies (v.push and v.main),
    v.digits == 40, v.pr == "pr", v.mq == "mq", v.fork == "hosted",
    v.needs == 2, v.tests == "success", v.lints == "success",
    v.producers == Set("tests", "lints"), v.receipts == 2,
    v.leanIsolated, v.leanSerial, v.leanQueue,
    v.ruleOk
  }
  var fault: str
  // The aggregate's inputs, so the replay builds the shard artifacts from the trace itself.
  var cargo: CargoRun
  // The plan step's inputs and what it decides: a fault, or the per-mutant timeout.
  var plan: PlanRun
  var planned: str
  var timeout: int
  action visit(i: int): bool = {
    val s = scenarios[i]
    val c = caseFor(s)
    val cm = cmFor(s)
    val cp = cpFor(s)
    val cf = cargoFault(cm)
    val pf = planFault(cp)
    all {
      index' = i, scenario' = s, accepted' = (accepts(c) and cf == "none" and pf == "none"),
      fault' = cf, cargo' = cm, plan' = cp, planned' = pf, timeout' = planTimeout(cp)
    }
  }
  action step = visit((index + 1) % scenarios.length())
  pure def shouldRun(python, docs, changed, readable) =
    python or (not(docs) and (changed or not(readable)))
  pure val selectionSafe = Bool.forall(python => Bool.forall(docs =>
    Bool.forall(changed => Bool.forall(readable =>
      shouldRun(python, docs, changed, readable) ==
        (if (python) true else if (docs) false else not(readable and not(changed)))))))
  // A branch is running, main is waiting and another branch arrives (#1558).
  // A single pending slot at either level loses main before its proof starts.
  pure def enqueue(waiting, request, keepAll) = if (keepAll) waiting.append(request) else [request]
  pure def protectedProofs(v: PolicyCase): bool = {
    val runs = enqueue(["main"], "branch", v.leanIsolated)
    val proofs = runs.foldl([], (waiting, request) => enqueue(waiting, request, v.leanQueue))
    v.leanSerial and proofs == ["main", "branch"]
  }
  val safe = and {
    selectionSafe,
    continueOnErrorSafe,
    checkNeedsSafe,
    accepted == Set("valid", "complete", "cm-valid", "cp-edge-fits", "cp-mbt-wait", "cp-long-baseline")
      .contains(scenario),
    accepted implies fault == "none",
    accepted implies protectedProofs(caseFor(scenario)),
  }
}

module workflows_policy {
  import workflows_policy_model.*
  action init = visit(0)
  run selectionTest = init.then(all { assert(selectionSafe), step })
  run leanQueueTest = init
    .expect(protectedProofs(clean) and 51.to(53).forall(i => not(protectedProofs(caseFor(scenarios[i])))))
  run validTest = init.then(all { assert(accepted), step }).then(all { assert(not(accepted)), step })
}

module workflows_policy_verify {
  import workflows_policy_model.*
  // Verify safe inductively over every scenario and its successor transition, including wrap-around.
  action init = {
    nondet i = 0.to(scenarios.length() - 1).oneOf()
    visit(i)
  }
}
