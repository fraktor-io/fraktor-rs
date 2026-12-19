// SPDX-License-Identifier: Apache-2.0
// spec-kind: boundary
module workflows_policy {
  // The baseline's measurements and the job the plan step guards, as the plan step reads them.
  // tests: every listed test with whether this run selects it and its longest dilated wait.
  pure val cpRun = { mbt: false, filter: "absent", factor: 3, passed: 1657, secs: 11, mutants: 10713, shards: 64,
    jobMinutes: 360, tests: [{ selected: true, wait: 60 }] }
  pure val clean = { scenario: "valid", steps: 24, distinct: 24, skipped: 0, write: true,
    push: true, main: true, digits: 40, pr: "pr", mq: "mq", fork: "hosted",
    gate: true, outputs: true, needs: 2, guard: true, tests: "success", lints: "success",
    producers: Set("tests","lints"), receipts: 2,
    block: true, sha: true, cancelReviewed: true, groupReviewed: true,
    heavyOnPush: false, heavyHourly: true, smokeShape: true, smokeSha: true,
    makePlain: true, makeCore: true, makeRoot: true, makeCargo: true,
    makeBound: true, makeArgs: true, makeInvocation: true, makeAction: true, makeCommand: true, makeRun: true,
    makeFailure: true, makeCwd: true, cp: cpRun }
  pure val cases = [
    clean, clean.with("scenario","missing").with("steps",23),
    clean.with("scenario","cache").with("main",false),
    clean.with("scenario","tag").with("digits",0),
    clean.with("scenario","pr").with("pr","mq"), clean.with("scenario","mq").with("mq","pr"),
    clean.with("scenario","fork").with("fork","pr"),
    clean.with("scenario","gate").with("gate",false), clean.with("scenario","outputs").with("outputs",false),
    clean.with("scenario","needs").with("needs",1), clean.with("scenario","guard").with("guard",false),
    clean.with("scenario","duplicate").with("steps",25), clean.with("scenario","skip").with("skipped",1),
    clean.with("scenario","cancelled").with("tests","cancelled"),
    clean.with("scenario","late").with("lints","cancelled"),
    clean.with("scenario","lost").with("receipts",1),
    clean.with("scenario","failed").with("lints","failure"),
    clean.with("scenario","reentrant").with("producers",Set("tests")),
    clean.with("scenario","complete").with("write",false).with("push",false),
    clean.with("scenario","unguarded").with("block",false),
    clean.with("scenario","unsharded").with("sha",false),
    clean.with("scenario","cancelling").with("cancelReviewed",false),
    clean.with("scenario","regrouped").with("groupReviewed",false),
    clean.with("scenario","heavy-push").with("heavyOnPush",true),
    clean.with("scenario","unscheduled").with("heavyHourly",false),
    clean.with("scenario","bloated").with("smokeShape",false),
    clean.with("scenario","smoke-unsharded").with("smokeSha",false),
    clean.with("scenario","make-script").with("makePlain",false),
    clean.with("scenario","make-core").with("makeCore",false),
    clean.with("scenario","make-workspace").with("makeRoot",false),
    clean.with("scenario","make-shell").with("makeCargo",false),
    clean.with("scenario","make-rebound").with("makeBound",false),
    clean.with("scenario","make-substitution").with("makeArgs",false),
    clean.with("scenario","make-second-command").with("makeInvocation",false),
    clean.with("scenario","make-spacing").with("makeInvocation",false),
    clean.with("scenario","make-latest").with("makeAction",false),
    clean.with("scenario","make-no-command").with("makeCommand",false),
    clean.with("scenario","make-no-run").with("makeRun",false),
    clean.with("scenario","make-dropped-flag").with("makeArgs",false),
    clean.with("scenario","make-swallowed-failure").with("makeFailure",false),
    clean.with("scenario","make-working-directory").with("makeCwd",false),
    clean.with("scenario","cp-over-budget").with("cp", cpRun.with("passed", 1840).with("secs", 600)),
    clean.with("scenario","cp-edge-fits").with("cp", cpRun.with("secs", 117)),
    clean.with("scenario","cp-edge-over").with("cp", cpRun.with("secs", 118)),
    clean.with("scenario","cp-no-tests").with("cp", cpRun.with("passed", 0)),
    clean.with("scenario","cp-no-mutants").with("cp", cpRun.with("mutants", 0)),
    clean.with("scenario","cp-filter-option").with("cp", cpRun.with("filter", "option")),
    clean.with("scenario","cp-unfiltered-mbt").with("cp", cpRun.with("mbt", true)),
    clean.with("scenario","cp-mbt-wait").with("cp", cpRun.with("mbt", true).with("filter", "name")
      .with("passed", 12).with("secs", 30).with("tests", [{ selected: true, wait: 600 }])),
    clean.with("scenario","cp-long-baseline").with("cp", cpRun.with("secs", 41)),
    clean.with("scenario","cp-job-fits").with("cp", cpRun.with("filter", "name").with("passed", 12).with("secs", 15)
      .with("mutants", 40).with("shards", 1).with("jobMinutes", 40)),
    clean.with("scenario","cp-job-limit").with("cp", cpRun.with("filter", "name").with("passed", 12).with("secs", 16)
      .with("mutants", 40).with("shards", 1).with("jobMinutes", 40)),
    clean.with("scenario","cp-unselected-wait").with("cp", cpRun.with("mbt", true).with("filter", "name")
      .with("passed", 30).with("secs", 12).with("mutants", 36).with("shards", 1).with("jobMinutes", 40)
      .with("tests", [{ selected: true, wait: 0 }, { selected: false, wait: 600 }])),
    clean.with("scenario","cp-timeout-over-budget").with("cp", cpRun.with("mbt", true).with("filter", "name")
      .with("passed", 30).with("secs", 12).with("mutants", 36).with("shards", 1).with("jobMinutes", 40)
      .with("tests", [{ selected: true, wait: 600 }]))
  ]
  var index: int
  var scenario: str
  var accepted: bool
  pure def largestShard(p) =
    if (p.shards == 0) p.mutants else (p.mutants + p.shards - 1) / p.shards
  // A job's limit less 30 minutes for checkout, the toolchain, the baseline and the upload.
  pure def testBudget(p) = if (p.jobMinutes * 60 > 1800) p.jobMinutes * 60 - 1800 else 0
  pure def baselineSecs(p) = if (p.secs > 1800) 1800 else p.secs
  pure def filterFault(p) =
    if (p.filter == "option")
      "cargo-mutants baseline: test_filter starts with '-', so Cargo would read it as an option"
    else if (p.mbt and p.filter == "absent")
      "cargo-mutants baseline: mbt=true needs a test_filter: every ignored replay takes about ten minutes"
    else "none"
  pure def planFault(v) = {
    val p = v.cp
    if (filterFault(p) != "none") filterFault(p)
    else if (p.passed == 0) "cargo-mutants plan: the baseline ran no test, so every mutant would be missed"
    else if (p.mutants == 0) "cargo-mutants plan: the files select no mutant"
    else if (planTimeout(v) > testBudget(p)) "cargo-mutants plan: one mutant's timeout alone exceeds the job's limit"
    else if (largestShard(p) * baselineSecs(p) > testBudget(p))
      "cargo-mutants plan: the largest shard cannot finish within the job's limit even if each mutant only reran the baseline tests"
    else "none"
  }
  // The longest wait among the tests the run selects; an unselected test never raises it.
  pure def selectedWait(p) = p.tests.foldl(0, (longest, t) => if (t.selected and t.wait > longest) t.wait else longest)
  // Five times the baseline, but at least the longest selected dilated wait times the time factor,
  // plus cargo-mutants' 20s minimum.
  pure def planTimeout(v) = {
    val p = v.cp
    val floor = selectedWait(p) * p.factor + 20
    if (baselineSecs(p) * 5 < floor) floor else baselineSecs(p) * 5
  }
  pure def accepts(v) = and {
    v.steps == 24, v.distinct == v.steps, v.skipped == 0, v.write implies (v.push and v.main),
    v.digits == 40, v.pr == "pr", v.mq == "mq", v.fork == "hosted", v.gate, v.outputs,
    v.needs == 2, v.guard, v.tests == "success", v.lints == "success",
    v.producers == Set("tests","lints"), v.receipts == 2,
    v.block, v.sha, v.cancelReviewed, v.groupReviewed,
    not(v.heavyOnPush), v.heavyHourly, v.smokeShape, v.smokeSha,
    v.makePlain, v.makeCore, v.makeRoot, v.makeCargo,
    v.makeBound, v.makeArgs, v.makeInvocation, v.makeAction, v.makeCommand, v.makeRun, v.makeFailure, v.makeCwd,
    planFault(v) == "none"
  }
  // The plan step's inputs and what it decides: a fault, or the per-mutant timeout.
  var plan: { mbt: bool, filter: str, factor: int, passed: int, secs: int, mutants: int, shards: int,
    jobMinutes: int, tests: List[{ selected: bool, wait: int }] }
  var planned: str
  var timeout: int
  action visit(i: int): bool = all {
    index' = i, scenario' = cases[i].scenario, accepted' = accepts(cases[i]),
    plan' = cases[i].cp, planned' = planFault(cases[i]), timeout' = planTimeout(cases[i])
  }
  action init = visit(0)
  action step = visit((index+1) % cases.length())
  pure def shouldRun(python, docs, changed, readable) =
    python or (not(docs) and (changed or not(readable)))
  pure val selectionSafe = Bool.forall(python => Bool.forall(docs =>
    Bool.forall(changed => Bool.forall(readable =>
      shouldRun(python, docs, changed, readable) ==
        (if (python) true else if (docs) false else not(readable and not(changed)))))))
  run selectionTest = init.then(all { assert(selectionSafe), step })
  val safe = selectionSafe and (accepted == Set("valid", "complete", "cp-edge-fits", "cp-mbt-wait", "cp-long-baseline", "cp-job-fits",
      "cp-unselected-wait")
      .contains(scenario))
  run validTest = init.then(all {assert(accepted), step}).then(all {assert(not(accepted)), step})
}
