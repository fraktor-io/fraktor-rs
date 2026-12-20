// SPDX-License-Identifier: Apache-2.0
// spec-kind: boundary
module workflows_policy {
  // One cargo-mutants shard artifact as the aggregate reads it: shard.txt, exit-code.txt, the
  // length of mutants.json, and outcomes.json when cargo-mutants tested anything.
  pure def shard(index, count, exit, caught, missed, timeout, unviable) = {
    dir: index, index: index, count: count, exit: exit, outcomes: true,
    listed: caught + missed + timeout + unviable, entries: caught + missed + timeout + unviable,
    total: caught + missed + timeout + unviable,
    caught: caught, missed: missed, timeout: timeout, unviable: unviable }
  pure def emptyShard(index, count) = shard(index, count, 0, 0, 0, 0, 0).with("outcomes", false)
  pure val cmRun = { baseline: "success", shards: "success", expected: 2,
    artifacts: [shard(0, 2, 0, 2, 0, 0, 1), emptyShard(1, 2)] }
  // The baseline's measurements as the plan step reads them.
  pure val cpRun = { mbt: false, filter: "absent", factor: 3, passed: 1657, secs: 11, mutants: 10713, shards: 64 }
  pure val clean = { scenario: "valid", steps: 24, distinct: 24, skipped: 0, write: true,
    push: true, main: true, digits: 40, pr: "pr", mq: "mq", fork: "hosted",
    gate: true, outputs: true, needs: 2, guard: true, tests: "success", lints: "success",
    producers: Set("tests","lints"), receipts: 2,
    block: true, sha: true, cancelReviewed: true, groupReviewed: true,
    heavyOnPush: false, heavyHourly: true, smokeShape: true, smokeSha: true,
    makePlain: true, makeCore: true, makeRoot: true, makeCargo: true,
    makeBound: true, makeArgs: true, makeInvocation: true, makeAction: true, makeCommand: true, makeRun: true,
    makeFailure: true, makeCwd: true,
    synOne: true, synRules: true, synOptions: true, synPaths: true, synStatus: true,
    synReviewed: true, leanIsolated: true, leanSerial: true, leanQueue: true,
    baseSynSchedule: true, baseSynOther: true,
    cmWorkflow: true, cm: cmRun, cp: cpRun }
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
    clean.with("scenario","syn-twice").with("synOne",false),
    clean.with("scenario","syn-rules").with("synRules",false),
    clean.with("scenario","syn-layout").with("synOptions",false),
    clean.with("scenario","syn-examples").with("synPaths",false),
    clean.with("scenario","syn-swallowed").with("synStatus",false),
    // Shapes that narrow only the real scan, and one the runs cannot see (#1873).
    clean.with("scenario","syn-exit-one").with("synStatus",false),
    clean.with("scenario","syn-ci").with("synRules",false),
    clean.with("scenario","syn-listed").with("synPaths",false),
    clean.with("scenario","syn-trailing").with("synStatus",false),
    clean.with("scenario","syn-env").with("synReviewed",false),
    clean.with("scenario","lean-shared-run").with("leanIsolated",false),
    clean.with("scenario","lean-parallel").with("leanSerial",false),
    clean.with("scenario","lean-single").with("leanQueue",false),
    clean.with("scenario","base-syn-unpinned").with("baseSynSchedule",false),
    clean.with("scenario","base-syn-other-events").with("baseSynOther",false),
    clean.with("scenario","cm-valid"),
    clean.with("scenario","cm-baseline").with("cm", cmRun.with("baseline", "failure").with("shards", "skipped")
      .with("artifacts", [])),
    clean.with("scenario","cm-shards-failure").with("cm", cmRun.with("shards", "failure")),
    clean.with("scenario","cm-shards-cancelled").with("cm", cmRun.with("shards", "cancelled")),
    clean.with("scenario","cm-shards-skipped").with("cm", cmRun.with("shards", "skipped")),
    clean.with("scenario","cm-shard-failed").with("cm", cmRun.with("shards", "failure")
      .with("artifacts", [shard(0, 2, 0, 2, 0, 0, 1), emptyShard(1, 2).with("exit", 1)])),
    clean.with("scenario","cm-missing-shard").with("cm", cmRun.with("artifacts", [shard(0, 2, 0, 2, 0, 0, 1)])),
    clean.with("scenario","cm-unexpected-shard").with("cm", cmRun.with("artifacts",
      [shard(0, 2, 0, 2, 0, 0, 1), emptyShard(1, 2), emptyShard(1, 2).with("dir", 2)])),
    clean.with("scenario","cm-no-mutants").with("cm", cmRun.with("artifacts", [emptyShard(0, 2), emptyShard(1, 2)])),
    clean.with("scenario","cm-unrecorded").with("cm", cmRun.with("artifacts",
      [shard(0, 2, 0, 0, 0, 0, 0).with("listed", 1), shard(1, 2, 0, 3, 0, 0, 0)])),
    clean.with("scenario","cm-offset").with("cm", cmRun.with("artifacts",
      [shard(0, 2, 0, 3, 0, 0, 0).with("caught", 2), shard(1, 2, 0, 3, 0, 0, 0).with("caught", 4)])),
    clean.with("scenario","cm-exit-mismatch").with("cm", cmRun.with("artifacts",
      [shard(0, 2, 2, 2, 0, 0, 1), emptyShard(1, 2)])),
    clean.with("scenario","cm-timeout").with("cm", cmRun.with("artifacts",
      [shard(0, 2, 3, 2, 0, 1, 0), emptyShard(1, 2)])),
    clean.with("scenario","cm-missed").with("cm", cmRun.with("artifacts",
      [shard(0, 2, 2, 2, 1, 0, 0), emptyShard(1, 2)])),
    clean.with("scenario","cm-timeout-first").with("cm", cmRun.with("artifacts",
      [shard(0, 2, 3, 1, 1, 1, 0), emptyShard(1, 2)])),
    clean.with("scenario","cm-all-unviable").with("cm", cmRun.with("artifacts",
      [shard(0, 2, 0, 0, 0, 0, 3), emptyShard(1, 2)])),
    clean.with("scenario","cp-over-budget").with("cp", cpRun.with("passed", 1840).with("secs", 600)),
    clean.with("scenario","cp-edge-fits").with("cp", cpRun.with("secs", 117)),
    clean.with("scenario","cp-edge-over").with("cp", cpRun.with("secs", 118)),
    clean.with("scenario","cp-no-tests").with("cp", cpRun.with("passed", 0)),
    clean.with("scenario","cp-no-mutants").with("cp", cpRun.with("mutants", 0)),
    clean.with("scenario","cm-shard-failed-rerun").with("cm", cmRun
      .with("artifacts", [shard(0, 2, 0, 2, 0, 0, 1), emptyShard(1, 2).with("exit", 1)])),
    clean.with("scenario","cp-filter-option").with("cp", cpRun.with("filter", "option")),
    clean.with("scenario","cp-unfiltered-mbt").with("cp", cpRun.with("mbt", true)),
    clean.with("scenario","cp-mbt-wait").with("cp", cpRun.with("mbt", true).with("filter", "name")
      .with("passed", 12).with("secs", 30)),
    clean.with("scenario","cp-long-baseline").with("cp", cpRun.with("secs", 41)),
    clean.with("scenario","cm-workflow").with("cmWorkflow",false)
  ]
  var index: int
  var scenario: str
  var accepted: bool
  pure def verdict(a) =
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
  pure def cargoFault(v) = {
    val r = v.cm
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
  pure def largestShard(p) =
    if (p.shards == 0) p.mutants else (p.mutants + p.shards - 1) / p.shards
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
    else if (largestShard(p) * baselineSecs(p) > 19800)
      "cargo-mutants plan: the largest shard needs more than 330 minutes even if each mutant only reran the baseline tests"
    else "none"
  }
  // Five times the baseline, but at least the longest dilated wait (60s, or 600s in the MBT
  // replays) times the time factor, plus cargo-mutants' 20s minimum.
  pure def planTimeout(v) = {
    val p = v.cp
    val floor = (if (p.mbt) 600 else 60) * p.factor + 20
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
    v.synOne, v.synRules, v.synOptions, v.synPaths, v.synStatus, v.synReviewed,
    v.leanIsolated, v.leanSerial, v.leanQueue,
    v.baseSynSchedule, v.baseSynOther,
    v.cmWorkflow, cargoFault(v) == "none", planFault(v) == "none"
  }
  var fault: str
  // The aggregate's inputs, so the replay builds the shard artifacts from the trace itself.
  var cargo: { baseline: str, shards: str, expected: int, artifacts: List[{ dir: int, index: int, count: int,
    exit: int, outcomes: bool, listed: int, entries: int, total: int, caught: int, missed: int, timeout: int,
    unviable: int }] }
  // The plan step's inputs and what it decides: a fault, or the per-mutant timeout.
  var plan: { mbt: bool, filter: str, factor: int, passed: int, secs: int, mutants: int, shards: int }
  var planned: str
  var timeout: int
  action visit(i: int): bool = all {
    index' = i, scenario' = cases[i].scenario, accepted' = accepts(cases[i]), fault' = cargoFault(cases[i]),
    cargo' = cases[i].cm, plan' = cases[i].cp, planned' = planFault(cases[i]), timeout' = planTimeout(cases[i])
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
  // A branch is running, main is waiting and another branch arrives (#1558).
  // A single pending slot at either level loses main before its proof starts.
  pure def enqueue(waiting, request, keepAll) = if (keepAll) waiting.append(request) else [request]
  pure def protectedProofs(v) = {
    val runs = enqueue(["main"], "branch", v.leanIsolated)
    val proofs = runs.foldl([], (waiting, request) => enqueue(waiting, request, v.leanQueue))
    v.leanSerial and proofs == ["main", "branch"]
  }
  run leanQueueTest = init
    .expect(protectedProofs(clean) and 51.to(53).forall(i => not(protectedProofs(cases[i]))))
  val safe = and {
    selectionSafe,
    accepted == Set("valid", "complete", "cm-valid", "cp-edge-fits", "cp-mbt-wait", "cp-long-baseline")
      .contains(scenario),
    accepted implies fault == "none",
    accepted implies protectedProofs(cases[index]),
  }
  run validTest = init.then(all {assert(accepted), step}).then(all {assert(not(accepted)), step})
}
