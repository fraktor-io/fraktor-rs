// SPDX-License-Identifier: Apache-2.0
// spec-kind: boundary
module workflows_policy {
  pure val clean = { scenario: "valid", steps: 24, distinct: 24, skipped: 0, write: true,
    push: true, main: true, digits: 40, pr: "pr", mq: "mq", fork: "hosted",
    gate: true, outputs: true, needs: 2, guard: true, tests: "success", lints: "success",
    producers: Set("tests","lints"), receipts: 2,
    block: true, sha: true, cancelReviewed: true, groupReviewed: true,
    heavyOnPush: false, heavyHourly: true, smokeShape: true, smokeSha: true,
    makePlain: true, makeCore: true, makeRoot: true, makeCargo: true,
    makeBound: true, makeArgs: true, makeInvocation: true, makeAction: true, makeCommand: true, makeRun: true,
    makeFailure: true, makeCwd: true,
    cmWorkflow: true, cmBaseline: true, cmShardFailed: false, cmShardMissing: false,
    cmShardUnexpected: false, cmNoMutants: false, cmUnaccounted: false, cmTimeout: false,
    cmMissed: false }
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
    clean.with("scenario","cm-valid"),
    clean.with("scenario","cm-baseline").with("cmBaseline",false),
    clean.with("scenario","cm-shard-failed").with("cmShardFailed",true),
    clean.with("scenario","cm-missing-shard").with("cmShardMissing",true),
    clean.with("scenario","cm-unexpected-shard").with("cmShardUnexpected",true),
    clean.with("scenario","cm-no-mutants").with("cmNoMutants",true),
    clean.with("scenario","cm-unaccounted").with("cmUnaccounted",true),
    clean.with("scenario","cm-timeout").with("cmTimeout",true),
    clean.with("scenario","cm-missed").with("cmMissed",true),
    clean.with("scenario","cm-baseline-first").with("cmBaseline",false).with("cmShardFailed",true)
      .with("cmMissed",true),
    clean.with("scenario","cm-timeout-first").with("cmTimeout",true).with("cmMissed",true),
    clean.with("scenario","cm-workflow").with("cmWorkflow",false)
  ]
  var index: int
  var scenario: str
  var accepted: bool
  pure def cargoFault(v) =
    if (not(v.cmBaseline)) "cargo-mutants aggregate: baseline failed"
    else if (v.cmShardFailed) "cargo-mutants aggregate: a shard failed"
    else if (v.cmShardMissing) "cargo-mutants aggregate: a shard artifact is missing"
    else if (v.cmShardUnexpected) "cargo-mutants aggregate: unexpected shard count"
    else if (v.cmNoMutants) "cargo-mutants aggregate: no mutants were tested"
    else if (v.cmUnaccounted) "cargo-mutants aggregate: mutant outcomes do not add up"
    else if (v.cmTimeout) "cargo-mutants aggregate: one or more mutants timed out"
    else if (v.cmMissed) "cargo-mutants aggregate: one or more mutants were missed"
    else "none"
  pure def accepts(v) = and {
    v.steps == 24, v.distinct == v.steps, v.skipped == 0, v.write implies (v.push and v.main),
    v.digits == 40, v.pr == "pr", v.mq == "mq", v.fork == "hosted", v.gate, v.outputs,
    v.needs == 2, v.guard, v.tests == "success", v.lints == "success",
    v.producers == Set("tests","lints"), v.receipts == 2,
    v.block, v.sha, v.cancelReviewed, v.groupReviewed,
    not(v.heavyOnPush), v.heavyHourly, v.smokeShape, v.smokeSha,
    v.makePlain, v.makeCore, v.makeRoot, v.makeCargo,
    v.makeBound, v.makeArgs, v.makeInvocation, v.makeAction, v.makeCommand, v.makeRun, v.makeFailure, v.makeCwd,
    v.cmWorkflow, cargoFault(v) == "none"
  }
  var fault: str
  action visit(i: int): bool = all {
    index' = i, scenario' = cases[i].scenario, accepted' = accepts(cases[i]), fault' = cargoFault(cases[i])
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
  val safe = and {
    selectionSafe,
    accepted == Set("valid", "complete", "cm-valid").contains(scenario),
    accepted implies fault == "none",
  }
  run validTest = init.then(all {assert(accepted), step}).then(all {assert(not(accepted)), step})
}
