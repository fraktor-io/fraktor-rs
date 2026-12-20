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
    synOne: true, synRules: true, synOptions: true, synPaths: true, synStatus: true,
    synReviewed: true, leanIsolated: true, leanSerial: true, leanQueue: true,
    baseSynSchedule: true, baseSynOther: true }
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
    clean.with("scenario","base-syn-other-events").with("baseSynOther",false)
  ]
  var index: int
  var scenario: str
  var accepted: bool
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
    v.baseSynSchedule, v.baseSynOther
  }
  action visit(i: int): bool = all {
    index' = i, scenario' = cases[i].scenario, accepted' = accepts(cases[i])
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
  val safe = selectionSafe and (accepted == Set("valid", "complete").contains(scenario))
    and (accepted implies protectedProofs(cases[index]))
  run validTest = init.then(all {assert(accepted), step}).then(all {assert(not(accepted)), step})
}
