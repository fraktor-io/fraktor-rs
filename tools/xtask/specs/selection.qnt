// SPDX-License-Identifier: Apache-2.0
// spec-kind: boundary
// Evidence audit and verification boundary for xtask Stage 1b (#821).
module selection {
  // The evidence that `fast-gates-aislop`, the other half of `fast-gates`, leaves.
  type Aislop = {
    // "none", or what reports it: "job" or "check" (a check run).
    source: str,
    conclusion: str,
    sameHead: bool,
    // Run and attempt against the audited run: "same", "other", or "absent". A job always states both.
    ofRun: str,
    ofAttempt: str,
  }

  type Case = {
    route: str,
    stage: str,
    attempt: int,
    checkToolsRequired: bool,
    bindingOk: bool,
    parentsOk: bool,
    synCheckerOk: bool,
    quintShardsStepOk: bool,
    execHostLinuxOk: bool,
    execHostMacOk: bool,
    // Conclusion of each shard of `Run CI / itf-mbt` (#3430): "success", "failure" or "skipped".
    itfMbtShard1: str,
    itfMbtShard2: str,
    itfMbtShard3: str,
    itfMbtShard4: str,
    // Conclusion of `Run CI / itf-cache-verify`, the 1:1 coverage check of the cache that itf-mbt reads.
    itfCacheVerify: str,
    quintPrChecksRequired: bool,
    // Conclusion of `Run CI / quint-pr-checks`.
    quintPrChecks: str,
    // The live Quint matrix: "none", "ran", or "declared" by the run without any of its jobs.
    liveQuint: str,
    partsOk: bool,
    shardsOk: bool,
    mergeGroupPreflightOk: bool,
    mergeGroupTestsOk: bool,
    docsHygieneOk: bool,
    allRowsPassed: bool,
    // What reports `fast-gates`: "job" or "check". A docs route runs neither half.
    fastGates: str,
    aislop: Aislop,
  }

  pure def needsPrProductFull(c: Case): bool =
    (c.route == "product" or c.route == "both") and c.stage == "ready"

  pure def needsQuintShardsStep(c: Case): bool =
    needsPrProductFull(c) and c.checkToolsRequired

  pure def needsQuintPrChecks(c: Case): bool =
    needsPrProductFull(c) and c.quintPrChecksRequired

  pure def itfMbtShards(c: Case): Set[str] =
    Set(c.itfMbtShard1, c.itfMbtShard2, c.itfMbtShard3, c.itfMbtShard4)

  // Conclusions that fail the audit whatever the route needs.
  pure def itfConclusions(c: Case): Set[str] = itfMbtShards(c).union(Set(c.itfCacheVerify))

  pure def needsMergeGroupPipeline(c: Case): bool =
    c.route != "docs" and c.stage == "group"

  pure def needsSynChecker(c: Case): bool =
    needsPrProductFull(c) or needsMergeGroupPipeline(c)

  pure def needsDocsHygiene(c: Case): bool =
    c.route == "docs" and not(c.stage == "draft" and c.attempt == 1)

  pure def runsFastGates(c: Case): bool = c.route != "docs"

  // `fast-gates` counts only with a successful other half of the same head, run and attempt, whether a
  // job or a check run reports either half. A check run without its run or attempt proves nothing.
  pure def hasFastGatesCompanion(c: Case): bool = and {
    c.aislop.source != "none",
    c.aislop.conclusion == "success",
    c.aislop.sameHead,
    c.aislop.ofRun == "same",
    c.aislop.ofAttempt == "same",
  }

  pure def verdict(c: Case): str =
    if (not(c.bindingOk)) "invalid-binding"
    else if (not(c.parentsOk)) "invalid-git-parents"
    else if (not(c.allRowsPassed) or itfConclusions(c).contains("failure") or c.quintPrChecks == "failure") "failed-obligation"
    else if (runsFastGates(c) and not(hasFastGatesCompanion(c))) "failed-obligation"
    else if (needsMergeGroupPipeline(c) and not(c.mergeGroupPreflightOk)) "missing-merge-group-preflight"
    else if (needsSynChecker(c) and not(c.synCheckerOk)) "missing-syn-checker"
    else if (needsMergeGroupPipeline(c) and not(c.mergeGroupTestsOk)) "missing-merge-group-tests"
    else if (needsPrProductFull(c) and c.itfCacheVerify == "skipped") "missing-itf-cache-verify"
    else if (needsPrProductFull(c) and itfMbtShards(c).contains("skipped")) "missing-itf-mbt"
    else if (needsQuintPrChecks(c) and c.quintPrChecks == "skipped") "missing-quint-pr-checks"
    else if (needsQuintShardsStep(c) and not(c.quintShardsStepOk)) "missing-quint-shards-step"
    else if (needsPrProductFull(c) and (not(c.execHostLinuxOk) or not(c.execHostMacOk))) "missing-execution-host-platform"
    else if (needsDocsHygiene(c) and not(c.docsHygieneOk)) "missing-docs-hygiene"
    else if (c.liveQuint == "declared" or (c.liveQuint == "ran" and not(c.partsOk))) "invalid-matrix-parts"
    else if (c.liveQuint == "ran" and not(c.shardsOk)) "invalid-shard-count"
    else "ok"

  pure val aislopJob: Aislop =
    { source: "job", conclusion: "success", sameHead: true, ofRun: "same", ofAttempt: "same" }
  pure val aislopCheck: Aislop = { ...aislopJob, source: "check" }
  pure val noAislop: Aislop = { ...aislopJob, source: "none", conclusion: "skipped" }

  // Evidence that a run of the job graph in `ci.yml` leaves. A case changes what it is about.
  // Full product ready PR: the cached replay runs, and no live Quint job does (#2879).
  pure val readyProduct: Case = {
    route: "product",
    stage: "ready",
    attempt: 1,
    checkToolsRequired: true,
    bindingOk: true,
    parentsOk: true,
    synCheckerOk: true,
    quintShardsStepOk: true,
    execHostLinuxOk: true,
    execHostMacOk: true,
    itfMbtShard1: "success",
    itfMbtShard2: "success",
    itfMbtShard3: "success",
    itfMbtShard4: "success",
    itfCacheVerify: "success",
    quintPrChecksRequired: false,
    quintPrChecks: "skipped",
    liveQuint: "none",
    partsOk: true,
    shardsOk: true,
    mergeGroupPreflightOk: false,
    mergeGroupTestsOk: false,
    docsHygieneOk: false,
    allRowsPassed: true,
    fastGates: "job",
    aislop: aislopJob,
  }

  // No job of the full product pipeline runs.
  pure val withoutProductJobs: Case = {
    ...readyProduct,
    checkToolsRequired: false,
    synCheckerOk: false,
    quintShardsStepOk: false,
    execHostLinuxOk: false,
    execHostMacOk: false,
    itfMbtShard1: "skipped",
    itfMbtShard2: "skipped",
    itfMbtShard3: "skipped",
    itfMbtShard4: "skipped",
    itfCacheVerify: "skipped",
  }

  // The cache was verified, and no shard replayed it.
  pure val withoutItfMbt: Case = {
    ...readyProduct,
    itfMbtShard1: "skipped",
    itfMbtShard2: "skipped",
    itfMbtShard3: "skipped",
    itfMbtShard4: "skipped",
  }

  pure val productGroup: Case = {
    ...withoutProductJobs,
    stage: "group",
    synCheckerOk: true,
    mergeGroupPreflightOk: true,
    mergeGroupTestsOk: true,
  }

  // Neither half of the fast gates runs for documentation.
  pure val readyDocs: Case = {
    ...withoutProductJobs,
    route: "docs",
    docsHygieneOk: true,
    aislop: { ...aislopJob, conclusion: "skipped" },
  }

  pure val draftProduct: Case = { ...withoutProductJobs, stage: "draft" }

  pure val cases = [
    // 0: Full product ready PR with check-tools required and all steps, platforms, and itf-mbt passing.
    readyProduct,
    // 1: Combined both route on merge_group using the two-stage merge-group pipeline (PR-only jobs skipped).
    { ...productGroup, route: "both" },
    // 2: Isolated tools ready PR.
    { ...withoutProductJobs, route: "tools", checkToolsRequired: true },
    // 3: Docs-only ready PR.
    readyDocs,
    // 4: Draft PR skips product check, platforms and itf-mbt.
    draftProduct,
    // 5: Invalid run/attempt/event/stage identity binding.
    { ...readyProduct, bindingOk: false },
    // 6: Commit parents do not match Git history.
    { ...readyProduct, parentsOk: false },
    // 7: A required obligation failed or was cancelled.
    { ...readyProduct, allRowsPassed: false },
    // 8: check-lints on ready PR is missing the syn checker step.
    { ...readyProduct, synCheckerOk: false },
    // 9: check-tools on ready PR is missing the quint shards domain (#2620) step when check-tools is required.
    { ...readyProduct, quintShardsStepOk: false },
    // 10: Execution-host link check on ready PR is missing the macOS platform row.
    { ...readyProduct, execHostMacOk: false },
    // 11: Part count of the live matrix does not match binding.parts.
    { ...readyProduct, liveQuint: "ran", partsOk: false },
    // 12: Shard count of the live matrix does not match binding.shards.
    { ...readyProduct, liveQuint: "ran", shardsOk: false },
    // 13: Non-docs merge_group is missing merge-group-preflight.
    { ...productGroup, synCheckerOk: false, mergeGroupPreflightOk: false },
    // 14: Non-docs merge_group is missing a required merge-group-tests shard.
    { ...productGroup, mergeGroupTestsOk: false },
    // 15: Docs-only merge_group runs docs-check and skips merge-group pipeline and PR-only jobs.
    { ...readyDocs, stage: "group" },
    // 16: Docs-only draft PR attempt 1 omits docs-ci/hygiene (skipped by docs-ci.yml).
    { ...readyDocs, stage: "draft", docsHygieneOk: false },
    // 17: Docs-only draft PR attempt 2 requires docs-ci/hygiene and passes when present.
    { ...readyDocs, stage: "draft", attempt: 2 },
    // 18: Docs-only draft PR attempt 2 rejects missing docs-ci/hygiene.
    { ...readyDocs, stage: "draft", attempt: 2, docsHygieneOk: false },
    // 19: Docs-only ready PR attempt 1 rejects missing docs-ci/hygiene.
    { ...readyDocs, docsHygieneOk: false },
    // 20: Pure existing product-crate ready PR legitimately skips check-tools and omits quint-shards* obligations.
    { ...readyProduct, checkToolsRequired: false, quintShardsStepOk: false },
    // 21: itf-mbt did not run on a ready product PR.
    withoutItfMbt,
    // 22: Shard 1 of itf-mbt failed.
    { ...readyProduct, itfMbtShard1: "failure" },
    // 23: A complete live matrix is no substitute for itf-mbt.
    { ...withoutItfMbt, liveQuint: "ran" },
    // 24: The change selects quint-pr-checks, and it passed.
    { ...readyProduct, quintPrChecksRequired: true, quintPrChecks: "success" },
    // 25: The change selects quint-pr-checks, and it did not run.
    { ...readyProduct, quintPrChecksRequired: true },
    // 26: quint-pr-checks failed.
    { ...readyProduct, quintPrChecksRequired: true, quintPrChecks: "failure" },
    // 27: A complete live matrix beside itf-mbt is verified and passes.
    { ...readyProduct, liveQuint: "ran" },
    // 28: The run declares a live matrix, and none of its jobs ran.
    { ...readyProduct, liveQuint: "declared" },
    // 29: A complete live matrix in a merge_group passes.
    { ...productGroup, liveQuint: "ran" },
    // 30: A live matrix in a merge_group is missing a shard.
    { ...productGroup, liveQuint: "ran", shardsOk: false },
    // 31: Shard 1 of itf-mbt did not run, and the other shards passed.
    { ...readyProduct, itfMbtShard1: "skipped" },
    // 32: Shard 2 of itf-mbt did not run, and the other shards passed.
    { ...readyProduct, itfMbtShard2: "skipped" },
    // 33: Shard 2 of itf-mbt failed, and the other shards passed.
    { ...readyProduct, itfMbtShard2: "failure" },
    // 34: Shard 3 of itf-mbt did not run, and the other shards passed.
    { ...readyProduct, itfMbtShard3: "skipped" },
    // 35: Shard 4 of itf-mbt did not run, and the other shards passed.
    { ...readyProduct, itfMbtShard4: "skipped" },
    // 36: Shard 3 of itf-mbt failed, and the other shards passed.
    { ...readyProduct, itfMbtShard3: "failure" },
    // 37: Shard 4 of itf-mbt failed, and the other shards passed.
    { ...readyProduct, itfMbtShard4: "failure" },
    // 38: Every shard of itf-mbt passed on a cache whose coverage nothing verified.
    { ...readyProduct, itfCacheVerify: "skipped" },
    // 39: Every shard of itf-mbt passed, and the cache does not match the replays.
    { ...readyProduct, itfCacheVerify: "failure" },
    // 40: fast-gates passed as a job, and fast-gates-aislop left no evidence.
    { ...draftProduct, aislop: noAislop },
    // 41: The fast-gates-aislop job was skipped.
    { ...draftProduct, aislop: { ...aislopJob, conclusion: "skipped" } },
    // 42: The fast-gates-aislop job failed.
    { ...draftProduct, aislop: { ...aislopJob, conclusion: "failure" } },
    // 43: The fast-gates-aislop job belongs to another head.
    { ...draftProduct, aislop: { ...aislopJob, sameHead: false } },
    // 44: The fast-gates-aislop job belongs to another run.
    { ...draftProduct, aislop: { ...aislopJob, ofRun: "other" } },
    // 45: The fast-gates-aislop job belongs to another attempt.
    { ...draftProduct, aislop: { ...aislopJob, ofAttempt: "other" } },
    // 46: Both halves are check runs of the audited run.
    { ...draftProduct, fastGates: "check", aislop: aislopCheck },
    // 47: fast-gates passed as a check run, and fast-gates-aislop left no evidence.
    { ...draftProduct, fastGates: "check", aislop: noAislop },
    // 48: The fast-gates-aislop check run was skipped.
    { ...draftProduct, fastGates: "check", aislop: { ...aislopCheck, conclusion: "skipped" } },
    // 49: The fast-gates-aislop check run failed.
    { ...draftProduct, fastGates: "check", aislop: { ...aislopCheck, conclusion: "failure" } },
    // 50: The fast-gates-aislop check run belongs to another head.
    { ...draftProduct, fastGates: "check", aislop: { ...aislopCheck, sameHead: false } },
    // 51: The fast-gates-aislop check run belongs to another run.
    { ...draftProduct, fastGates: "check", aislop: { ...aislopCheck, ofRun: "other" } },
    // 52: The fast-gates-aislop check run belongs to another attempt.
    { ...draftProduct, fastGates: "check", aislop: { ...aislopCheck, ofAttempt: "other" } },
    // 53: The fast-gates-aislop check run states no run.
    { ...draftProduct, fastGates: "check", aislop: { ...aislopCheck, ofRun: "absent" } },
    // 54: The fast-gates-aislop check run states no attempt.
    { ...draftProduct, fastGates: "check", aislop: { ...aislopCheck, ofAttempt: "absent" } },
    // 55: fast-gates is a check run, and fast-gates-aislop is a job.
    { ...draftProduct, fastGates: "check", aislop: aislopJob },
    // 56: fast-gates is a job, and fast-gates-aislop is a check run.
    { ...draftProduct, aislop: aislopCheck },
  ]

  type Event = Audited({ case: Case })

  var event: Event
  var index: int
  var current: Case
  var result: str

  // `c` is read from the list once. Each further `cases[i]` with an open `i` makes Apalache write out the
  // whole list again, and `verdict` over it.
  action visit(i: int): bool = {
    val c = cases[i]
    all { event' = Audited({ case: c }), index' = i, current' = c, result' = verdict(c) }
  }

  action init = visit(0)
  action step = visit((index + 1) % cases.length())

  val isValid = and {
    current.bindingOk,
    current.parentsOk,
    current.allRowsPassed,
    not(needsSynChecker(current)) or current.synCheckerOk,
    not(needsMergeGroupPipeline(current)) or and {
      current.mergeGroupPreflightOk,
      current.mergeGroupTestsOk,
    },
    not(needsQuintShardsStep(current)) or current.quintShardsStepOk,
    not(needsPrProductFull(current)) or and {
      current.execHostLinuxOk,
      current.execHostMacOk,
      current.itfMbtShard1 == "success",
      current.itfMbtShard2 == "success",
      current.itfMbtShard3 == "success",
      current.itfMbtShard4 == "success",
      current.itfCacheVerify == "success",
    },
    current.itfMbtShard1 != "failure",
    current.itfMbtShard2 != "failure",
    current.itfMbtShard3 != "failure",
    current.itfMbtShard4 != "failure",
    current.itfCacheVerify != "failure",
    current.quintPrChecks != "failure",
    not(needsQuintPrChecks(current)) or current.quintPrChecks == "success",
    current.liveQuint != "declared",
    current.liveQuint == "ran" implies (current.partsOk and current.shardsOk),
    not(needsDocsHygiene(current)) or current.docsHygieneOk,
    current.route == "docs" or and {
      current.aislop.source.in(Set("job", "check")),
      current.aislop.conclusion == "success",
      current.aislop.sameHead,
      current.aislop.ofRun == "same",
      current.aislop.ofAttempt == "same",
    },
  }

  val allOutcomes = Set(
    "ok",
    "invalid-binding",
    "invalid-git-parents",
    "failed-obligation",
    "missing-merge-group-preflight",
    "missing-syn-checker",
    "missing-merge-group-tests",
    "missing-itf-cache-verify",
    "missing-itf-mbt",
    "missing-quint-pr-checks",
    "missing-quint-shards-step",
    "missing-execution-host-platform",
    "invalid-matrix-parts",
    "invalid-shard-count",
    "missing-docs-hygiene"
  )

  // The verdict that each case reaches, computed once for each case and not once for each outcome and case.
  val reached = cases.foldl(Set(), (verdicts, c) => verdicts.union(Set(verdict(c))))

  val covered = allOutcomes.subseteq(reached)

  val safe = and {
    covered,
    (result == "ok") == isValid,
  }

  // The verdict of each case, written down apart from `verdict`.
  pure val expected = [
    "ok", // 0
    "ok", // 1
    "ok", // 2
    "ok", // 3
    "ok", // 4
    "invalid-binding", // 5
    "invalid-git-parents", // 6
    "failed-obligation", // 7
    "missing-syn-checker", // 8
    "missing-quint-shards-step", // 9
    "missing-execution-host-platform", // 10
    "invalid-matrix-parts", // 11
    "invalid-shard-count", // 12
    "missing-merge-group-preflight", // 13
    "missing-merge-group-tests", // 14
    "ok", // 15
    "ok", // 16
    "ok", // 17
    "missing-docs-hygiene", // 18
    "missing-docs-hygiene", // 19
    "ok", // 20
    "missing-itf-mbt", // 21
    "failed-obligation", // 22
    "missing-itf-mbt", // 23
    "ok", // 24
    "missing-quint-pr-checks", // 25
    "failed-obligation", // 26
    "ok", // 27
    "invalid-matrix-parts", // 28
    "ok", // 29
    "invalid-shard-count", // 30
    "missing-itf-mbt", // 31
    "missing-itf-mbt", // 32
    "failed-obligation", // 33
    "missing-itf-mbt", // 34
    "missing-itf-mbt", // 35
    "failed-obligation", // 36
    "failed-obligation", // 37
    "missing-itf-cache-verify", // 38
    "failed-obligation", // 39
    "failed-obligation", // 40
    "failed-obligation", // 41
    "failed-obligation", // 42
    "failed-obligation", // 43
    "failed-obligation", // 44
    "failed-obligation", // 45
    "ok", // 46
    "failed-obligation", // 47
    "failed-obligation", // 48
    "failed-obligation", // 49
    "failed-obligation", // 50
    "failed-obligation", // 51
    "failed-obligation", // 52
    "failed-obligation", // 53
    "failed-obligation", // 54
    "ok", // 55
    "ok", // 56
  ]

  run verdictsTest =
    init.expect(result == expected[0])
      .then(56.reps(_ => step.expect(result == expected[index] and safe)))
      .expect(index == 56 and expected.length() == cases.length())
}

// The rule for `quint verify`, proven by induction in one step instead of a walk over every case.
// `init` is every state that a visit leaves, so it holds the start of `selection`. The invariant says
// again that a state is one of these, so one step from any of them stays among them.
module selection_induction {
  import selection as audit

  action init = {
    nondet i = audit::cases.indices().oneOf()
    audit::visit(i)
  }
  action step = audit::step

  val visited = and {
    audit::index.in(audit::cases.indices()),
    audit::current == audit::cases[audit::index],
    audit::result == audit::verdict(audit::current),
    audit::event == audit::Audited({ case: audit::current }),
  }

  val invariant = visited and audit::safe
}
