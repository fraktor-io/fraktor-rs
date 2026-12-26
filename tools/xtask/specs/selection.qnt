// SPDX-License-Identifier: Apache-2.0
// spec-kind: boundary
// Evidence audit and verification boundary for xtask Stage 1b (#821).
module selection {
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
    partsOk: bool,
    shardsOk: bool,
    mergeGroupPreflightOk: bool,
    mergeGroupTestsOk: bool,
    docsHygieneOk: bool,
    allRowsPassed: bool,
  }

  pure def needsPrProductFull(c: Case): bool =
    (c.route == "product" or c.route == "both") and c.stage == "ready"

  pure def needsQuintShardsStep(c: Case): bool =
    needsPrProductFull(c) and c.checkToolsRequired

  pure def needsMergeGroupPipeline(c: Case): bool =
    c.route != "docs" and c.stage == "group"

  pure def needsSynChecker(c: Case): bool =
    needsPrProductFull(c) or needsMergeGroupPipeline(c)

  pure def needsDocsHygiene(c: Case): bool =
    c.route == "docs" and not(c.stage == "draft" and c.attempt == 1)

  pure def verdict(c: Case): str =
    if (not(c.bindingOk)) "invalid-binding"
    else if (not(c.parentsOk)) "invalid-git-parents"
    else if (not(c.allRowsPassed)) "failed-obligation"
    else if (needsMergeGroupPipeline(c) and not(c.mergeGroupPreflightOk)) "missing-merge-group-preflight"
    else if (needsSynChecker(c) and not(c.synCheckerOk)) "missing-syn-checker"
    else if (needsMergeGroupPipeline(c) and not(c.mergeGroupTestsOk)) "missing-merge-group-tests"
    else if (needsQuintShardsStep(c) and not(c.quintShardsStepOk)) "missing-quint-shards-step"
    else if (needsPrProductFull(c) and (not(c.execHostLinuxOk) or not(c.execHostMacOk))) "missing-execution-host-platform"
    else if (needsPrProductFull(c) and not(c.partsOk)) "invalid-matrix-parts"
    else if (needsPrProductFull(c) and not(c.shardsOk)) "invalid-shard-count"
    else if (needsDocsHygiene(c) and not(c.docsHygieneOk)) "missing-docs-hygiene"
    else "ok"

  pure def mkCase(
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
    partsOk: bool,
    shardsOk: bool,
    mergeGroupPreflightOk: bool,
    mergeGroupTestsOk: bool,
    docsHygieneOk: bool,
    allRowsPassed: bool
  ): Case = {
    route: route,
    stage: stage,
    attempt: attempt,
    checkToolsRequired: checkToolsRequired,
    bindingOk: bindingOk,
    parentsOk: parentsOk,
    synCheckerOk: synCheckerOk,
    quintShardsStepOk: quintShardsStepOk,
    execHostLinuxOk: execHostLinuxOk,
    execHostMacOk: execHostMacOk,
    partsOk: partsOk,
    shardsOk: shardsOk,
    mergeGroupPreflightOk: mergeGroupPreflightOk,
    mergeGroupTestsOk: mergeGroupTestsOk,
    docsHygieneOk: docsHygieneOk,
    allRowsPassed: allRowsPassed,
  }

  pure val cases = [
    // 0: Full product ready PR with check-tools required and all steps, platforms, parts and shards passing.
    mkCase("product", "ready", 1, true, true, true, true, true, true, true, true, true, false, false, false, true),
    // 1: Combined both route on merge_group using the two-stage merge-group pipeline (PR-only jobs skipped).
    mkCase("both", "group", 1, false, true, true, true, false, false, false, false, false, true, true, false, true),
    // 2: Isolated tools ready PR.
    mkCase("tools", "ready", 1, true, true, true, false, false, false, false, false, false, false, false, false, true),
    // 3: Docs-only ready PR.
    mkCase("docs", "ready", 1, false, true, true, false, false, false, false, false, false, false, false, true, true),
    // 4: Draft PR skips product check, platforms and shards.
    mkCase("product", "draft", 1, false, true, true, false, false, false, false, false, false, false, false, false, true),
    // 5: Invalid run/attempt/event/stage identity binding.
    mkCase("product", "ready", 1, true, false, true, true, true, true, true, true, true, false, false, false, true),
    // 6: Commit parents do not match Git history.
    mkCase("product", "ready", 1, true, true, false, true, true, true, true, true, true, false, false, false, true),
    // 7: A required obligation failed or was cancelled.
    mkCase("product", "ready", 1, true, true, true, true, true, true, true, true, true, false, false, false, false),
    // 8: check-lints on ready PR is missing the syn checker step.
    mkCase("product", "ready", 1, true, true, true, false, true, true, true, true, true, false, false, false, true),
    // 9: check-tools on ready PR is missing the quint shards domain (#2620) step when check-tools is required.
    mkCase("product", "ready", 1, true, true, true, true, false, true, true, true, true, false, false, false, true),
    // 10: Execution-host link check on ready PR is missing the macOS platform row.
    mkCase("product", "ready", 1, true, true, true, true, true, true, false, true, true, false, false, false, true),
    // 11: Matrix part count on ready PR does not match binding.parts.
    mkCase("product", "ready", 1, true, true, true, true, true, true, true, false, true, false, false, false, true),
    // 12: Required quint shard count on ready PR does not match binding.shards.
    mkCase("product", "ready", 1, true, true, true, true, true, true, true, true, false, false, false, false, true),
    // 13: Non-docs merge_group is missing merge-group-preflight.
    mkCase("product", "group", 1, false, true, true, false, false, false, false, false, false, false, true, false, true),
    // 14: Non-docs merge_group is missing a required merge-group-tests shard.
    mkCase("product", "group", 1, false, true, true, true, false, false, false, false, false, true, false, false, true),
    // 15: Docs-only merge_group runs docs-check and skips merge-group pipeline and PR-only jobs.
    mkCase("docs", "group", 1, false, true, true, false, false, false, false, false, false, false, false, true, true),
    // 16: Docs-only draft PR attempt 1 omits docs-ci/hygiene (skipped by docs-ci.yml).
    mkCase("docs", "draft", 1, false, true, true, false, false, false, false, false, false, false, false, false, true),
    // 17: Docs-only draft PR attempt 2 requires docs-ci/hygiene and passes when present.
    mkCase("docs", "draft", 2, false, true, true, false, false, false, false, false, false, false, false, true, true),
    // 18: Docs-only draft PR attempt 2 rejects missing docs-ci/hygiene.
    mkCase("docs", "draft", 2, false, true, true, false, false, false, false, false, false, false, false, false, true),
    // 19: Docs-only ready PR attempt 1 rejects missing docs-ci/hygiene.
    mkCase("docs", "ready", 1, false, true, true, false, false, false, false, false, false, false, false, false, true),
    // 20: Pure existing product-crate ready PR legitimately skips check-tools and omits quint-shards* obligations.
    mkCase("product", "ready", 1, false, true, true, true, false, true, true, true, true, false, false, false, true),
  ]

  type Event = Audited({ case: Case })

  var event: Event
  var index: int
  var current: Case
  var result: str

  action visit(i: int): bool = all {
    event' = Audited({ case: cases[i] }),
    index' = i,
    current' = cases[i],
    result' = verdict(cases[i]),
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
      current.partsOk,
      current.shardsOk,
    },
    not(needsDocsHygiene(current)) or current.docsHygieneOk,
  }

  val allOutcomes = Set(
    "ok",
    "invalid-binding",
    "invalid-git-parents",
    "failed-obligation",
    "missing-merge-group-preflight",
    "missing-syn-checker",
    "missing-merge-group-tests",
    "missing-quint-shards-step",
    "missing-execution-host-platform",
    "invalid-matrix-parts",
    "invalid-shard-count",
    "missing-docs-hygiene"
  )

  val covered = allOutcomes.forall(o => cases.indices().exists(i => verdict(cases[i]) == o))

  val safe = and {
    covered,
    (result == "ok") == isValid,
  }

  run verdictsTest = init.expect(result == "ok")
    .then(step).expect(result == "ok")
    .then(step).expect(result == "ok")
    .then(step).expect(result == "ok")
    .then(step).expect(result == "ok")
    .then(step).expect(result == "invalid-binding")
    .then(step).expect(result == "invalid-git-parents")
    .then(step).expect(result == "failed-obligation")
    .then(step).expect(result == "missing-syn-checker")
    .then(step).expect(result == "missing-quint-shards-step")
    .then(step).expect(result == "missing-execution-host-platform")
    .then(step).expect(result == "invalid-matrix-parts")
    .then(step).expect(result == "invalid-shard-count")
    .then(step).expect(result == "missing-merge-group-preflight")
    .then(step).expect(result == "missing-merge-group-tests")
    .then(step).expect(result == "ok")
    .then(step).expect(result == "ok")
    .then(step).expect(result == "ok")
    .then(step).expect(result == "missing-docs-hygiene")
    .then(step).expect(result == "missing-docs-hygiene")
    .then(step).expect(result == "ok")
}
