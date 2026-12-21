// SPDX-License-Identifier: Apache-2.0
// spec-kind: boundary
// Evidence audit and verification boundary for xtask Stage 1b (#821).
module selection {
  type Case = {
    route: str,
    stage: str,
    bindingOk: bool,
    parentsOk: bool,
    synCheckerOk: bool,
    quintShardsStepOk: bool,
    execHostLinuxOk: bool,
    execHostMacOk: bool,
    partsOk: bool,
    shardsOk: bool,
    allRowsPassed: bool,
  }

  pure def needsProductFull(c: Case): bool =
    (c.route == "product" or c.route == "both") and c.stage != "draft"

  pure def verdict(c: Case): str =
    if (not(c.bindingOk)) "invalid-binding"
    else if (not(c.parentsOk)) "invalid-git-parents"
    else if (not(c.allRowsPassed)) "failed-obligation"
    else if (needsProductFull(c) and not(c.synCheckerOk)) "missing-syn-checker"
    else if (needsProductFull(c) and not(c.quintShardsStepOk)) "missing-quint-shards-step"
    else if (needsProductFull(c) and (not(c.execHostLinuxOk) or not(c.execHostMacOk))) "missing-execution-host-platform"
    else if (needsProductFull(c) and not(c.partsOk)) "invalid-matrix-parts"
    else if (needsProductFull(c) and not(c.shardsOk)) "invalid-shard-count"
    else "ok"

  pure def mkCase(
    route: str,
    stage: str,
    bindingOk: bool,
    parentsOk: bool,
    synCheckerOk: bool,
    quintShardsStepOk: bool,
    execHostLinuxOk: bool,
    execHostMacOk: bool,
    partsOk: bool,
    shardsOk: bool,
    allRowsPassed: bool
  ): Case = {
    route: route,
    stage: stage,
    bindingOk: bindingOk,
    parentsOk: parentsOk,
    synCheckerOk: synCheckerOk,
    quintShardsStepOk: quintShardsStepOk,
    execHostLinuxOk: execHostLinuxOk,
    execHostMacOk: execHostMacOk,
    partsOk: partsOk,
    shardsOk: shardsOk,
    allRowsPassed: allRowsPassed,
  }

  pure val cases = [
    // 0: Full product ready PR with all steps, execution-host platforms, parts and shards.
    mkCase("product", "ready", true, true, true, true, true, true, true, true, true),
    // 1: Combined both route on merge_group.
    mkCase("both", "group", true, true, true, true, true, true, true, true, true),
    // 2: Isolated tools ready PR.
    mkCase("tools", "ready", true, true, false, false, false, false, false, false, true),
    // 3: Docs-only ready PR.
    mkCase("docs", "ready", true, true, false, false, false, false, false, false, true),
    // 4: Draft PR skips product check, platforms and shards.
    mkCase("product", "draft", true, true, false, false, false, false, false, false, true),
    // 5: Invalid run/attempt/event/stage identity binding.
    mkCase("product", "ready", false, true, true, true, true, true, true, true, true),
    // 6: Commit parents do not match Git history.
    mkCase("product", "ready", true, false, true, true, true, true, true, true, true),
    // 7: A required obligation failed or was cancelled.
    mkCase("product", "ready", true, true, true, true, true, true, true, true, false),
    // 8: check-lints / merge-group-preflight is missing the syn checker step.
    mkCase("product", "ready", true, true, false, true, true, true, true, true, true),
    // 9: check-tools / check-tests is missing the quint shards domain (#2620) step.
    mkCase("product", "ready", true, true, true, false, true, true, true, true, true),
    // 10: Execution-host link check is missing the macOS platform row.
    mkCase("product", "ready", true, true, true, true, true, false, true, true, true),
    // 11: Matrix part count does not match binding.parts.
    mkCase("product", "ready", true, true, true, true, true, true, false, true, true),
    // 12: Required quint shard count does not match binding.shards.
    mkCase("product", "ready", true, true, true, true, true, true, true, false, true),
  ]

  var index: int
  var current: Case
  var result: str

  action visit(i: int): bool = all {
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
    not(needsProductFull(current)) or and {
      current.synCheckerOk,
      current.quintShardsStepOk,
      current.execHostLinuxOk,
      current.execHostMacOk,
      current.partsOk,
      current.shardsOk,
    },
  }

  val allOutcomes = Set(
    "ok",
    "invalid-binding",
    "invalid-git-parents",
    "failed-obligation",
    "missing-syn-checker",
    "missing-quint-shards-step",
    "missing-execution-host-platform",
    "invalid-matrix-parts",
    "invalid-shard-count"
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
}
