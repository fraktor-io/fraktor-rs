// SPDX-License-Identifier: Apache-2.0
// spec-kind: boundary
// Fail-closed selection and gate soundness for the `check-tools` CI job (#2075).
module tools_check {
  type Case = {
    event: str,
    docsOnly: bool,
    diff: str,
    tests: str,
    lints: str,
    tools: str,
  }

  type Verdict = {
    shouldRun: bool,
    gatePass: bool,
  }

  pure def shouldRunTools(event: str, docsOnly: bool, diff: str): bool =
    if (docsOnly) false
    else if (event == "schedule" or event == "workflow_dispatch" or event == "other") true
    else if (diff == "product_only") false
    else true

  pure def gateVerdict(tests: str, lints: str, toolsRequired: bool, tools: str): bool = {
    val testsOk = tests == "success"
    val lintsOk = lints == "success"
    val toolsOk = if (toolsRequired) tools == "success" else (tools == "success" or tools == "skipped")
    testsOk and lintsOk and toolsOk
  }

  pure def evaluate(c: Case): Verdict = {
    val req = shouldRunTools(c.event, c.docsOnly, c.diff)
    { shouldRun: req, gatePass: gateVerdict(c.tests, c.lints, req, c.tools) }
  }

  pure def mk(event: str, docsOnly: bool, diff: str, tests: str, lints: str, tools: str): Case = {
    event: event,
    docsOnly: docsOnly,
    diff: diff,
    tests: tests,
    lints: lints,
    tools: tools,
  }

  pure val cases = [
    // 0: PR with product-only code skips check-tools, and gate passes with tools skipped.
    mk("pull_request", false, "product_only", "success", "success", "skipped"),
    // 1: Merge group with product-only code skips check-tools, and gate passes with tools skipped.
    mk("merge_group", false, "product_only", "success", "success", "skipped"),
    // 2: PR touching tools/ or Cargo.toml requires check-tools; gate passes when tools succeeds.
    mk("pull_request", false, "has_non_product", "success", "success", "success"),
    // 3: PR touching tools/ or Cargo.toml requires check-tools; skipped tools MUST fail gate (#2477).
    mk("pull_request", false, "has_non_product", "success", "success", "skipped"),
    // 4: Unavailable diff fails closed: check-tools required, skipped tools MUST fail gate.
    mk("pull_request", false, "unavailable", "success", "success", "skipped"),
    // 5: Empty diff fails closed: check-tools required, tools success passes gate.
    mk("pull_request", false, "empty", "success", "success", "success"),
    // 6: Schedule (hourly main) always runs check-tools even with product_only diff.
    mk("schedule", false, "product_only", "success", "success", "success"),
    // 7: Workflow dispatch always runs check-tools even with product_only diff.
    mk("workflow_dispatch", false, "product_only", "success", "success", "success"),
    // 8: docs_only PR skips check-tools.
    mk("pull_request", true, "has_non_product", "success", "success", "skipped"),
    // 9: Product-only PR where check-tools unexpectedly failed MUST fail gate.
    mk("pull_request", false, "product_only", "success", "success", "failure"),
    // 10: Required check-tools failed MUST fail gate.
    mk("pull_request", false, "has_non_product", "success", "success", "failure"),
    // 11: Failing check-tests MUST fail gate even when check-tools passed.
    mk("pull_request", false, "has_non_product", "failure", "success", "success"),
  ]

  var index: int
  var current: Case
  var result: Verdict

  action visit(i: int): bool = all {
    index' = i,
    current' = cases[i],
    result' = evaluate(cases[i]),
  }

  action init = visit(0)
  action step = visit((index + 1) % cases.length())

  val failClosedUnavailableOrEmpty =
    (not(current.docsOnly) and (current.diff == "unavailable" or current.diff == "empty"))
      implies result.shouldRun

  val scheduleAndDispatchAlwaysRun =
    (not(current.docsOnly) and (current.event == "schedule" or current.event == "workflow_dispatch"))
      implies result.shouldRun

  val nonProductAlwaysRuns =
    (not(current.docsOnly) and current.diff == "has_non_product")
      implies result.shouldRun

  val requiredToolsCannotSkip =
    (result.shouldRun and current.tools != "success") implies not(result.gatePass)

  val optionalToolsMaySkip =
    (not(result.shouldRun) and current.tests == "success" and current.lints == "success" and current.tools == "skipped")
      implies result.gatePass

  val failureNeverPasses =
    (current.tests != "success" or current.lints != "success" or current.tools == "failure" or current.tools == "cancelled")
      implies not(result.gatePass)

  val safe = and {
    failClosedUnavailableOrEmpty,
    scheduleAndDispatchAlwaysRun,
    nonProductAlwaysRuns,
    requiredToolsCannotSkip,
    optionalToolsMaySkip,
    failureNeverPasses,
  }

  run verdictsTest = init
    .expect(not(result.shouldRun) and result.gatePass)
    .then(step).expect(not(result.shouldRun) and result.gatePass)
    .then(step).expect(result.shouldRun and result.gatePass)
    .then(step).expect(result.shouldRun and not(result.gatePass))
    .then(step).expect(result.shouldRun and not(result.gatePass))
    .then(step).expect(result.shouldRun and result.gatePass)
    .then(step).expect(result.shouldRun and result.gatePass)
    .then(step).expect(result.shouldRun and result.gatePass)
    .then(step).expect(not(result.shouldRun) and result.gatePass)
    .then(step).expect(not(result.shouldRun) and not(result.gatePass))
    .then(step).expect(result.shouldRun and not(result.gatePass))
    .then(step).expect(result.shouldRun and not(result.gatePass))
}
