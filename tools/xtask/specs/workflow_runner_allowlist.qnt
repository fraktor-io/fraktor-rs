// SPDX-License-Identifier: Apache-2.0
// spec-kind: boundary
// GitHub-hosted runner allowlist for uncontracted and unrouted workflow jobs (#1814).
// Matches `workflows_domain::runner_allowlist` and is proved in
// `tools/lean/tooling/WorkflowRunnerAllowlist.lean`.
module workflow_runner_allowlist {
  type RunnerCase = {
    name: str,
    kind: str,
    label: str,
    matrixNonEmpty: bool,
    matrixAllHosted: bool,
  }

  pure def isHostedLabel(label: str): bool =
    label == "ubuntu-latest"
      or label == "ubuntu-24.04"
      or label == "windows-latest"
      or label == "macos-latest"

  pure def verdict(c: RunnerCase): str =
    if (c.kind == "reusable-workflow") "allowed"
    else if (c.kind == "literal") (if (isHostedLabel(c.label)) "allowed" else "rejected")
    else if (c.kind == "matrix") (if (c.matrixNonEmpty and c.matrixAllHosted) "allowed" else "rejected")
    else "rejected"

  pure def runnerCase(
    name: str,
    kind: str,
    label: str,
    matrixNonEmpty: bool,
    matrixAllHosted: bool
  ): RunnerCase = {
    name: name,
    kind: kind,
    label: label,
    matrixNonEmpty: matrixNonEmpty,
    matrixAllHosted: matrixAllHosted,
  }

  pure val cases = [
    // Allowed GitHub-hosted literal labels.
    runnerCase("ubuntu-latest", "literal", "ubuntu-latest", false, false),
    runnerCase("ubuntu-24.04", "literal", "ubuntu-24.04", false, false),
    runnerCase("windows-latest", "literal", "windows-latest", false, false),
    runnerCase("macos-latest", "literal", "macos-latest", false, false),
    // Allowed all-hosted matrix and reusable workflow call.
    runnerCase("matrix-hosted", "matrix", "", true, true),
    runnerCase("reusable-workflow", "reusable-workflow", "", false, false),
    // Issue #1814 four negative-control cases plus control.
    runnerCase("fraktor-pr", "literal", "fraktor-pr", false, false),
    runnerCase("label-array-no-self-hosted", "unresolved", "", false, false),
    runnerCase("matrix-self-hosted", "matrix", "", true, false),
    runnerCase("fraktor-mq", "literal", "fraktor-mq", false, false),
    runnerCase("control-self-hosted-array", "unresolved", "", false, false),
    // Fail-closed edge cases.
    runnerCase("matrix-empty", "matrix", "", false, false),
    runnerCase("unknown-expr", "unresolved", "", false, false),
  ]

  var index: int
  var current: RunnerCase
  var result: str

  action visit(i: int): bool = all {
    index' = i,
    current' = cases[i],
    result' = verdict(cases[i]),
  }
  action init = visit(0)
  action step = visit((index + 1) % cases.length())

  val literalSafe = (current.kind == "literal") implies ((result == "allowed") == isHostedLabel(current.label))
  val matrixSafe = (current.kind == "matrix") implies ((result == "allowed") == (current.matrixNonEmpty and current.matrixAllHosted))
  val unresolvedSafe = (current.kind == "unresolved") implies (result == "rejected")
  val reusableSafe = (current.kind == "reusable-workflow") implies (result == "allowed")
  val covered = Set("allowed", "rejected").forall(v => cases.indices().exists(i => verdict(cases[i]) == v))
  val safe = and { covered, literalSafe, matrixSafe, unresolvedSafe, reusableSafe }

  run allowlistTest = init.expect(result == "allowed")
    .then(step).expect(result == "allowed")
    .then(step).expect(result == "allowed")
    .then(step).expect(result == "allowed")
    .then(step).expect(result == "allowed")
    .then(step).expect(result == "allowed")
    .then(step).expect(result == "rejected")
    .then(step).expect(result == "rejected")
    .then(step).expect(result == "rejected")
    .then(step).expect(result == "rejected")
    .then(step).expect(result == "rejected")
    .then(step).expect(result == "rejected")
    .then(step).expect(result == "rejected")
}
