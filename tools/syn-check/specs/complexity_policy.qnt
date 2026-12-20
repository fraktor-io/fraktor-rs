// SPDX-License-Identifier: Apache-2.0
// spec-kind: boundary
// A scan is synchronous. The next scan reads its own policy and files.
// The policy comes from the rules.json built into the checker, or from an explicit --ledger file
// outside a checkout that has its own rules.json; inside or above one, --ledger is refused (#1873, #1938).
module complexity_policy {
  type Scan = {
    event: str,
    cyclomatic: int,
    cognitive: int,
    cyclomaticPolicy: str,
    cognitivePolicy: str,
    source: str,
    cyclomaticFinding: str,
    cognitiveFinding: str,
    ledger: str,
    scope: str,
    status: int,
  }

  var scan: Scan

  pure def classify(score: int, severity: str): str =
    if (score <= 15) "within" else severity

  action inspect(
    eventName: str, cyc: int, cog: int, cycLevel: str, cogLevel: str, health: str, source: str, scope: str
  ): bool = {
    val refused = source == "refused"
    val cycFinding = if (refused) "within" else classify(cyc, cycLevel)
    val cogFinding = if (refused) "within" else classify(cog, cogLevel)
    scan' = {
      event: eventName,
      cyclomatic: cyc,
      cognitive: cog,
      cyclomaticPolicy: cycLevel,
      cognitivePolicy: cogLevel,
      source: health,
      cyclomaticFinding: cycFinding,
      cognitiveFinding: cogFinding,
      ledger: source,
      scope: scope,
      status: if (refused) 2 else if (health != "valid" or cycFinding == "error" or cogFinding == "error") 1 else 0,
    }
  }

  action init = inspect("limit", 15, 15, "warn", "warn", "valid", "override", "checkout")
  action step = any {
    all { scan.event == "limit", inspect("cyclomatic", 16, 15, "warn", "warn", "valid", "override", "checkout") },
    all { scan.event == "cyclomatic", inspect("cognitive", 15, 16, "warn", "warn", "valid", "override", "checkout") },
    all { scan.event == "cognitive", inspect("both", 16, 16, "warn", "warn", "valid", "override", "checkout") },
    all { scan.event == "both", inspect("repeat", 16, 16, "warn", "warn", "valid", "override", "checkout") },
    all { scan.event == "repeat", inspect("error", 16, 16, "error", "error", "valid", "override", "checkout") },
    all { scan.event == "error", inspect("mixed", 16, 16, "error", "warn", "valid", "override", "checkout") },
    all { scan.event == "mixed", inspect("structure", 16, 16, "warn", "warn", "structure", "override", "checkout") },
    all { scan.event == "structure", inspect("parse", 16, 16, "warn", "warn", "parse", "override", "checkout") },
    all { scan.event == "parse", inspect("candidate", 16, 16, "warn", "warn", "valid", "embedded", "checkout") },
    all { scan.event == "candidate", inspect("refused", 16, 16, "warn", "warn", "valid", "refused", "checkout") },
    all { scan.event == "refused", inspect("above", 15, 15, "warn", "warn", "valid", "refused", "above") },
    all {
      scan.event == "above",
      inspect("external", 16, 16, "warn", "warn", "valid", "override", "above-external"),
    },
    all { scan.event == "external", init },
  }

  pure def exact(score: int, severity: str, finding: str): bool = all {
    (finding == "within") iff (score <= 15),
    (finding == "warn") iff (score > 15 and severity == "warn"),
    (finding == "error") iff (score > 15 and severity == "error"),
  }

  val invariant = all {
    // The built-in rules.json warns at 15 whatever rules.json the scanned checkout holds.
    scan.ledger == "embedded" implies (scan.cyclomaticPolicy == "warn" and scan.cognitivePolicy == "warn"),
    (scan.ledger == "refused") iff (scan.status == 2),
    scan.scope == "above" implies (scan.ledger == "refused" and scan.status == 2),
    scan.scope == "above-external" implies (scan.ledger == "override" and scan.status == 0),
    scan.ledger == "refused" implies (scan.cyclomaticFinding == "within" and scan.cognitiveFinding == "within"),
    scan.ledger != "refused" implies exact(scan.cyclomatic, scan.cyclomaticPolicy, scan.cyclomaticFinding),
    scan.ledger != "refused" implies exact(scan.cognitive, scan.cognitivePolicy, scan.cognitiveFinding),
    (scan.status == 0) iff (
      scan.ledger != "refused" and
      scan.source == "valid"
      and (scan.cyclomatic <= 15 or scan.cyclomaticPolicy == "warn")
      and (scan.cognitive <= 15 or scan.cognitivePolicy == "warn")
    ),
  }

  run policyTraceTest = init.then(step).then(step).then(step).then(step)
    .then(step).then(step).then(step).then(step).then(step).then(step)
    .then(step).then(step)
    .expect(scan.event == "external" and scan.status == 0 and invariant)
}
