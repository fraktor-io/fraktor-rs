// SPDX-License-Identifier: Apache-2.0
// spec-kind: boundary
// A scan is synchronous. The next scan reads its own policy and files.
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
    status: int,
  }

  var scan: Scan

  pure def classify(score: int, severity: str): str =
    if (score <= 15) "within" else severity

  action inspect(eventName: str, cyc: int, cog: int, cycLevel: str, cogLevel: str, health: str): bool = {
    val cycFinding = classify(cyc, cycLevel)
    val cogFinding = classify(cog, cogLevel)
    scan' = {
      event: eventName,
      cyclomatic: cyc,
      cognitive: cog,
      cyclomaticPolicy: cycLevel,
      cognitivePolicy: cogLevel,
      source: health,
      cyclomaticFinding: cycFinding,
      cognitiveFinding: cogFinding,
      status: if (health != "valid" or cycFinding == "error" or cogFinding == "error") 1 else 0,
    }
  }

  action init = inspect("limit", 15, 15, "warn", "warn", "valid")
  action step = any {
    all { scan.event == "limit", inspect("cyclomatic", 16, 15, "warn", "warn", "valid") },
    all { scan.event == "cyclomatic", inspect("cognitive", 15, 16, "warn", "warn", "valid") },
    all { scan.event == "cognitive", inspect("both", 16, 16, "warn", "warn", "valid") },
    all { scan.event == "both", inspect("repeat", 16, 16, "warn", "warn", "valid") },
    all { scan.event == "repeat", inspect("error", 16, 16, "error", "error", "valid") },
    all { scan.event == "error", inspect("mixed", 16, 16, "error", "warn", "valid") },
    all { scan.event == "mixed", inspect("structure", 16, 16, "warn", "warn", "structure") },
    all { scan.event == "structure", inspect("parse", 16, 16, "warn", "warn", "parse") },
    all { scan.event == "parse", init },
  }

  pure def exact(score: int, severity: str, finding: str): bool = all {
    (finding == "within") iff (score <= 15),
    (finding == "warn") iff (score > 15 and severity == "warn"),
    (finding == "error") iff (score > 15 and severity == "error"),
  }

  val invariant = all {
    exact(scan.cyclomatic, scan.cyclomaticPolicy, scan.cyclomaticFinding),
    exact(scan.cognitive, scan.cognitivePolicy, scan.cognitiveFinding),
    (scan.status == 0) iff (
      scan.source == "valid"
      and (scan.cyclomatic <= 15 or scan.cyclomaticPolicy == "warn")
      and (scan.cognitive <= 15 or scan.cognitivePolicy == "warn")
    ),
  }

  run policyTraceTest = init.then(step).then(step).then(step).then(step)
    .then(step).then(step).then(step).then(step)
    .expect(scan.event == "parse" and scan.status == 1 and invariant)
}
