// SPDX-License-Identifier: Apache-2.0
// spec-kind: boundary
module check_runner {
  var phase: str
  var notification: str
  var parity: bool
  var cancelled: bool
  var tests: bool
  var lints: bool
  var index: int

  action init = all {
    phase' = "Planned", notification' = "plan", parity' = false, cancelled' = false,
    tests' = false, lints' = false, index' = 0
  }

  pure val scenarios = [
    "inventory", "start", "lints", "tests", "verify",
    "plan", "inventory", "start", "cancel", "tests", "lints", "verify",
    "plan", "mismatch", "start",
    "plan", "inventory", "start", "tests", "tests", "lints", "verify",
    "plan", "inventory", "start", "lost", "verify",
    "plan", "inventory", "start", "stale", "verify",
    "plan", "inventory", "start", "crash", "verify",
    "plan", "inventory", "start", "tests", "lints", "verify"
  ]

  action advance(msg: str): bool = {
    val fresh = msg == "plan"
    val running = phase == "Running"
    val terminal = Set("Failed", "Cancelled", "Verified").contains(phase)
    all {
      index' = index + 1, notification' = msg,
      parity' = if (fresh) false else parity or (phase == "Planned" and msg == "inventory"),
      cancelled' = if (fresh) false else cancelled or (not(terminal) and msg == "cancel"),
      tests' = (not(fresh) and (tests or (running and msg == "tests"))),
      lints' = (not(fresh) and (lints or (running and msg == "lints"))),
      phase' = if (fresh) "Planned"
        else if (terminal) phase
        else if (msg == "cancel") "Cancelled"
        else if (phase == "Planned" and msg == "inventory") "InventoryVerified"
        else if (phase == "InventoryVerified" and msg == "start") "Running"
        else if (running and msg == "tests" and not(tests)) (if (lints) "EvidenceCollected" else "Running")
        else if (running and msg == "lints" and not(lints)) (if (tests) "EvidenceCollected" else "Running")
        else if (phase == "EvidenceCollected" and msg == "verify") "Verified"
        else "Failed"
    }
  }
  action step = {
    nondet msg = Set("inventory", "start", "cancel", "tests", "lints", "verify", "mismatch", "crash", "lost", "stale").oneOf()
    advance(msg)
  }
  action replay = advance(scenarios[index % scenarios.length()])
  val safe = and {
    phase == "Verified" implies (tests and lints and parity),
    cancelled implies phase == "Cancelled",
    Set("Running", "EvidenceCollected").contains(phase) implies parity
  }

  // Both kinds of evidence, then the verification.
  run evidenceThenVerifyTest =
    init
      .then(advance("inventory"))
      .then(advance("start"))
      .then(advance("tests"))
      .expect(phase == "Running" and tests and not(lints))
      .then(advance("lints"))
      .expect(phase == "EvidenceCollected")
      .then(advance("verify"))
      .expect(phase == "Verified" and safe)

  run verifyWithoutEvidenceFailsTest =
    init
      .then(advance("inventory"))
      .then(advance("start"))
      .then(advance("verify"))
      .expect(phase == "Failed" and safe)
}
