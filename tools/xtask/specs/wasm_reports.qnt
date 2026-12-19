// SPDX-License-Identifier: Apache-2.0
// The Node report and the headless Chrome report of the browser Wasm prototype, and whether CI
// accepts them together (#1718).
module wasm_reports {
  // The facts the CLI reads from one report: every field the verdict reads is there with its type,
  // `ok` is true, and `openTimers` and `pendingPumps` are 0.
  type Report = { complete: bool, ok: bool, timersClosed: bool, pumpsDrained: bool }

  // Both reports, whether headless Chrome ran at all (without a Chrome binary only Node runs),
  // whether they name the same artifact SHA-256, and whether they list the same generations with
  // equal pongs and ticks.
  type Pair = { node: Report, browserRun: bool, browser: Report, sameArtifact: bool, sameCounts: bool }

  // The Node report alone, when Chrome did not run: what it lacks first, else that Chrome did not
  // run. It never agrees.
  pure def alone(r: Report): str =
    if (not(r.complete)) "incomplete"
    else if (not(r.ok)) "failed"
    else if (not(r.timersClosed)) "open-timers"
    else if (not(r.pumpsDrained)) "pending-pumps"
    else "browser-not-run"

  pure def verdict(p: Pair): str =
    if (not(p.browserRun)) alone(p.node)
    else if (not(p.node.complete and p.browser.complete)) "incomplete"
    else if (not(p.node.ok and p.browser.ok)) "failed"
    else if (not(p.sameArtifact)) "digest-mismatch"
    else if (not(p.node.timersClosed and p.browser.timersClosed)) "open-timers"
    else if (not(p.node.pumpsDrained and p.browser.pumpsDrained)) "pending-pumps"
    else if (not(p.sameCounts)) "count-mismatch"
    else "agree"

  pure def report(complete: bool, ok: bool, timersClosed: bool, pumpsDrained: bool): Report = {
    complete: complete, ok: ok, timersClosed: timersClosed, pumpsDrained: pumpsDrained,
  }

  pure val clean = report(true, true, true, true)

  pure def pair(node: Report, browser: Report, sameArtifact: bool, sameCounts: bool): Pair = {
    node: node, browserRun: true, browser: browser, sameArtifact: sameArtifact, sameCounts: sameCounts,
  }

  // Only Node ran: the CLI reads no browser report, so it compares nothing.
  pure def nodeOnly(node: Report): Pair = {
    node: node, browserRun: false, browser: incomplete, sameArtifact: false, sameCounts: false,
  }

  // A report the CLI can meet: an incomplete one reads as not passed, and a failed runner may still
  // have left timers or pumps behind.
  pure def realizable(r: Report): bool = not(r.complete) implies and {
    not(r.ok), not(r.timersClosed), not(r.pumpsDrained),
  }

  pure val incomplete = report(false, false, false, false)

  pure val cases = [
    pair(clean, clean, true, true),
    pair(report(true, false, true, true), clean, true, true),
    pair(clean, clean, false, true),
    pair(clean, incomplete, true, true),
    pair(clean, report(true, false, true, true), false, false),
    pair(report(true, true, false, true), clean, true, true),
    pair(clean, report(true, true, true, false), true, true),
    pair(clean, clean, true, false),
    pair(incomplete, report(true, false, false, false), false, false),
    pair(report(true, true, false, false), clean, true, false),
    pair(clean, clean, false, false),
    nodeOnly(clean),
    nodeOnly(report(true, false, true, true)),
    nodeOnly(incomplete),
    pair(clean, clean, true, true),
  ]

  var index: int
  var current: Pair
  var result: str

  action visit(i: int): bool = all {
    index' = i,
    current' = cases[i],
    result' = verdict(cases[i]),
  }
  action init = visit(0)
  action step = visit((index + 1) % cases.length())

  // The rule, stated without the decision order of `verdict`: both reports are complete, passed and
  // left nothing behind, and they name the same artifact and count the same pongs and ticks.
  pure def passed(r: Report): bool = and { r.complete, r.ok, r.timersClosed, r.pumpsDrained }
  val accepted = and {
    current.browserRun,
    passed(current.node),
    passed(current.browser),
    current.sameArtifact,
    current.sameCounts,
  }
  val covered = Set(
    "agree", "incomplete", "failed", "digest-mismatch", "open-timers", "pending-pumps", "count-mismatch",
    "browser-not-run",
  ).forall(v => cases.indices().exists(i => verdict(cases[i]) == v))
  val safe = and {
    covered,
    realizable(current.node),
    realizable(current.browser),
    (result == "agree") == accepted,
    (result == "browser-not-run") == and { not(current.browserRun), passed(current.node) },
  }

  run verdictsTest = init
    .then(all { assert(result == "agree"), step })
    .then(all { assert(result == "failed"), step })
    .then(all { assert(result == "digest-mismatch"), step })
    .then(all { assert(result == "incomplete"), step })
    .then(all { assert(result == "failed"), step })
    .then(all { assert(result == "open-timers"), step })
    .then(all { assert(result == "pending-pumps"), step })
    .then(all { assert(result == "count-mismatch"), step })
}
