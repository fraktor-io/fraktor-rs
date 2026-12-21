// SPDX-License-Identifier: Apache-2.0
// spec-kind: boundary
// Pure verdict comparing the Node and headless Chrome reports produced by
// `tools/wasm-browser-prototype/run-node.mjs` and `run-browser.mjs` (#1718).
module wasm_report {
  type Gen = { gen: int, pongs: int, ticks: int }
  type Report = {
    digest: str,
    ok: bool,
    openTimers: int,
    pendingPumps: int,
    generations: List[Gen],
  }

  pure def sameGens(a: List[Gen], b: List[Gen]): bool =
    a.length() == b.length() and a.indices().forall(i => a[i] == b[i])

  pure def verdict(node: Report, browser: Report): str =
    if (not(node.ok)) "node-not-ok"
    else if (not(browser.ok)) "browser-not-ok"
    else if (node.digest == "" or browser.digest == "") "empty-artifact-digest"
    else if (node.digest != browser.digest) "artifact-digest-mismatch"
    else if (node.openTimers != 0 or browser.openTimers != 0) "open-timers-remaining"
    else if (node.pendingPumps != 0 or browser.pendingPumps != 0) "pending-pumps-remaining"
    else if (node.generations.length() == 0 or browser.generations.length() == 0) "empty-generations"
    else if (not(sameGens(node.generations, browser.generations))) "generation-counts-mismatch"
    else "pass"

  pure val g1 = { gen: 1, pongs: 5, ticks: 1 }
  pure val g2 = { gen: 2, pongs: 0, ticks: 0 }
  pure val g3 = { gen: 3, pongs: 5, ticks: 1 }
  pure val g3BadPongs = { gen: 3, pongs: 4, ticks: 1 }
  pure val g3BadTicks = { gen: 3, pongs: 5, ticks: 0 }

  pure val goodGens = [g1, g2, g3]
  pure val goodDigest = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
  pure val otherDigest = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"

  pure val good: Report = {
    digest: goodDigest,
    ok: true,
    openTimers: 0,
    pendingPumps: 0,
    generations: goodGens,
  }

  pure val cases: List[(Report, Report)] = [
    (good, good),
    ({ ...good, ok: false }, good),
    (good, { ...good, ok: false }),
    ({ ...good, digest: "" }, { ...good, digest: "" }),
    (good, { ...good, digest: otherDigest }),
    ({ ...good, openTimers: 1 }, good),
    (good, { ...good, pendingPumps: 1 }),
    ({ ...good, generations: [] }, { ...good, generations: [] }),
    (good, { ...good, generations: [g1, g2, g3BadPongs] }),
    (good, { ...good, generations: [g1, g2, g3BadTicks] }),
    (good, { ...good, generations: [g1, g2] }),
  ]

  var index: int
  var nodeReport: Report
  var browserReport: Report
  var result: str

  action visit(i: int): bool = all {
    index' = i,
    nodeReport' = cases[i]._1,
    browserReport' = cases[i]._2,
    result' = verdict(cases[i]._1, cases[i]._2),
  }

  action init = visit(0)
  action step = visit((index + 1) % cases.length())

  pure val allVerdicts = Set(
    "pass",
    "node-not-ok",
    "browser-not-ok",
    "empty-artifact-digest",
    "artifact-digest-mismatch",
    "open-timers-remaining",
    "pending-pumps-remaining",
    "empty-generations",
    "generation-counts-mismatch",
  )

  val safe = and {
    allVerdicts.forall(v => cases.indices().exists(i => verdict(cases[i]._1, cases[i]._2) == v)),
    (result == "pass") == and {
      nodeReport.ok,
      browserReport.ok,
      nodeReport.digest != "",
      nodeReport.digest == browserReport.digest,
      nodeReport.openTimers == 0,
      browserReport.openTimers == 0,
      nodeReport.pendingPumps == 0,
      browserReport.pendingPumps == 0,
      nodeReport.generations.length() > 0,
      sameGens(nodeReport.generations, browserReport.generations),
    },
  }

  run verdictTest = init
    .then(all { assert(result == "pass"), step })
    .then(all { assert(result == "node-not-ok"), step })
    .then(all { assert(result == "browser-not-ok"), step })
    .then(all { assert(result == "empty-artifact-digest"), step })
    .then(all { assert(result == "artifact-digest-mismatch"), step })
    .then(all { assert(result == "open-timers-remaining"), step })
    .then(all { assert(result == "pending-pumps-remaining"), step })
    .then(all { assert(result == "empty-generations"), step })
    .then(all { assert(result == "generation-counts-mismatch"), step })
}
