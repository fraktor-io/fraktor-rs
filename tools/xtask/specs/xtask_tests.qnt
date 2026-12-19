// SPDX-License-Identifier: Apache-2.0
// spec-kind: boundary
// Which required step runs one test target of a Cargo workspace under tools/xtask, and which found
// manifests count (#1805).
module xtask_tests {
  // The facts `xtask xtask-tests` reads about one target, matching workflows_domain::XtaskTestTarget:
  // `root` is whether the root package workflow-verify runs the same file as a [[test]],
  // `named` is whether a cargo test line of the Workflow replays step, resolved, runs the target, and
  // `elsewhere` is whether the command contract::XTASK_TESTS_ELSEWHERE lists for it is in its file.
  type Target = { root: bool, named: bool, elsewhere: bool }

  pure def verdict(t: Target): str =
    if (t.named) "named" else if (t.root) "root" else if (t.elsewhere) "elsewhere" else "unrun"

  // Where a Cargo.toml found by scanning tools/xtask lies, matching workflows_domain::ManifestPlace: under a
  // directory named tests (an input of a test, such as a fixture) or named target (a build output).
  type Place = { tests: bool, target: bool }

  // Whether the workspace of the manifest counts, so its targets must run in a required step.
  pure def counts(p: Place): bool = not(p.tests) and not(p.target)

  pure def target(root: bool, named: bool, elsewhere: bool): Target =
    { root: root, named: named, elsewhere: elsewhere }

  // Every valuation of the three facts, so each mutant of `verdict` diverges on some case.
  pure val cases = [
    // A target the step names, such as workflows.
    target(false, true, false),
    // A target only the root package runs, such as md_links_mbt.
    target(true, false, false),
    // A target only the fast gates run, such as ledger_scala_cases_corpus.
    target(false, false, true),
    // A target nothing runs, such as routes before #1805.
    target(false, false, false),
    // Named and also run by the root package.
    target(true, true, false),
    // Named and also listed elsewhere.
    target(false, true, true),
    // Run by the root package and listed elsewhere.
    target(true, false, true),
    // Run every way.
    target(true, true, true),
  ]

  // Every place, visited beside the cases in turn.
  pure val places = [
    { tests: false, target: false },
    { tests: true, target: false },
    { tests: false, target: true },
    { tests: true, target: true },
  ]

  var index: int
  var current: Target
  var result: str
  var manifest: Place
  var counted: bool

  action visit(i: int): bool = all {
    index' = i,
    current' = cases[i],
    result' = verdict(cases[i]),
    manifest' = places[i % places.length()],
    counted' = counts(places[i % places.length()]),
  }
  action init = visit(0)
  action step = visit((index + 1) % cases.length())

  // The rule, stated without the decision order of `verdict`: a target is unrun exactly when no
  // fact holds, and a run names a fact that holds.
  val noneHolds = not(current.root or current.named or current.elsewhere)
  val namesAHoldingFact = or {
    result == "named" and current.named,
    result == "root" and current.root,
    result == "elsewhere" and current.elsewhere,
    result == "unrun",
  }
  val covered = Set("named", "root", "elsewhere", "unrun").forall(v => cases.indices().exists(i => verdict(cases[i]) == v))
  val safe = and {
    covered,
    (result == "unrun") == noneHolds,
    namesAHoldingFact,
    counted == not(manifest.tests or manifest.target),
  }

  run verdictsTest = init.expect(result == "named" and counted)
    .then(step).expect(result == "root" and not(counted))
    .then(step).expect(result == "elsewhere" and not(counted))
    .then(step).expect(result == "unrun" and not(counted))
    .then(step).expect(result == "named" and counted)
    .then(step).expect(result == "named" and not(counted))
    .then(step).expect(result == "root" and not(counted))
    .then(step).expect(result == "named" and not(counted))
}
