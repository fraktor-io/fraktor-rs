// SPDX-License-Identifier: Apache-2.0
// spec-kind: boundary
// The `veil` entry of one quint-verify/<spec>.json and the check Veil gives it (#1353).
module veil_registration {
  // The facts the CLI reads from the entry and the tree: whether every value the entry gives Quint
  // is a name (so none reads as an option such as --trust-smt), a proof file and the invariants it
  // proves, whether the file is directly under tools/lean-veil/ and tracked, and whether an
  // invariant is named `invariant`, which Quint 0.35.0 does not escape in the obligations of
  // `--proofs`.
  type Entry = {
    names: bool, proof: bool, invariants: bool, inDir: bool, tracked: bool, reserved: bool
  }

  pure def verdict(e: Entry): str =
    if (not(e.names)) "invalid-name"
    else if (not(e.proof)) (if (e.invariants) "invariants-without-proof" else "model-check")
    else if (not(e.invariants)) "proof-without-invariants"
    else if (not(e.inDir)) "proof-outside-dir"
    else if (not(e.tracked)) "missing-proof"
    else if (e.reserved) "reserved-invariant"
    else "prove"

  // An entry the CLI can meet: without a proof file it reads no directory and no tracking, and a
  // reserved name is one of the listed invariants.
  pure def realizable(e: Entry): bool = and {
    not(e.proof) implies and { not(e.inDir), not(e.tracked) },
    e.reserved implies e.invariants,
  }

  pure def entry(
    names: bool, proof: bool, invariants: bool, inDir: bool, tracked: bool, reserved: bool
  ): Entry = {
    names: names, proof: proof, invariants: invariants, inDir: inDir, tracked: tracked,
    reserved: reserved,
  }

  pure val cases = [
    entry(true, false, false, false, false, false),
    entry(true, true, true, true, true, false),
    entry(true, false, true, false, false, false),
    entry(true, true, false, true, true, false),
    entry(true, true, true, false, true, false),
    entry(true, true, true, true, false, false),
    entry(true, true, true, true, true, true),
    entry(true, false, true, false, false, true),
    entry(true, true, true, false, false, false),
    entry(true, true, true, true, false, true),
    entry(false, false, false, false, false, false),
    entry(false, true, true, true, true, false),
  ]

  // One workflow run, as `xtask veil hourly` reads it: its exact ref and event name. Quint compares
  // strings by their exact characters, so `refs/heads/Main` is another branch.
  type Run = { gitRef: str, event: str }

  pure def hourly(r: Run): bool =
    r.gitRef == "refs/heads/main" and (r.event == "schedule" or r.event == "workflow_dispatch")

  pure def workflow(gitRef: str, event: str): Run = { gitRef: gitRef, event: event }

  pure val runs = [
    workflow("refs/heads/main", "schedule"),
    workflow("refs/heads/Main", "workflow_dispatch"),
    workflow("refs/heads/main", "workflow_dispatch"),
    workflow("refs/tags/main", "workflow_dispatch"),
    workflow("refs/heads/feature", "workflow_dispatch"),
    workflow("refs/heads/main", "pull_request"),
    workflow("refs/heads/MAIN", "schedule"),
    workflow("refs/heads/main", "push"),
    workflow("refs/heads/main", "merge_group"),
    workflow("refs/heads/main-next", "schedule"),
    workflow("refs/heads/main", "Schedule"),
    workflow("refs/heads/main", "schedule"),
  ]

  var index: int
  var current: Entry
  var result: str
  var workflowRun: Run
  var due: bool

  action visit(i: int): bool = all {
    index' = i,
    current' = cases[i],
    result' = verdict(cases[i]),
    workflowRun' = runs[i],
    due' = hourly(runs[i]),
  }
  action init = visit(0)
  action step = visit((index + 1) % cases.length())

  // The rule, stated without the decision order of `verdict`: every value given to Quint is a name,
  // a proof file and its invariants come together, and a proof file is a tracked file directly
  // under tools/lean-veil/ that proves no invariant named `invariant`.
  val accepted = and {
    current.names,
    current.proof == current.invariants,
    current.proof implies and { current.inDir, current.tracked, not(current.reserved) },
  }
  val covered = Set(
    "model-check", "prove", "invalid-name", "invariants-without-proof", "proof-without-invariants",
    "proof-outside-dir", "missing-proof", "reserved-invariant",
  ).forall(v => cases.indices().exists(i => verdict(cases[i]) == v))
  // The hourly rule: only main itself, and only a schedule or a dispatch; both answers occur.
  val hourlyCovered = Set(true, false).forall(d => runs.indices().exists(i => hourly(runs[i]) == d))
  val dueOnlyOnMain = due implies and {
    workflowRun.gitRef == "refs/heads/main",
    Set("schedule", "workflow_dispatch").contains(workflowRun.event),
  }
  val safe = and {
    covered,
    hourlyCovered,
    dueOnlyOnMain,
    runs.length() == cases.length(),
    realizable(current),
    (result == "model-check" or result == "prove") == accepted,
    (result == "prove") == (accepted and current.proof),
  }

  run verdictsTest = init
    .then(all { assert(result == "model-check"), step })
    .then(all { assert(result == "prove"), step })
    .then(all { assert(result == "invariants-without-proof"), step })
    .then(all { assert(result == "proof-without-invariants"), step })
    .then(all { assert(result == "proof-outside-dir"), step })
    .then(all { assert(result == "missing-proof"), step })
    .then(all { assert(result == "reserved-invariant"), step })

  run hourlyTest = init
    .then(all { assert(due), step })
    .then(all { assert(not(due)), step })
    .then(all { assert(due), step })
    .then(all { assert(not(due)), step })
}
