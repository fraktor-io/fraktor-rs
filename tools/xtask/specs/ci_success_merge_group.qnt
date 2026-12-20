// SPDX-License-Identifier: Apache-2.0
// spec-kind: boundary
// CI Success on GitHub Merge Queue (`merge_group`) commits (#2082, #2085).
// Evaluates an active `merge_group` commit alongside its queued Ready PR.
// Only `merge_group`-event runs from the canonical workflow files (Main PR CI, Lean Verify,
// PR readiness tests) count. Main PR CI requires its terminal Fraktor CI Gate and either the
// two-stage pipeline (`fast-gates`, `merge-group-preflight`, and both `merge-group-tests` shards
// succeeded with `docs-check` skipped) or docs-only (`docs-check` succeeded with all three
// pipeline jobs skipped); unlike `pull_request`, there is no Draft shape on `merge_group`, so
// skipping all jobs fails. Lean Verify requires `Lean Verify Gate` succeeded, and PR readiness
// tests requires `readiness-tests` succeeded. Review threads, merge conflicts, or Draft state on
// the queued PR block `CI Success` on the `merge_group` head, and unreadable `merge_group` suites
// are isolated from the PR head. Stale `pullRequest.mergeable == UNKNOWN` keeps the PR head
// `pending`, while the already-synthesized `merge_group` head is not blocked by `UNKNOWN` (#2085).
module ci_success_merge_group {
  // wf: "Main PR CI", "Lean Verify", or "PR readiness tests".
  // ev: true when workflowRun.event == "merge_group".
  // file: true when workflowRun.file.path is the canonical workflow file.
  // state: "queued", "running", "success", "failure", or "cancelled".
  // gate: terminal gate job ("missing", "running", "success", "skipped", "failure").
  // jobs (Main PR CI only):
  //   "none", "running", "shard2running", "shard2missing", "unexpanded",
  //   "passed", "docs", "failed", "testsskipped", "allskipped", "docswithfast".
  type Suite = { wf: str, ev: bool, file: bool, state: str, gate: str, jobs: str }

  var phase: int
  var draft: bool
  var threads: int
  var mergeable: str
  var readable: bool
  var suites: List[Suite]
  var prStatus: str
  var groupStatus: str

  pure def counts(x: Suite, wf: str): bool = x.wf == wf and x.ev and x.file

  pure def rank(state: str): int =
    if (state == "failure" or state == "cancelled") 3
    else if (state == "queued" or state == "running") 2
    else if (state == "success") 1
    else 0

  pure def gateRun(state: str, gate: str): str = {
    val g =
      if (gate == "failure" or gate == "skipped") "failure"
      else if (gate == "missing" or gate == "running") "running"
      else "success"
    val s = if (state == "queued") "running" else state
    if (rank(s) == 3 or rank(g) == 3) "failure"
    else if (rank(s) == 2 or rank(g) == 2) "running"
    else "success"
  }

  pure def observed(s: List[Suite], wf: str): str =
    s.foldl("missing", (acc, x) => {
      val effective = gateRun(x.state, x.gate)
      if (counts(x, wf) and rank(effective) > rank(acc)) effective else acc
    })

  pure def unfinished(jobs: str): bool =
    Set("none", "running", "shard2running", "shard2missing", "unexpanded").contains(jobs)

  pure def failedJobs(jobs: str): bool =
    Set("failed", "testsskipped", "allskipped", "docswithfast").contains(jobs)

  pure def jobRank(jobs: str): int =
    if (failedJobs(jobs)) 3 else if (unfinished(jobs)) 2 else 1

  pure def core(s: List[Suite]): str =
    s.foldl("none", (acc, x) =>
      if (counts(x, "Main PR CI") and (acc == "none" or jobRank(x.jobs) > jobRank(acc))) x.jobs else acc)

  pure def ciVerdict(isDraft: bool, isReadable: bool, s: List[Suite]): str =
    if (not(isReadable)) "pending"
    else {
      val m = observed(s, "Main PR CI")
      val l = observed(s, "Lean Verify")
      val t = observed(s, "PR readiness tests")
      val jobs = core(s)
      if (Set(m, l, t).exists(r => r == "failure" or r == "cancelled") or failedJobs(jobs)) "failure"
      else if (Set(m, l, t) != Set("success") or unfinished(jobs)) "pending"
      else if (isDraft) "pending"
      else "success"
    }

  pure def groupVerdict(isDraft: bool, open: int, m: str, isReadable: bool, s: List[Suite]): str =
    if (open > 0 or m == "CONFLICTING") "failure"
    else ciVerdict(isDraft, isReadable, s)

  pure def prVerdict(isDraft: bool, open: int, m: str): str =
    if (open > 0 or m == "CONFLICTING") "failure"
    else if (m == "UNKNOWN" or isDraft) "pending"
    else "success"

  pure def suite(wf: str, state: str, gate: str, jobs: str): Suite =
    { wf: wf, ev: true, file: true, state: state, gate: gate, jobs: if (wf == "Main PR CI") jobs else "none" }

  pure def allPassed(mainJobs: str): List[Suite] = [
    suite("Main PR CI", "success", "success", mainJobs),
    suite("Lean Verify", "success", "success", "none"),
    suite("PR readiness tests", "success", "success", "none"),
  ]

  action go(at: int, d: bool, open: int, m: str, isReadable: bool, after: List[Suite]): bool = all {
    phase == at,
    phase' = at + 1,
    draft' = d,
    threads' = open,
    mergeable' = m,
    readable' = isReadable,
    suites' = after,
    prStatus' = prVerdict(d, open, m),
    groupStatus' = groupVerdict(d, open, m, isReadable, after),
  }

  action move(at: int, after: List[Suite]): bool = go(at, false, 0, "MERGEABLE", true, after)

  action init = all {
    phase' = 0,
    draft' = false,
    threads' = 0,
    mergeable' = "MERGEABLE",
    readable' = true,
    suites' = [],
    prStatus' = "success",
    groupStatus' = "unpublished",
  }

  action enterQueue = move(0, [
    suite("Main PR CI", "queued", "missing", "none"),
    suite("Lean Verify", "queued", "missing", "none"),
    suite("PR readiness tests", "queued", "missing", "none"),
  ])
  action stage1Running = move(1, [
    suite("Main PR CI", "running", "missing", "running"),
    suite("Lean Verify", "running", "running", "none"),
    suite("PR readiness tests", "running", "running", "none"),
  ])
  action shard1DoneShard2Running = move(2, [
    suite("Main PR CI", "running", "missing", "shard2running"),
    suite("Lean Verify", "success", "success", "none"),
    suite("PR readiness tests", "success", "success", "none"),
  ])
  action shard2Missing = move(3, [
    suite("Main PR CI", "success", "success", "shard2missing"),
    suite("Lean Verify", "success", "success", "none"),
    suite("PR readiness tests", "success", "success", "none"),
  ])
  action unexpandedTestsSucceeded = move(4, [
    suite("Main PR CI", "success", "success", "unexpanded"),
    suite("Lean Verify", "success", "success", "none"),
    suite("PR readiness tests", "success", "success", "none"),
  ])
  action mainPassedLeanWaiting = move(5, [
    suite("Main PR CI", "success", "success", "passed"),
    suite("Lean Verify", "running", "missing", "none"),
    suite("PR readiness tests", "success", "success", "none"),
  ])
  action leanGateMissing = move(6, [
    suite("Main PR CI", "success", "success", "passed"),
    suite("Lean Verify", "success", "missing", "none"),
    suite("PR readiness tests", "success", "success", "none"),
  ])
  action testsWaiting = move(7, [
    suite("Main PR CI", "success", "success", "passed"),
    suite("Lean Verify", "success", "success", "none"),
    suite("PR readiness tests", "running", "running", "none"),
  ])
  action allGreen = move(8, allPassed("passed"))
  action reviewThreadOpens = go(9, false, 1, "MERGEABLE", true, allPassed("passed"))
  action reviewThreadResolved = go(10, false, 0, "MERGEABLE", true, allPassed("passed"))
  action conflictAppears = go(11, false, 0, "CONFLICTING", true, allPassed("passed"))
  action conflictResolved = go(12, false, 0, "MERGEABLE", true, allPassed("passed"))
  action prBecomesDraft = go(13, true, 0, "MERGEABLE", true, allPassed("passed"))
  action prReadyAgain = go(14, false, 0, "MERGEABLE", true, allPassed("passed"))
  action docsOnlyPasses = move(15, allPassed("docs"))
  action preflightFails = move(16, [
    suite("Main PR CI", "cancelled", "failure", "failed"),
    suite("Lean Verify", "success", "success", "none"),
    suite("PR readiness tests", "success", "success", "none"),
  ])
  action rerunRunning = move(17, [
    suite("Main PR CI", "running", "missing", "running"),
    suite("Lean Verify", "success", "success", "none"),
    suite("PR readiness tests", "success", "success", "none"),
  ])
  action rerunPasses = move(18, allPassed("passed"))
  action testsSkippedOutsideDocs = move(19, allPassed("testsskipped"))
  action allJobsSkipped = move(20, allPassed("allskipped"))
  action docsWithFast = move(21, allPassed("docswithfast"))
  action leanGateSkipped = move(22, [
    suite("Main PR CI", "success", "success", "passed"),
    suite("Lean Verify", "success", "skipped", "none"),
    suite("PR readiness tests", "success", "success", "none"),
  ])
  action readinessTestsSkipped = move(23, [
    suite("Main PR CI", "success", "success", "passed"),
    suite("Lean Verify", "success", "success", "none"),
    suite("PR readiness tests", "success", "skipped", "none"),
  ])
  action pullRequestEventIgnored = move(24, [
    { wf: "Main PR CI", ev: false, file: true, state: "success", gate: "success", jobs: "passed" },
    suite("Lean Verify", "success", "success", "none"),
    suite("PR readiness tests", "success", "success", "none"),
  ])
  action foreignFileIgnored = move(25, [
    { wf: "Main PR CI", ev: true, file: false, state: "success", gate: "success", jobs: "passed" },
    suite("Lean Verify", "success", "success", "none"),
    suite("PR readiness tests", "success", "success", "none"),
  ])
  action unreadableGroupSuites = go(26, false, 0, "MERGEABLE", false, allPassed("passed"))
  // Stale pullRequest.mergeable == UNKNOWN after an earlier batch merged (#2085).
  action unknownMergeablePasses = go(27, false, 0, "UNKNOWN", true, allPassed("passed"))
  action unknownMergeableBlockedByThread = go(28, false, 1, "UNKNOWN", true, allPassed("passed"))
  action unknownMergeableBlockedByDraft = go(29, true, 0, "UNKNOWN", true, allPassed("passed"))
  action unknownMergeableWaitingOnCi = go(30, false, 0, "UNKNOWN", true, [
    suite("Main PR CI", "success", "success", "passed"),
    suite("Lean Verify", "running", "missing", "none"),
    suite("PR readiness tests", "success", "success", "none"),
  ])
  action unknownMergeableFailedCi = go(31, false, 0, "UNKNOWN", true, [
    suite("Main PR CI", "failure", "failure", "failed"),
    suite("Lean Verify", "success", "success", "none"),
    suite("PR readiness tests", "success", "success", "none"),
  ])

  action step = any {
    enterQueue, stage1Running, shard1DoneShard2Running, shard2Missing, unexpandedTestsSucceeded,
    mainPassedLeanWaiting, leanGateMissing, testsWaiting, allGreen,
    reviewThreadOpens, reviewThreadResolved, conflictAppears, conflictResolved,
    prBecomesDraft, prReadyAgain, docsOnlyPasses,
    preflightFails, rerunRunning, rerunPasses,
    testsSkippedOutsideDocs, allJobsSkipped, docsWithFast,
    leanGateSkipped, readinessTestsSkipped,
    pullRequestEventIgnored, foreignFileIgnored, unreadableGroupSuites,
    unknownMergeablePasses, unknownMergeableBlockedByThread, unknownMergeableBlockedByDraft,
    unknownMergeableWaitingOnCi, unknownMergeableFailedCi,
  }

  val safe = all {
    groupStatus == "success" implies all {
      not(draft),
      threads == 0,
      mergeable != "CONFLICTING",
      readable,
      observed(suites, "Main PR CI") == "success",
      observed(suites, "Lean Verify") == "success",
      observed(suites, "PR readiness tests") == "success",
      core(suites).in(Set("passed", "docs")),
    },
    (mergeable == "UNKNOWN" and threads == 0) implies prStatus == "pending",
    draft implies groupStatus != "success",
    (threads > 0 or mergeable == "CONFLICTING") implies groupStatus == "failure",
    not(readable) implies (groupStatus != "success" and prStatus == "success"),
    phase.in(Set(1, 2, 3, 4, 5, 6, 7, 8, 14, 18, 25, 26, 27, 30, 31)) implies groupStatus == "pending",
    phase.in(Set(10, 12, 17, 20, 21, 22, 23, 24, 29, 32)) implies groupStatus == "failure",
    phase.in(Set(9, 11, 13, 15, 16, 19, 28)) implies groupStatus == "success",
  }

  run walkTest = init
    .then(enterQueue)
    .then(all { assert(groupStatus == "pending"), stage1Running })
    .then(all { assert(groupStatus == "pending"), shard1DoneShard2Running })
    .then(all { assert(groupStatus == "pending"), shard2Missing })
    .then(all { assert(groupStatus == "pending"), unexpandedTestsSucceeded })
    .then(all { assert(groupStatus == "pending"), mainPassedLeanWaiting })
    .then(all { assert(groupStatus == "pending"), leanGateMissing })
    .then(all { assert(groupStatus == "pending"), testsWaiting })
    .then(all { assert(groupStatus == "pending"), allGreen })
    .then(all { assert(groupStatus == "success"), reviewThreadOpens })
    .then(all { assert(groupStatus == "failure"), reviewThreadResolved })
    .then(all { assert(groupStatus == "success"), conflictAppears })
    .then(all { assert(groupStatus == "failure"), conflictResolved })
    .then(all { assert(groupStatus == "success"), prBecomesDraft })
    .then(all { assert(groupStatus == "pending"), prReadyAgain })
    .then(all { assert(groupStatus == "success"), docsOnlyPasses })
    .then(all { assert(groupStatus == "success"), preflightFails })
    .then(all { assert(groupStatus == "failure"), rerunRunning })
    .then(all { assert(groupStatus == "pending"), rerunPasses })
    .then(all { assert(groupStatus == "success"), testsSkippedOutsideDocs })
    .then(all { assert(groupStatus == "failure"), allJobsSkipped })
    .then(all { assert(groupStatus == "failure"), docsWithFast })
    .then(all { assert(groupStatus == "failure"), leanGateSkipped })
    .then(all { assert(groupStatus == "failure"), readinessTestsSkipped })
    .then(all { assert(groupStatus == "failure"), pullRequestEventIgnored })
    .then(all { assert(groupStatus == "pending"), foreignFileIgnored })
    .then(all { assert(groupStatus == "pending"), unreadableGroupSuites })
    .then(all { assert(groupStatus == "pending" and prStatus == "success"), unknownMergeablePasses })
    .then(all { assert(groupStatus == "success" and prStatus == "pending"), unknownMergeableBlockedByThread })
    .then(all { assert(groupStatus == "failure" and prStatus == "failure"), unknownMergeableBlockedByDraft })
    .then(all { assert(groupStatus == "pending" and prStatus == "pending"), unknownMergeableWaitingOnCi })
    .then(all { assert(groupStatus == "pending" and prStatus == "pending"), unknownMergeableFailedCi })
    .then(all { assert(safe and groupStatus == "failure" and prStatus == "pending"), init })
}
