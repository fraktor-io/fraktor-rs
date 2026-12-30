// SPDX-License-Identifier: Apache-2.0
// spec-kind: boundary
// CI Success on GitHub Merge Queue (`merge_group`) commits (#2082, #2085).
// Evaluates an active `merge_group` commit alongside its queued Ready PR.
// Only `merge_group`-event runs from the canonical workflow files (Main PR CI, Lean Verify,
// PR readiness tests) count. Main PR CI requires its terminal Fraktor CI Gate and either the
// two-stage pipeline (`fast-gates`, `merge-group-preflight`, and `merge-group-tests` succeeded with
// `docs-check` skipped) or docs-only (`docs-check` succeeded with all three pipeline jobs skipped).
// `merge-group-tests` has as many shards as `MERGE_GROUP_TEST_SHARDS` says, which a reader of the
// checks does not know: every shard that is there and `merge-group-tests-gate`, which compares the
// shards with that number, must succeed; unlike `pull_request`, there is no Draft shape on `merge_group`, so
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
  //   "none", "running", "lastshardrunning" (three of four shards passed), "gatemissing" (all four
  //   passed, and the gate behind them has not started), "manypassed" (sixteen shards), "passed"
  //   (four shards), "shardfailed" (the last shard failed, so the gate was skipped), "docs",
  //   "failed", "testsskipped", "allskipped", "docswithfast".
  type Suite = { wf: str, ev: bool, file: bool, state: str, gate: str, jobs: str }

  var phase: int
  var draft: bool
  var threads: int
  var mergeable: str
  var readable: bool
  var obsMain: str
  var obsLean: str
  var obsTests: str
  var coreJobs: str
  var prStatus: str
  var groupStatus: str

  pure def counts(x: Suite, wf: str): bool = x.wf == wf and x.ev and x.file

  pure def gateRun(state: str, gate: str): str =
    if (state == "failure" or state == "cancelled" or gate == "failure" or gate == "skipped") "failure"
    else if (state == "queued" or state == "running" or gate == "missing" or gate == "running") "running"
    else "success"

  pure def observedSuite(x: Suite, wf: str): str =
    if (counts(x, wf)) gateRun(x.state, x.gate) else "missing"

  pure def unfinished(jobs: str): bool =
    jobs == "none" or jobs == "running" or jobs == "lastshardrunning"
      or jobs == "gatemissing"

  pure def failedJobs(jobs: str): bool =
    jobs == "failed" or jobs == "testsskipped" or jobs == "allskipped" or jobs == "docswithfast"
      or jobs == "shardfailed"

  pure def ciVerdictFrom(isDraft: bool, isReadable: bool, m: str, l: str, t: str, jobs: str): str =
    if (not(isReadable)) "pending"
    else if (m == "failure" or m == "cancelled" or l == "failure" or l == "cancelled"
      or t == "failure" or t == "cancelled" or failedJobs(jobs)) "failure"
    else if (m != "success" or l != "success" or t != "success" or unfinished(jobs)) "pending"
    else if (isDraft) "pending"
    else "success"

  pure def groupVerdictFrom(
    isDraft: bool, open: int, m: str, isReadable: bool,
    mainObs: str, leanObs: str, testsObs: str, jobs: str
  ): str =
    if (open > 0 or m == "CONFLICTING") "failure"
    else ciVerdictFrom(isDraft, isReadable, mainObs, leanObs, testsObs, jobs)

  pure def prVerdict(isDraft: bool, open: int, m: str): str =
    if (open > 0 or m == "CONFLICTING") "failure"
    else if (m == "UNKNOWN" or isDraft) "pending"
    else "success"

  // Per-field scalar lookup tables across the 33 scenes so Apalache encodes one flat transition
  // instead of 33 separate transitions or duplicated nested Suite records.
  pure def draftAt(at: int): bool = at == 13 or at == 29
  pure def threadsAt(at: int): int = if (at == 9 or at == 28) 1 else 0
  pure def mergeableAt(at: int): str =
    if (at == 11) "CONFLICTING" else if (at >= 27 and at <= 31) "UNKNOWN" else "MERGEABLE"
  pure def readableAt(at: int): bool = at != 26
  pure def mainEvAt(at: int): bool = at != 24
  pure def mainFileAt(at: int): bool = at != 25
  pure def mainStateAt(at: int): str =
    if (at == 0) "queued"
    else if (at == 1 or at == 17) "running"
    else if (at == 16) "cancelled"
    else if (at == 31) "failure"
    else "success"
  pure def mainGateAt(at: int): str =
    if (at == 0 or at == 1 or at == 17) "missing"
    else if (at == 16 or at == 31) "failure"
    else "success"
  pure def mainJobsAt(at: int): str =
    if (at == 0) "none"
    else if (at == 1 or at == 17) "running"
    else if (at == 2) "lastshardrunning"
    else if (at == 3) "gatemissing"
    else if (at == 4) "manypassed"
    else if (at == 15) "docs"
    else if (at == 16 or at == 31) "failed"
    else if (at == 19) "testsskipped"
    else if (at == 20) "allskipped"
    else if (at == 21) "docswithfast"
    else if (at == 32) "shardfailed"
    else "passed"
  pure def leanStateAt(at: int): str =
    if (at == 0) "queued"
    else if (at == 1 or at == 5 or at == 30) "running"
    else "success"
  pure def leanGateAt(at: int): str =
    if (at == 0 or at == 5 or at == 6 or at == 30) "missing"
    else if (at == 1) "running"
    else if (at == 22) "skipped"
    else "success"
  pure def testsStateAt(at: int): str =
    if (at == 0) "queued"
    else if (at == 1 or at == 7) "running"
    else "success"
  pure def testsGateAt(at: int): str =
    if (at == 0) "missing"
    else if (at == 1 or at == 7) "running"
    else if (at == 23) "skipped"
    else "success"

  action applyAt(at: int): bool = all {
    phase' = at + 1,
    draft' = draftAt(at),
    threads' = threadsAt(at),
    mergeable' = mergeableAt(at),
    readable' = readableAt(at),
    obsMain' = observedSuite({
      wf: "Main PR CI", ev: mainEvAt(at), file: mainFileAt(at),
      state: mainStateAt(at), gate: mainGateAt(at), jobs: mainJobsAt(at)
    }, "Main PR CI"),
    obsLean' = observedSuite({
      wf: "Lean Verify", ev: true, file: true,
      state: leanStateAt(at), gate: leanGateAt(at), jobs: "none"
    }, "Lean Verify"),
    obsTests' = observedSuite({
      wf: "PR readiness tests", ev: true, file: true,
      state: testsStateAt(at), gate: testsGateAt(at), jobs: "none"
    }, "PR readiness tests"),
    coreJobs' = if (mainEvAt(at) and mainFileAt(at)) mainJobsAt(at) else "none",
    prStatus' = prVerdict(draftAt(at), threadsAt(at), mergeableAt(at)),
    groupStatus' = groupVerdictFrom(
      draftAt(at), threadsAt(at), mergeableAt(at), readableAt(at),
      observedSuite({
        wf: "Main PR CI", ev: mainEvAt(at), file: mainFileAt(at),
        state: mainStateAt(at), gate: mainGateAt(at), jobs: mainJobsAt(at)
      }, "Main PR CI"),
      observedSuite({
        wf: "Lean Verify", ev: true, file: true,
        state: leanStateAt(at), gate: leanGateAt(at), jobs: "none"
      }, "Lean Verify"),
      observedSuite({
        wf: "PR readiness tests", ev: true, file: true,
        state: testsStateAt(at), gate: testsGateAt(at), jobs: "none"
      }, "PR readiness tests"),
      if (mainEvAt(at) and mainFileAt(at)) mainJobsAt(at) else "none"
    ),
  }

  action go(at: int): bool = all {
    phase == at,
    applyAt(at),
  }

  action init = all {
    phase' = 0,
    draft' = false,
    threads' = 0,
    mergeable' = "MERGEABLE",
    readable' = true,
    obsMain' = "missing",
    obsLean' = "missing",
    obsTests' = "missing",
    coreJobs' = "none",
    prStatus' = "success",
    groupStatus' = "unpublished",
  }

  action enterQueue = go(0)
  action stage1Running = go(1)
  action lastShardRunning = go(2)
  action shardsGateMissing = go(3)
  action sixteenShardsPassed = go(4)
  action mainPassedLeanWaiting = go(5)
  action leanGateMissing = go(6)
  action testsWaiting = go(7)
  action allGreen = go(8)
  action reviewThreadOpens = go(9)
  action reviewThreadResolved = go(10)
  action conflictAppears = go(11)
  action conflictResolved = go(12)
  action prBecomesDraft = go(13)
  action prReadyAgain = go(14)
  action docsOnlyPasses = go(15)
  action preflightFails = go(16)
  action rerunRunning = go(17)
  action rerunPasses = go(18)
  action testsSkippedOutsideDocs = go(19)
  action allJobsSkipped = go(20)
  action docsWithFast = go(21)
  action leanGateSkipped = go(22)
  action readinessTestsSkipped = go(23)
  action pullRequestEventIgnored = go(24)
  action foreignFileIgnored = go(25)
  action unreadableGroupSuites = go(26)
  action unknownMergeablePasses = go(27)
  action unknownMergeableBlockedByThread = go(28)
  action unknownMergeableBlockedByDraft = go(29)
  action unknownMergeableWaitingOnCi = go(30)
  action unknownMergeableFailedCi = go(31)
  action lastShardFails = go(32)

  action step = all {
    phase < 33,
    applyAt(phase),
  }

  // Named-action step for quint-connect MBT replays (executes the exact same sceneAt(phase) transitions).
  action mbtStep = any {
    enterQueue, stage1Running, lastShardRunning, shardsGateMissing, sixteenShardsPassed,
    mainPassedLeanWaiting, leanGateMissing, testsWaiting, allGreen,
    reviewThreadOpens, reviewThreadResolved, conflictAppears, conflictResolved,
    prBecomesDraft, prReadyAgain, docsOnlyPasses,
    preflightFails, rerunRunning, rerunPasses,
    testsSkippedOutsideDocs, allJobsSkipped, docsWithFast,
    leanGateSkipped, readinessTestsSkipped,
    pullRequestEventIgnored, foreignFileIgnored, unreadableGroupSuites,
    unknownMergeablePasses, unknownMergeableBlockedByThread, unknownMergeableBlockedByDraft,
    unknownMergeableWaitingOnCi, unknownMergeableFailedCi, lastShardFails,
  }

  pure def isPendingPhase(p: int): bool =
    (p >= 1 and p <= 4) or (p >= 6 and p <= 8) or p == 14 or p == 18 or (p >= 25 and p <= 27) or p == 30 or p == 31

  pure def isFailurePhase(p: int): bool =
    p == 10 or p == 12 or p == 17 or (p >= 20 and p <= 24) or p == 29 or p == 32 or p == 33

  pure def isSuccessPhase(p: int): bool =
    p == 5 or p == 9 or p == 11 or p == 13 or p == 15 or p == 16 or p == 19 or p == 28

  val safe = all {
    groupStatus == "success" implies all {
      not(draft),
      threads == 0,
      mergeable != "CONFLICTING",
      readable,
      obsMain == "success",
      obsLean == "success",
      obsTests == "success",
      coreJobs == "passed" or coreJobs == "manypassed" or coreJobs == "docs",
    },
    (mergeable == "UNKNOWN" and threads == 0) implies prStatus == "pending",
    draft implies groupStatus != "success",
    (threads > 0 or mergeable == "CONFLICTING") implies groupStatus == "failure",
    not(readable) implies (groupStatus != "success" and prStatus == "success"),
    isPendingPhase(phase) implies groupStatus == "pending",
    isFailurePhase(phase) implies groupStatus == "failure",
    isSuccessPhase(phase) implies groupStatus == "success",
  }

  run walkTest = init
    .then(enterQueue)
    .then(all { assert(groupStatus == "pending"), stage1Running })
    .then(all { assert(groupStatus == "pending"), lastShardRunning })
    .then(all { assert(groupStatus == "pending"), shardsGateMissing })
    .then(all { assert(groupStatus == "pending"), sixteenShardsPassed })
    .then(all { assert(groupStatus == "success"), mainPassedLeanWaiting })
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
    .then(all { assert(safe and groupStatus == "failure" and prStatus == "pending"), lastShardFails })
    .then(all { assert(safe and groupStatus == "failure" and prStatus == "success"), init })
}
