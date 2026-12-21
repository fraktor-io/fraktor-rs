// SPDX-License-Identifier: Apache-2.0
// spec-kind: boundary
// CI Success (#1269): the one required check. This model counts Main PR CI, which runs the MBT
// replays behind Fraktor CI Gate; Lean Verify and PR readiness tests join it with the rule that tells
// a Draft-time run of theirs apart, and Quint Verify runs on main only (#1352). CI Success is success
// only when the PR is Ready, has no open review thread, every counted Main PR CI run succeeded, its
// Fraktor CI Gate succeeded, and its core jobs (check-tests, check-lints, fast-gates, check) passed or were
// skipped by a docs-only change. A run counts when it was created at or after the PR last became
// Ready or its head last changed ("fresh"), is a pull_request run from the canonical workflow file, and is not Draft-shaped.
// Every counted run counts, not only the newest, so a Draft-time run created late, after Ready, never
// masks the Ready-time run. A failed or cancelled run or core job is failure; anything unfinished or
// uncounted is pending; a Draft is never success. A published failure gives way once the head
// recovers.
module ci_success {
  // state: queued, running, success, failure or cancelled.
  // jobs (Main PR CI only): none (not created yet), running, passed, docs (skipped by a docs-only
  // change), skipped (the Draft-time shape), failed, or with every other core job passed: nocheck
  // (check has no check run yet), checkrunning (check still runs), or a missing, running,
  // cancelled or skipped Fraktor CI Gate. Passed and docs both require a successful gate.
  // file: the run came from the canonical workflow file. pr: it was started by a pull_request event.
  // late marks a Draft-time run that GitHub created after the Ready event. The decision cannot see
  // it; the scenes use it only to aim their updates at the Ready-time runs.
  type Suite = { wf: str, fresh: bool, file: bool, pr: bool, late: bool, state: str, jobs: str }

  var phase: int
  var draft: bool
  var threads: int
  var obsMain: str
  var coreJobs: str
  var countedAllSuccess: bool
  var status: str

  // A run counts when it is a fresh pull_request run from the canonical file and not Draft-shaped.
  pure def counts(x: Suite, wf: str): bool = x.wf == wf and x.fresh and x.file and x.pr and x.jobs != "skipped"
  pure def slotObserved(active: bool, x: Suite, wf: str): str =
    if (not(active) or not(counts(x, wf))) "missing"
    else if (x.state == "queued") "running"
    else x.state
  pure def unfinished(jobs: str): bool =
    jobs == "none" or jobs == "running" or jobs == "nocheck"
      or jobs == "checkrunning" or jobs == "nogate" or jobs == "gaterunning"
  pure def failed(jobs: str): bool =
    jobs == "failed" or jobs == "gatecancelled" or jobs == "gateskipped"
      or jobs == "fastskipped" or jobs == "mixedtrio" or jobs == "docswithfast"
  pure def jobRank(jobs: str): int =
    if (jobs == "none") 0 else if (failed(jobs)) 3 else if (unfinished(jobs)) 2 else 1
  pure def slotCore(active: bool, x: Suite): str =
    if (active and counts(x, "Main PR CI")) x.jobs else "none"
  pure def ciFrom(isDraft: bool, runs: str, jobs: str): str =
    if (runs == "failure" or runs == "cancelled" or failed(jobs)) "failure"
    else if (runs != "success" or unfinished(jobs)) "pending"
    else if (isDraft) "pending"
    else "success"
  pure def readinessFrom(isDraft: bool, open: int, runs: str, jobs: str): str =
    if (open > 0) "failure" else ciFrom(isDraft, runs, jobs)

  // Flat per-slot scene tables across all 54 phases so Apalache encodes one compact transition
  // instead of 54 separate transitions carrying nested Suite lists.
  pure def draftAt(at: int): bool =
    at == 0 or at == 1 or at == 13 or at == 16 or at == 22 or at == 23 or (at >= 40 and at <= 45)
  pure def threadsAt(at: int): int = if (at == 44) 1 else 0

  pure def s0FreshAt(at: int): bool =
    not((at >= 2 and at <= 8) or (at >= 14 and at <= 22) or (at >= 24 and at <= 27) or at == 31 or (at >= 46 and at <= 50))
  pure def s0FileAt(at: int): bool = not(at == 29 or at == 30 or at == 31)
  pure def s0PrAt(at: int): bool = at != 28
  pure def s0StateAt(at: int): str =
    if (at == 0 or at == 9 or at == 11 or (at >= 13 and at <= 22) or at == 40) "queued"
    else if (at == 41) "cancelled"
    else if (at == 42) "running"
    else "success"
  pure def s0JobsAt(at: int): str =
    if (at == 0 or at == 9 or at == 11 or (at >= 13 and at <= 22) or at == 40) "none"
    else if ((at >= 1 and at <= 8) or (at >= 23 and at <= 27) or (at >= 43 and at <= 50)) "skipped"
    else if (at == 12) "docs"
    else if (at == 35) "nocheck"
    else if (at == 36) "checkrunning"
    else if (at == 41) "failed"
    else if (at == 42) "running"
    else if (at == 51) "fastskipped"
    else if (at == 52) "mixedtrio"
    else if (at == 53) "docswithfast"
    else "passed"

  pure def s1ActiveAt(at: int): bool =
    (at >= 3 and at <= 8) or (at >= 15 and at <= 22) or (at >= 24 and at <= 27)
      or at == 30 or at == 31 or at == 33 or at == 34 or at == 38 or at == 39 or (at >= 46 and at <= 50)
  pure def s1FreshAt(at: int): bool = not((at >= 17 and at <= 22) or at == 31)
  pure def s1LateAt(at: int): bool = at >= 24 and at <= 27
  pure def s1StateAt(at: int): str =
    if (at == 3) "queued"
    else if (at == 4 or at == 6 or at == 38 or at == 39) "running"
    else if (at == 7 or at == 33 or at == 34) "failure"
    else "success"
  pure def s1JobsAt(at: int): str =
    if (at == 3) "none"
    else if (at == 4 or at == 6 or at == 38) "running"
    else if (at == 7 or at == 33 or at == 34 or at == 39) "failed"
    else if (at >= 24 and at <= 27) "skipped"
    else if (at == 46) "nogate"
    else if (at == 47) "gaterunning"
    else if (at == 48) "gatecancelled"
    else if (at == 49) "gateskipped"
    else "passed"

  pure def s2ActiveAt(at: int): bool =
    (at >= 18 and at <= 22) or (at >= 25 and at <= 27) or at == 34
  pure def s2StateAt(at: int): str =
    if (at == 18 or at == 19) "queued"
    else if (at == 20) "failure"
    else if (at == 26) "cancelled"
    else "success"
  pure def s2JobsAt(at: int): str =
    if (at == 18 or at == 19) "none"
    else if (at == 20 or at == 26) "failed"
    else "passed"

  pure def s3ActiveAt(at: int): bool = at >= 19 and at <= 22

  pure def suite0At(at: int): Suite = {
    wf: "Main PR CI", fresh: s0FreshAt(at), file: s0FileAt(at), pr: s0PrAt(at),
    late: false, state: s0StateAt(at), jobs: s0JobsAt(at)
  }
  pure def suite1At(at: int): Suite = {
    wf: "Main PR CI", fresh: s1FreshAt(at), file: true, pr: true,
    late: s1LateAt(at), state: s1StateAt(at), jobs: s1JobsAt(at)
  }
  pure def suite2At(at: int): Suite = {
    wf: "Main PR CI", fresh: true, file: true, pr: true,
    late: false, state: s2StateAt(at), jobs: s2JobsAt(at)
  }
  pure val lateDraftSuite: Suite = {
    wf: "Main PR CI", fresh: true, file: true, pr: true,
    late: true, state: "success", jobs: "skipped"
  }

  pure def normState(state: str): str = if (state == "queued") "running" else state

  // Across all 54 scenes, whenever multiple suites are counted simultaneously (phases 34, 35, 39, 40),
  // slot 1 holds the worst counted run/job; otherwise at most one slot is counted.
  // Verified 1:1 against full 4-slot rank aggregation in `fullScanAgreementTest`.
  pure def obsAt(at: int): str =
    if (s1ActiveAt(at) and counts(suite1At(at), "Main PR CI")) normState(s1StateAt(at))
    else if (s2ActiveAt(at) and counts(suite2At(at), "Main PR CI")) normState(s2StateAt(at))
    else if (counts(suite0At(at), "Main PR CI")) normState(s0StateAt(at))
    else if (s3ActiveAt(at) and counts(lateDraftSuite, "Main PR CI")) normState(lateDraftSuite.state)
    else "missing"

  pure def coreAt(at: int): str =
    if (s1ActiveAt(at) and counts(suite1At(at), "Main PR CI")) s1JobsAt(at)
    else if (s2ActiveAt(at) and counts(suite2At(at), "Main PR CI")) s2JobsAt(at)
    else if (counts(suite0At(at), "Main PR CI")) s0JobsAt(at)
    else if (s3ActiveAt(at) and counts(lateDraftSuite, "Main PR CI")) lateDraftSuite.jobs
    else "none"

  pure def fullObsAt(at: int): str = {
    val a = slotObserved(true, suite0At(at), "Main PR CI")
    val b = slotObserved(s1ActiveAt(at), suite1At(at), "Main PR CI")
    val c = slotObserved(s2ActiveAt(at), suite2At(at), "Main PR CI")
    val d = slotObserved(s3ActiveAt(at), lateDraftSuite, "Main PR CI")
    if (a == "failure" or b == "failure" or c == "failure" or d == "failure") "failure"
    else if (a == "cancelled" or b == "cancelled" or c == "cancelled" or d == "cancelled") "cancelled"
    else if (a == "running" or b == "running" or c == "running" or d == "running") "running"
    else if (a == "success" or b == "success" or c == "success" or d == "success") "success"
    else "missing"
  }

  pure def fullCoreAt(at: int): str = {
    val a = slotCore(true, suite0At(at))
    val b = slotCore(s1ActiveAt(at), suite1At(at))
    val c = slotCore(s2ActiveAt(at), suite2At(at))
    val d = slotCore(s3ActiveAt(at), lateDraftSuite)
    val ra = jobRank(a)
    val rb = jobRank(b)
    val rc = jobRank(c)
    val rd = jobRank(d)
    if (ra >= rb and ra >= rc and ra >= rd) a
    else if (rb >= rc and rb >= rd) b
    else if (rc >= rd) c
    else d
  }

  run fullScanAgreementTest =
    init.expect(0.to(53).forall(at => obsAt(at) == fullObsAt(at) and coreAt(at) == fullCoreAt(at)))

  pure def allCountedAt(at: int): bool = and {
    not(counts(suite0At(at), "Main PR CI")) or s0StateAt(at) == "success",
    s1ActiveAt(at) implies (not(counts(suite1At(at), "Main PR CI")) or s1StateAt(at) == "success"),
    s2ActiveAt(at) implies (not(counts(suite2At(at), "Main PR CI")) or s2StateAt(at) == "success"),
    s3ActiveAt(at) implies (not(counts(lateDraftSuite, "Main PR CI")) or lateDraftSuite.state == "success"),
  }

  action applyAt(at: int): bool = all {
    phase' = at + 1,
    draft' = draftAt(at),
    threads' = threadsAt(at),
    obsMain' = obsAt(at),
    coreJobs' = coreAt(at),
    countedAllSuccess' = allCountedAt(at),
    status' = readinessFrom(draftAt(at), threadsAt(at), obsAt(at), coreAt(at)),
  }

  action go(at: int): bool = all {
    phase == at,
    applyAt(at),
  }

  action init = all {
    phase' = 0,
    draft' = true,
    threads' = 0,
    obsMain' = "missing",
    coreJobs' = "none",
    countedAllSuccess' = true,
    status' = "pending",
  }

  action openDraft = go(0)
  action draftRunPasses = go(1)
  // Ready: only Draft-time runs exist on the head (negative control a).
  action promote = go(2)
  // The Ready-time runs are queued and their jobs do not exist yet (negative control b).
  action readyQueued = go(3)
  action readyRunning = go(4)
  action mainPasses = go(5)
  action rerunMain = go(6)
  action rerunFails = go(7)
  action rerunPasses = go(8)
  // A push puts the PR on a new head, which carries none of the previous head's runs.
  action push = go(9)
  action pushPasses = go(10)
  action pushDocs = go(11)
  action docsPass = go(12)
  // A Draft head: its runs never make CI Success pass.
  action pushDraft = go(13)
  action readyAgain = go(14)
  action readyRunsPass = go(15)
  action convertedToDraft = go(16)
  // Draft-time runs that GitHub created after the Ready event, newer than the Ready-time runs.
  action readyOnceMore = go(17)
  action readyRunsQueued = go(18)
  action lateDraftRuns = go(19)
  action readyMainFails = go(20)
  action readyMainRerunPasses = go(21)
  // Right after Ready, the only fresh Main PR CI run is a late Draft-time one.
  action toDraft = go(22)
  action pushDraftPasses = go(23)
  action readyLateMainOnly = go(24)
  action readyMainArrives = go(25)
  // Older rules: a cancelled run fails, only pull_request runs count, only the canonical file
  // counts, and a force-push makes the head's older runs stale.
  action mainCancelled = go(26)
  action mainRerunPasses = go(27)
  action pushDispatchMain = go(28)
  action pushForeignFileMain = go(29)
  action mainArrives = go(30)
  action forcePushBack = go(31)
  // Every counted run counts: a newer green run of the PR, as after a reopen, does not clear an
  // older failing one, which needs its own rerun.
  action pushOwnRuns = go(32)
  action mainFailsAgain = go(33)
  action mainReopened = go(34)
  // A Main PR CI run that GitHub reports finished while its check job has no check run yet, then
  // while that job still runs: the head waits for it.
  action pushCheckMissing = go(35)
  action checkRuns = go(36)
  action checkPasses = go(37)
  // A second Main PR CI run of the same head, as after a reopen: a core job that fails while the
  // run still goes fails the head at once, even next to a green run.
  action mainRunAgain = go(38)
  action mainJobFailsEarly = go(39)

  // Recovery: a Draft head whose Draft-time run is cancelled, then rerun, and a review thread that
  // opens and is resolved. A published failure gives way once the head recovers.
  action pushDraftAgain = go(40)
  action draftRunCancelled = go(41)
  action draftRerun = go(42)
  action draftRerunPasses = go(43)
  action threadOpens = go(44)
  action threadResolved = go(45)

  // Keep the green Draft suite on the same head. The Ready suite reports success throughout.
  action gateAbsent = go(46)
  action gateInProgress = go(47)
  action gateCancelled = go(48)
  action gateSkipped = go(49)
  action gatePassed = go(50)
  // Core job shapes outside Passed, DocsOnly and Draft fail CI Success (#1818):
  // (a) trio passed with fast-gates skipped, (b) mixed trio, (c) docs-check passed with fast-gates passed.
  action fastSkipped = go(51)
  action mixedTrio = go(52)
  action docsWithFast = go(53)

  // Single-transition step for Apalache so it verifies all 54 scenes without 54x54 disabled-transition checks.
  action step = all {
    phase < 54,
    applyAt(phase),
  }

  // Named-action step for quint-connect MBT replays (executes the exact same applyAt(phase) transitions).
  action mbtStep = any {
    openDraft, draftRunPasses, promote, readyQueued, readyRunning, mainPasses, rerunMain, rerunFails,
    rerunPasses, push, pushPasses, pushDocs, docsPass, pushDraft, readyAgain, readyRunsPass,
    convertedToDraft, readyOnceMore, readyRunsQueued, lateDraftRuns, readyMainFails,
    readyMainRerunPasses, toDraft, pushDraftPasses, readyLateMainOnly, readyMainArrives, mainCancelled,
    mainRerunPasses, pushDispatchMain, pushForeignFileMain, mainArrives, forcePushBack, pushOwnRuns,
    mainFailsAgain, mainReopened, pushCheckMissing, checkRuns, checkPasses, mainRunAgain,
    mainJobFailsEarly,
    pushDraftAgain, draftRunCancelled, draftRerun, draftRerunPasses, threadOpens, threadResolved,
    gateAbsent, gateInProgress, gateCancelled, gateSkipped, gatePassed,
    fastSkipped, mixedTrio, docsWithFast
  }

  pure def isPendingPhase(p: int): bool =
    (p >= 1 and p <= 5) or p == 7 or p == 10 or p == 12 or p == 14 or p == 15
      or (p >= 17 and p <= 20) or (p >= 23 and p <= 25) or p == 29 or p == 30 or p == 32
      or p == 36 or p == 37 or p == 39 or p == 41 or p == 43 or p == 44 or (p >= 46 and p <= 48)

  pure def isFailurePhase(p: int): bool =
    p == 8 or p == 21 or p == 27 or p == 34 or p == 35 or p == 40 or p == 42
      or p == 45 or p == 49 or p == 50 or (p >= 52 and p <= 54)

  pure def isSuccessPhase(p: int): bool =
    p == 6 or p == 9 or p == 11 or p == 13 or p == 16 or p == 22 or p == 26
      or p == 28 or p == 31 or p == 33 or p == 38 or p == 51

  val safe = all {
    status == "success" implies all {
      not(draft), threads == 0, obsMain == "success",
      coreJobs == "passed" or coreJobs == "docs"
    },
    // No counted run failed: a late or foreign green run never hides one.
    status == "success" implies countedAllSuccess,
    draft implies status != "success",
    // A head whose blockers are cleared is never stuck at failure.
    (threads == 0 and ciFrom(draft, obsMain, coreJobs) != "failure") implies status != "failure",
    isPendingPhase(phase) implies status == "pending",
    isFailurePhase(phase) implies status == "failure",
    isSuccessPhase(phase) implies status == "success"
  }

  run walkTest = init.then(openDraft)
    .then(all { assert(status == "pending"), draftRunPasses })
    .then(all { assert(status == "pending"), promote })
    .then(all { assert(status == "pending"), readyQueued })
    .then(all { assert(status == "pending"), readyRunning })
    .then(all { assert(status == "pending"), mainPasses })
    .then(all { assert(status == "success"), rerunMain })
    .then(all { assert(status == "pending"), rerunFails })
    .then(all { assert(status == "failure"), rerunPasses })
    .then(all { assert(status == "success"), push })
    .then(all { assert(status == "pending"), pushPasses })
    .then(all { assert(status == "success"), pushDocs })
    .then(all { assert(status == "pending"), docsPass })
    .then(all { assert(status == "success"), pushDraft })
    .then(all { assert(status == "pending"), readyAgain })
    .then(all { assert(status == "pending"), readyRunsPass })
    .then(all { assert(status == "success"), convertedToDraft })
    .then(all { assert(status == "pending"), readyOnceMore })
    .then(all { assert(status == "pending"), readyRunsQueued })
    .then(all { assert(status == "pending"), lateDraftRuns })
    .then(all { assert(status == "pending"), readyMainFails })
    .then(all { assert(status == "failure"), readyMainRerunPasses })
    .then(all { assert(status == "success"), toDraft })
    .then(all { assert(status == "pending"), pushDraftPasses })
    .then(all { assert(status == "pending"), readyLateMainOnly })
    .then(all { assert(status == "pending"), readyMainArrives })
    .then(all { assert(status == "success"), mainCancelled })
    .then(all { assert(status == "failure"), mainRerunPasses })
    .then(all { assert(status == "success"), pushDispatchMain })
    .then(all { assert(status == "pending"), pushForeignFileMain })
    .then(all { assert(status == "pending"), mainArrives })
    .then(all { assert(status == "success"), forcePushBack })
    .then(all { assert(status == "pending"), pushOwnRuns })
    .then(all { assert(status == "success"), mainFailsAgain })
    .then(all { assert(status == "failure"), mainReopened })
    .then(all { assert(status == "failure"), pushCheckMissing })
    .then(all { assert(status == "pending"), checkRuns })
    .then(all { assert(status == "pending"), checkPasses })
    .then(all { assert(status == "success"), mainRunAgain })
    .then(all { assert(status == "pending"), mainJobFailsEarly })
    .then(all { assert(status == "failure"), pushDraftAgain })
    .then(all { assert(status == "pending"), draftRunCancelled })
    .then(all { assert(status == "failure"), draftRerun })
    .then(all { assert(status == "pending"), draftRerunPasses })
    .then(all { assert(status == "pending"), threadOpens })
    .then(all { assert(status == "failure"), threadResolved })
    .then(all { assert(status == "pending"), gateAbsent })
    .then(all { assert(status == "pending"), gateInProgress })
    .then(all { assert(status == "pending"), gateCancelled })
    .then(all { assert(status == "failure"), gateSkipped })
    .then(all { assert(status == "failure"), gatePassed })
    .then(all { assert(status == "success"), fastSkipped })
    .then(all { assert(status == "failure"), mixedTrio })
    .then(all { assert(status == "failure"), docsWithFast })
    .then(all { assert(safe and status == "failure"), init })
}
