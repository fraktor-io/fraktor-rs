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
  var suites: List[Suite]
  var status: str

  // A run counts when it is a fresh pull_request run from the canonical file and not Draft-shaped.
  pure def counts(x: Suite, wf: str): bool = x.wf == wf and x.fresh and x.file and x.pr and x.jobs != "skipped"
  pure def rank(state: str): int =
    if (state == "failure" or state == "cancelled") 3
    else if (state == "queued" or state == "running") 2
    else if (state == "success") 1
    else 0
  // The worst counted run of `wf`, or "missing" when none counts.
  pure def observed(s: List[Suite], wf: str): str =
    s.foldl("missing", (acc, x) =>
      if (counts(x, wf) and rank(x.state) > rank(acc)) (if (x.state == "queued") "running" else x.state) else acc)
  pure def unfinished(jobs: str): bool = Set("none", "running", "nocheck", "checkrunning", "nogate", "gaterunning").contains(jobs)
  pure def failed(jobs: str): bool =
    Set("failed", "gatecancelled", "gateskipped", "fastskipped", "mixedtrio", "docswithfast").contains(jobs)
  pure def jobRank(jobs: str): int =
    if (failed(jobs)) 3 else if (unfinished(jobs)) 2 else 1
  pure def core(s: List[Suite]): str =
    s.foldl("none", (acc, x) =>
      if (counts(x, "Main PR CI") and (acc == "none" or jobRank(x.jobs) > jobRank(acc))) x.jobs else acc)
  pure def ci(isDraft: bool, s: List[Suite]): str = {
    val runs = observed(s, "Main PR CI")
    val jobs = core(s)
    if (runs == "failure" or runs == "cancelled" or failed(jobs)) "failure"
    else if (runs != "success" or unfinished(jobs)) "pending"
    else if (isDraft) "pending"
    else "success"
  }
  pure def readiness(isDraft: bool, open: int, s: List[Suite]): str =
    if (open > 0) "failure" else ci(isDraft, s)

  pure def WORKFLOWS = ["Main PR CI"]
  // A run of this PR. A late one is a Draft-time run that GitHub created after the Ready event.
  pure def ran(wf: str, file: bool, pr: bool, late: bool, state: str, jobs: str): Suite =
    { wf: wf, fresh: true, file: file, pr: pr, late: late, state: state,
      jobs: if (wf == "Main PR CI") jobs else "none" }
  pure def suite(wf: str, late: bool, state: str, jobs: str): Suite = ran(wf, true, true, late, state, jobs)
  pure def created(state: str, jobs: str): List[Suite] =
    WORKFLOWS.foldl([], (acc, wf) => acc.append(suite(wf, false, state, jobs)))
  // The newest run of `wf` this PR started from its own files, not a late Draft-time one.
  pure def target(s: List[Suite], wf: str): int =
    s.foldl({ at: 0, last: -1 }, (acc, x) =>
      { at: acc.at + 1, last: if (x.wf == wf and x.file and x.pr and not(x.late)) acc.at else acc.last }).last
  pure def update(s: List[Suite], wf: str, state: str, jobs: str): List[Suite] = {
    val i = target(s, wf)
    if (i < 0) s else s.replaceAt(i, { ...s[i], state: state, jobs: if (wf == "Main PR CI") jobs else "none" })
  }
  pure def updateAll(s: List[Suite], state: str, jobs: str): List[Suite] =
    WORKFLOWS.foldl(s, (acc, wf) => update(acc, wf, state, jobs))
  // The PR becomes Ready: every run on the head is now older than that moment.
  pure def stale(s: List[Suite]): List[Suite] = s.foldl([], (acc, x) => acc.append({ ...x, fresh: false }))

  action go(at: int, d: bool, open: int, after: List[Suite]): bool = all {
    phase == at, phase' = at + 1, draft' = d, threads' = open, suites' = after,
    status' = readiness(d, open, after)
  }
  action move(at: int, d: bool, after: List[Suite]): bool = go(at, d, threads, after)
  action init = all { phase' = 0, draft' = true, threads' = 0, suites' = [], status' = "pending" }

  action openDraft = move(0, true, created("queued", "none"))
  action draftRunPasses = move(1, true, updateAll(suites, "success", "skipped"))
  // Ready: only Draft-time runs exist on the head (negative control a).
  action promote = move(2, false, stale(suites))
  // The Ready-time runs are queued and their jobs do not exist yet (negative control b).
  action readyQueued = move(3, false, suites.concat(created("queued", "none")))
  action readyRunning = move(4, false, updateAll(suites, "running", "running"))
  action mainPasses = move(5, false, update(suites, "Main PR CI", "success", "passed"))
  action rerunMain = move(6, false, update(suites, "Main PR CI", "running", "running"))
  action rerunFails = move(7, false, update(suites, "Main PR CI", "failure", "failed"))
  action rerunPasses = move(8, false, update(suites, "Main PR CI", "success", "passed"))
  // A push puts the PR on a new head, which carries none of the previous head's runs.
  action push = move(9, false, created("queued", "none"))
  action pushPasses = move(10, false, updateAll(suites, "success", "passed"))
  action pushDocs = move(11, false, created("queued", "none"))
  action docsPass = move(12, false, updateAll(suites, "success", "docs"))
  // A Draft head: its runs never make CI Success pass.
  action pushDraft = move(13, true, created("queued", "none"))
  action readyAgain = move(14, false, stale(suites))
  action readyRunsPass = move(15, false, suites.concat(created("success", "passed")))
  action convertedToDraft = move(16, true, suites)
  // Draft-time runs that GitHub created after the Ready event, newer than the Ready-time runs.
  action readyOnceMore = move(17, false, stale(suites))
  action readyRunsQueued = move(18, false, suites.concat(created("queued", "none")))
  action lateDraftRuns = move(19, false, suites.append(suite("Main PR CI", true, "success", "skipped")))
  action readyMainFails = move(20, false, update(suites, "Main PR CI", "failure", "failed"))
  action readyMainRerunPasses = move(21, false, update(suites, "Main PR CI", "success", "passed"))
  // Right after Ready, the only fresh Main PR CI run is a late Draft-time one.
  action toDraft = move(22, true, suites)
  action pushDraftPasses = move(23, true, created("success", "skipped"))
  action readyLateMainOnly = move(24, false, stale(suites).append(suite("Main PR CI", true, "success", "skipped")))
  action readyMainArrives = move(25, false, suites.append(suite("Main PR CI", false, "success", "passed")))
  // Older rules: a cancelled run fails, only pull_request runs count, only the canonical file
  // counts, and a force-push makes the head's older runs stale.
  action mainCancelled = move(26, false, update(suites, "Main PR CI", "cancelled", "failed"))
  action mainRerunPasses = move(27, false, update(suites, "Main PR CI", "success", "passed"))
  action pushDispatchMain = move(28, false, [ran("Main PR CI", true, false, false, "success", "passed")])
  action pushForeignFileMain = move(29, false, [ran("Main PR CI", false, true, false, "success", "passed")])
  action mainArrives = move(30, false, suites.append(suite("Main PR CI", false, "success", "passed")))
  action forcePushBack = move(31, false, stale(suites))
  // Every counted run counts: a newer green run of the PR, as after a reopen, does not clear an
  // older failing one, which needs its own rerun.
  action pushOwnRuns = move(32, false, created("success", "passed"))
  action mainFailsAgain = move(33, false, suites.append(suite("Main PR CI", false, "failure", "failed")))
  action mainReopened = move(34, false, suites.append(suite("Main PR CI", false, "success", "passed")))
  // A Main PR CI run that GitHub reports finished while its check job has no check run yet, then
  // while that job still runs: the head waits for it.
  action pushCheckMissing = move(35, false, created("success", "nocheck"))
  action checkRuns = move(36, false, update(suites, "Main PR CI", "success", "checkrunning"))
  action checkPasses = move(37, false, update(suites, "Main PR CI", "success", "passed"))
  // A second Main PR CI run of the same head, as after a reopen: a core job that fails while the
  // run still goes fails the head at once, even next to a green run.
  action mainRunAgain = move(38, false, suites.append(suite("Main PR CI", false, "running", "running")))
  action mainJobFailsEarly = move(39, false, update(suites, "Main PR CI", "running", "failed"))

  // Recovery: a Draft head whose Draft-time run is cancelled, then rerun, and a review thread that
  // opens and is resolved. A published failure gives way once the head recovers.
  action pushDraftAgain = move(40, true, created("queued", "none"))
  action draftRunCancelled = move(41, true,
    update(updateAll(suites, "success", "skipped"), "Main PR CI", "cancelled", "failed"))
  action draftRerun = move(42, true, update(suites, "Main PR CI", "running", "running"))
  action draftRerunPasses = move(43, true, update(suites, "Main PR CI", "success", "skipped"))
  action threadOpens = go(44, true, 1, suites)
  action threadResolved = go(45, true, 0, suites)

  // Keep the green Draft suite on the same head. The Ready suite reports success throughout.
  action gateAbsent = move(46, false, stale(suites).concat(created("success", "nogate")))
  action gateInProgress = move(47, false, updateAll(suites, "success", "gaterunning"))
  action gateCancelled = move(48, false, updateAll(suites, "success", "gatecancelled"))
  action gateSkipped = move(49, false, updateAll(suites, "success", "gateskipped"))
  action gatePassed = move(50, false, updateAll(suites, "success", "passed"))
  // Core job shapes outside Passed, DocsOnly and Draft fail CI Success (#1818):
  // (a) trio passed with fast-gates skipped, (b) mixed trio, (c) docs-check passed with fast-gates passed.
  action fastSkipped = move(51, false, created("success", "fastskipped"))
  action mixedTrio = move(52, false, created("success", "mixedtrio"))
  action docsWithFast = move(53, false, created("success", "docswithfast"))

  action step = any {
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

  val safe = all {
    status == "success" implies all {
      not(draft), threads == 0, observed(suites, "Main PR CI") == "success", core(suites).in(Set("passed", "docs"))
    },
    // No counted run failed: a late or foreign green run never hides one.
    status == "success" implies WORKFLOWS.foldl(true, (good, wf) =>
      good and suites.foldl(true, (each, x) => each and (not(counts(x, wf)) or x.state == "success"))),
    draft implies status != "success",
    // A head whose blockers are cleared is never stuck at failure.
    (threads == 0 and ci(draft, suites) != "failure") implies status != "failure",
    phase.in(Set(1, 2, 3, 4, 5, 7, 10, 12, 14, 15, 17, 18, 19, 20, 23, 24, 25, 29, 30, 32, 36, 37, 39, 41, 43, 44, 46, 47, 48)) implies status == "pending",
    phase.in(Set(8, 21, 27, 34, 35, 40, 42, 45, 49, 50, 52, 53, 54)) implies status == "failure",
    phase.in(Set(6, 9, 11, 13, 16, 22, 26, 28, 31, 33, 38, 51)) implies status == "success"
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
