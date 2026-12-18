// SPDX-License-Identifier: Apache-2.0
// CI Success (#1269): the one required check. It is success only when the PR is Ready, has no open
// review thread, and every counted Main PR CI, Lean Verify and PR readiness tests run succeeded, with
// the Main PR CI core jobs (check-tests, check-lints, fast-gates, check) passed or skipped by a
// docs-only change. Quint Verify runs on main only (#1352); the MBT replays run in Main PR CI. A run
// counts when it was created at or after the PR last became Ready or its head last changed
// ("fresh"), is a pull_request run from the canonical workflow file, and is not a Draft-shaped Main
// PR CI run. Every counted run counts, not only the newest, so a Draft-time run created late, after
// Ready, never masks the Ready-time run. A failed or cancelled run or core job is failure; anything
// unfinished or uncounted is pending; a Draft is never success.
module ci_success {
  // state: queued, running, success, failure or cancelled.
  // jobs (Main PR CI only): none (not created yet), running, passed, docs (skipped by a docs-only
  // change), skipped (the Draft-time shape), failed, or with every other core job passed: nocheck
  // (check has no check run yet) and checkrunning (check still runs).
  // file: the run came from the canonical workflow file. pr: it was started by a pull_request event.
  // late marks a Draft-time run that GitHub created after the Ready event. The decision cannot see
  // it; the scenes use it only to aim their updates at the Ready-time runs.
  type Suite = { wf: str, fresh: bool, file: bool, pr: bool, late: bool, state: str, jobs: str }
  var phase: int
  var draft: bool
  var threads: int
  var suites: List[Suite]
  var status: str

  // A run counts when it is a fresh pull_request run from the canonical file, and a Main PR CI run
  // also when it is not Draft-shaped.
  pure def counted(s: List[Suite], wf: str): List[Suite] =
    s.select(x => x.wf == wf and x.fresh and x.file and x.pr and (wf != "Main PR CI" or x.jobs != "skipped"))
  pure def rank(state: str): int =
    if (state == "failure" or state == "cancelled") 3
    else if (state == "queued" or state == "running") 2
    else if (state == "success") 1
    else 0
  // The worst counted run of `wf`, or "missing" when none counts.
  pure def observed(s: List[Suite], wf: str): str =
    counted(s, wf).foldl("missing", (acc, x) =>
      if (rank(x.state) > rank(acc)) (if (x.state == "queued") "running" else x.state) else acc)
  pure def unfinished(jobs: str): bool = Set("none", "running", "nocheck", "checkrunning").contains(jobs)
  pure def jobRank(jobs: str): int =
    if (jobs == "failed") 3 else if (unfinished(jobs)) 2 else 1
  pure def core(s: List[Suite]): str =
    counted(s, "Main PR CI").foldl("none", (acc, x) =>
      if (acc == "none" or jobRank(x.jobs) > jobRank(acc)) x.jobs else acc)
  pure def ci(isDraft: bool, s: List[Suite]): str = {
    val runs = Set(observed(s, "Main PR CI"), observed(s, "Lean Verify"), observed(s, "PR readiness tests"))
    val jobs = core(s)
    if (runs.contains("failure") or runs.contains("cancelled") or jobs == "failed") "failure"
    else if (runs != Set("success") or unfinished(jobs)) "pending"
    else if (isDraft) "pending"
    else "success"
  }
  pure def readiness(isDraft: bool, open: int, s: List[Suite]): str =
    if (open > 0) "failure" else ci(isDraft, s)

  pure def WORKFLOWS = ["Main PR CI", "Lean Verify", "PR readiness tests"]
  // A run of this PR. A late one is a Draft-time run that GitHub created after the Ready event.
  pure def ran(wf: str, file: bool, pr: bool, late: bool, state: str, jobs: str): Suite =
    { wf: wf, fresh: true, file: file, pr: pr, late: late, state: state,
      jobs: if (wf == "Main PR CI") jobs else "none" }
  pure def suite(wf: str, late: bool, state: str, jobs: str): Suite = ran(wf, true, true, late, state, jobs)
  pure def created(state: str, jobs: str): List[Suite] =
    WORKFLOWS.foldl([], (acc, wf) => acc.append(suite(wf, false, state, jobs)))
  // The newest run of `wf` this PR started from its own files, not a late Draft-time one.
  pure def target(s: List[Suite], wf: str): int =
    s.indices().fold(-1, (acc, i) =>
      if (s[i].wf == wf and s[i].file and s[i].pr and not(s[i].late) and i > acc) i else acc)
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
  action leanLags = move(5, false, update(
    update(suites, "Main PR CI", "success", "passed"),
    "PR readiness tests", "success", "none"))
  action leanPasses = move(6, false, update(suites, "Lean Verify", "success", "none"))
  action rerunMain = move(7, false, update(suites, "Main PR CI", "running", "running"))
  action rerunFails = move(8, false, update(suites, "Main PR CI", "failure", "failed"))
  action rerunPasses = move(9, false, update(suites, "Main PR CI", "success", "passed"))
  // A push puts the PR on a new head, which carries none of the previous head's runs.
  action push = move(10, false, created("queued", "none"))
  action pushPasses = move(11, false, updateAll(suites, "success", "passed"))
  action pushDocs = move(12, false, created("queued", "none"))
  action docsPass = move(13, false, updateAll(suites, "success", "docs"))
  // A Draft head: its runs never make CI Success pass.
  action pushDraft = move(14, true, created("queued", "none"))
  action readyAgain = move(15, false, stale(suites))
  action readyRunsPass = move(16, false, suites.concat(created("success", "passed")))
  action convertedToDraft = move(17, true, suites)
  // Draft-time runs that GitHub created after the Ready event, newer than the Ready-time runs.
  action readyOnceMore = move(18, false, stale(suites))
  action readyRunsQueued = move(19, false, suites.concat(created("queued", "none")))
  action lateDraftRuns = move(20, false, suites
    .append(suite("Main PR CI", true, "success", "skipped"))
    .append(suite("Lean Verify", true, "success", "none"))
    .append(suite("PR readiness tests", true, "success", "none")))
  action readyLeanFails = move(21, false, update(
    update(update(suites, "Main PR CI", "success", "passed"),
      "PR readiness tests", "success", "none"),
    "Lean Verify", "failure", "none"))
  action readyLeanRerunPasses = move(22, false, update(suites, "Lean Verify", "success", "none"))
  // The PR readiness tests run gates too.
  action testsFail = move(23, false, update(suites, "PR readiness tests", "failure", "none"))
  action testsRerunPasses = move(24, false, update(suites, "PR readiness tests", "success", "none"))
  // Right after Ready, the only fresh Main PR CI run is a late Draft-time one.
  action toDraft = move(25, true, suites)
  action pushDraftPasses = move(26, true, created("success", "skipped"))
  action readyLateMainOnly = move(27, false, stale(suites)
    .append(suite("Main PR CI", true, "success", "skipped"))
    .append(suite("Lean Verify", false, "success", "none"))
    .append(suite("PR readiness tests", false, "success", "none")))
  action readyMainArrives = move(28, false, suites.append(suite("Main PR CI", false, "success", "passed")))
  // Older rules: a cancelled run fails, only pull_request runs count, only the canonical file
  // counts, and a force-push makes the head's older runs stale.
  action leanCancelled = move(29, false, update(suites, "Lean Verify", "cancelled", "none"))
  action leanRerunPasses = move(30, false, update(suites, "Lean Verify", "success", "none"))
  action pushDispatchLean = move(31, false, [
    suite("Main PR CI", false, "success", "passed"),
    suite("PR readiness tests", false, "success", "none"),
    ran("Lean Verify", true, false, false, "success", "none")])
  action pushForeignFileTests = move(32, false, [
    suite("Main PR CI", false, "success", "passed"),
    suite("Lean Verify", false, "success", "none"),
    ran("PR readiness tests", false, true, false, "success", "none")])
  action testsArrives = move(33, false, suites.append(suite("PR readiness tests", false, "success", "none")))
  action forcePushBack = move(34, false, stale(suites))
  // Every counted run counts: a newer green run of the PR, as after a reopen, does not clear an
  // older failing one, which needs its own rerun.
  action pushOwnRuns = move(35, false, created("success", "passed"))
  action leanFailsAgain = move(36, false, suites.append(suite("Lean Verify", false, "failure", "none")))
  action leanReopened = move(37, false, suites.append(suite("Lean Verify", false, "success", "none")))
  // A Main PR CI run that GitHub reports finished while its check job has no check run yet, then
  // while that job still runs: the head waits for it.
  action pushCheckMissing = move(38, false, created("success", "nocheck"))
  action checkRuns = move(39, false, update(suites, "Main PR CI", "success", "checkrunning"))
  action checkPasses = move(40, false, update(suites, "Main PR CI", "success", "passed"))
  // A second Main PR CI run of the same head, as after a reopen: a core job that fails while the
  // run still goes fails the head at once, even next to a green run.
  action mainRunAgain = move(41, false, suites.append(suite("Main PR CI", false, "running", "running")))
  action mainJobFailsEarly = move(42, false, update(suites, "Main PR CI", "running", "failed"))

  action step = any {
    openDraft, draftRunPasses, promote, readyQueued, readyRunning, leanLags, leanPasses, rerunMain,
    rerunFails, rerunPasses, push, pushPasses, pushDocs, docsPass, pushDraft, readyAgain, readyRunsPass,
    convertedToDraft, readyOnceMore, readyRunsQueued, lateDraftRuns, readyLeanFails,
    readyLeanRerunPasses, testsFail, testsRerunPasses, toDraft, pushDraftPasses, readyLateMainOnly,
    readyMainArrives, leanCancelled, leanRerunPasses, pushDispatchLean, pushForeignFileTests,
    testsArrives, forcePushBack, pushOwnRuns, leanFailsAgain, leanReopened, pushCheckMissing, checkRuns,
    checkPasses, mainRunAgain, mainJobFailsEarly
  }

  val safe = all {
    status == "success" implies all {
      not(draft), threads == 0, observed(suites, "Main PR CI") == "success",
      observed(suites, "Lean Verify") == "success",
      observed(suites, "PR readiness tests") == "success", core(suites).in(Set("passed", "docs"))
    },
    // No counted run failed: a late or foreign green run never hides one.
    status == "success" implies WORKFLOWS.foldl(true, (good, wf) =>
      good and counted(suites, wf).foldl(true, (each, x) => each and x.state == "success")),
    draft implies status != "success",
    // A head whose blockers are cleared is never stuck at failure.
    (threads == 0 and ci(draft, suites) != "failure") implies status != "failure",
    phase.in(Set(1, 2, 3, 4, 5, 6, 8, 11, 13, 15, 16, 18, 19, 20, 21, 26, 27, 28, 32, 33, 35, 39, 40, 42)) implies status == "pending",
    phase.in(Set(9, 22, 24, 30, 37, 38, 43)) implies status == "failure",
    phase.in(Set(7, 10, 12, 14, 17, 23, 25, 29, 31, 34, 36, 41)) implies status == "success"
  }

  run walkTest = init.then(openDraft)
    .then(all { assert(status == "pending"), draftRunPasses })
    .then(all { assert(status == "pending"), promote })
    .then(all { assert(status == "pending"), readyQueued })
    .then(all { assert(status == "pending"), readyRunning })
    .then(all { assert(status == "pending"), leanLags })
    .then(all { assert(status == "pending"), leanPasses })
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
    .then(all { assert(status == "pending"), readyLeanFails })
    .then(all { assert(status == "failure"), readyLeanRerunPasses })
    .then(all { assert(status == "success"), testsFail })
    .then(all { assert(status == "failure"), testsRerunPasses })
    .then(all { assert(status == "success"), toDraft })
    .then(all { assert(status == "pending"), pushDraftPasses })
    .then(all { assert(status == "pending"), readyLateMainOnly })
    .then(all { assert(status == "pending"), readyMainArrives })
    .then(all { assert(status == "success"), leanCancelled })
    .then(all { assert(status == "failure"), leanRerunPasses })
    .then(all { assert(status == "success"), pushDispatchLean })
    .then(all { assert(status == "pending"), pushForeignFileTests })
    .then(all { assert(status == "pending"), testsArrives })
    .then(all { assert(status == "success"), forcePushBack })
    .then(all { assert(status == "pending"), pushOwnRuns })
    .then(all { assert(status == "success"), leanFailsAgain })
    .then(all { assert(status == "failure"), leanReopened })
    .then(all { assert(status == "failure"), pushCheckMissing })
    .then(all { assert(status == "pending"), checkRuns })
    .then(all { assert(status == "pending"), checkPasses })
    .then(all { assert(status == "success"), mainRunAgain })
    .then(all { assert(status == "pending"), mainJobFailsEarly })
    .then(all { assert(safe and status == "failure"), init })
}
