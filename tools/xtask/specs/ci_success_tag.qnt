// SPDX-License-Identifier: Apache-2.0
// spec-kind: boundary
// CI Success (#1269), the runs counted by their tag: which Lean Verify and PR readiness tests runs
// count for the PR. ci_success.qnt describes the rest of the decision (Main PR CI and its core jobs,
// Draft, review threads, recovery); here Main PR CI is a passed run on every head. CI Success needs
// every counted run of both workflows to succeed. A run counts when it is a fresh pull_request run
// from the canonical workflow file and its "CI Success tag #<PR>" job for this PR succeeded, which
// GitHub skips in every Draft-time run; a run still going without it holds the head. A finished run
// whose tag for this PR failed, was cancelled or never finished is this PR's run too and never
// passes (#1864). Every counted
// run counts, so a Draft-time run created late, after Ready, never masks the Ready-time run, and a
// run of another PR on the same commit never stands in for this PR's.
module ci_success_tag {
  // wf: Lean Verify or PR readiness tests. state: queued, running, success, failure or cancelled.
  // tag: the run's "CI Success tag #<PR>" job. mine: it succeeded for this PR; draft: it was
  // skipped, as in every Draft-time run; failed or cancelled: it ended that way; other: it names
  // another PR; none: it has not finished yet.
  // fresh: created at or after the PR last became Ready or its head last changed. file: the run
  // came from the canonical workflow file. pr: it was started by a pull_request event. late marks a
  // Draft-time run that GitHub created after the Ready event. The decision cannot see it; the scenes
  // use it only to aim their updates at the Ready-time runs.
  type Suite = { wf: str, fresh: bool, tag: str, file: bool, pr: bool, late: bool, state: str }
  var phase: int
  var draft: bool
  var suites: List[Suite]
  var status: str

  // A run counts when it is fresh and has this PR's tag job, however that job ended unless it was
  // skipped, or while it is still going.
  pure def counts(x: Suite, wf: str): bool =
    x.wf == wf and x.fresh and x.file and x.pr and
      (Set("mine", "failed", "cancelled", "none").contains(x.tag) or x.state == "queued" or x.state == "running")
  // What a counted run shows: a run that passed without its tag never shows success.
  pure def shown(x: Suite): str =
    if (x.state == "queued") "running"
    else if (x.state == "success" and Set("failed", "cancelled").contains(x.tag)) "failure"
    else if (x.state == "success" and x.tag == "none") "running"
    else x.state
  pure def rank(state: str): int =
    if (state == "failure" or state == "cancelled") 3
    else if (state == "queued" or state == "running") 2
    else if (state == "success") 1
    else 0
  // The worst counted run of `wf`, or "missing" when none counts.
  pure def observed(s: List[Suite], wf: str): str =
    s.foldl("missing", (acc, x) =>
      if (counts(x, wf) and rank(shown(x)) > rank(acc)) shown(x) else acc)
  // This model's part of CI Success: Lean Verify and PR readiness tests, each the worst of its
  // counted runs.
  pure def tagPart(isDraft: bool, lean: str, tests: str): str =
    if (rank(lean) == 3 or rank(tests) == 3) "failure"
    else if (lean != "success" or tests != "success" or isDraft) "pending"
    else "success"
  // Main PR CI passed, so the head waits on and fails by these two workflows only.
  pure def ci(isDraft: bool, s: List[Suite]): str = {
    val lean = observed(s, "Lean Verify")
    val tests = observed(s, "PR readiness tests")
    tagPart(isDraft, lean, tests)
  }

  // A run of this PR.
  pure def ran(wf: str, file: bool, pr: bool, state: str): Suite =
    { wf: wf, fresh: true, tag: "mine", file: file, pr: pr, late: false, state: state }
  pure def mine(wf: str, state: str): Suite = ran(wf, true, true, state)
  // A Draft-time run that GitHub created after the Ready event: its tag job was skipped.
  pure def late(wf: str): Suite = { ...mine(wf, "success"), tag: "draft", late: true }
  // A run of another PR on the same commit: its tag names that PR.
  pure def foreign(wf: str, state: str): Suite = { ...mine(wf, state), tag: "other" }
  pure def created(state: str): List[Suite] = [mine("Lean Verify", state), mine("PR readiness tests", state)]
  pure def createdDraft(state: str): List[Suite] =
    [{ ...mine("Lean Verify", state), tag: "draft" }, { ...mine("PR readiness tests", state), tag: "draft" }]
  // The newest run of `wf` this PR started from its own files, not a late Draft-time one.
  pure def target(s: List[Suite], wf: str): int =
    s.foldl({ at: 0, last: -1 }, (acc, x) =>
      { at: acc.at + 1,
        last: if (x.wf == wf and x.tag != "other" and x.file and x.pr and not(x.late)) acc.at else acc.last }).last
  pure def update(s: List[Suite], wf: str, state: str): List[Suite] = {
    val i = target(s, wf)
    if (i < 0) s else s.replaceAt(i, { ...s[i], state: state })
  }
  pure def updateAll(s: List[Suite], state: str): List[Suite] = update(update(s, "Lean Verify", state), "PR readiness tests", state)
  // The PR becomes Ready: every run on the head is now older than that moment.
  pure def stale(s: List[Suite]): List[Suite] = s.foldl([], (acc, x) => acc.append({ ...x, fresh: false }))

  action move(at: int, d: bool, after: List[Suite]): bool = all {
    phase == at, phase' = at + 1, draft' = d, suites' = after, status' = ci(d, after)
  }
  action init = all { phase' = 0, draft' = true, suites' = [], status' = "pending" }

  // Draft-time runs: their tag job is skipped.
  action openDraft = move(0, true, createdDraft("queued"))
  action draftRunPasses = move(1, true, updateAll(suites, "success"))
  // Ready: only Draft-time runs exist on the head (negative control: draft-time).
  action promote = move(2, false, stale(suites))
  // The Ready-time runs are queued; their tag jobs have not run yet.
  action readyQueued = move(3, false, suites.concat(created("queued")))
  action readyRunning = move(4, false, updateAll(suites, "running"))
  // Draft-time runs that GitHub created after the Ready event, newer than the Ready-time runs.
  action lateDraftRuns = move(5, false, suites.append(late("Lean Verify")).append(late("PR readiness tests")))
  action leanLags = move(6, false, update(suites, "PR readiness tests", "success"))
  action readyLeanFails = move(7, false, update(update(suites, "PR readiness tests", "success"), "Lean Verify", "failure"))
  action readyLeanRerunPasses = move(8, false, update(suites, "Lean Verify", "success"))
  // The PR readiness tests run gates too.
  action testsFail = move(9, false, update(suites, "PR readiness tests", "failure"))
  action testsRerunPasses = move(10, false, update(suites, "PR readiness tests", "success"))
  // A cancelled run fails.
  action leanCancelled = move(11, false, update(suites, "Lean Verify", "cancelled"))
  action leanRerunPasses = move(12, false, update(suites, "Lean Verify", "success"))
  // A push puts the PR on a new head, which carries none of the previous head's runs. Older
  // rules: only pull_request runs count, only the canonical file counts, and a force-push makes
  // the head's older runs stale.
  action pushDispatchLean = move(13, false, [mine("PR readiness tests", "success"), ran("Lean Verify", true, false, "success")])
  action pushForeignFileTests = move(14, false, [mine("Lean Verify", "success"), ran("PR readiness tests", false, true, "success")])
  action testsArrives = move(15, false, suites.append(mine("PR readiness tests", "success")))
  action forcePushBack = move(16, false, stale(suites))
  // Every counted run counts: a newer green run of the PR, as after a reopen, does not clear an
  // older failing one, which needs its own rerun.
  action pushOwnRuns = move(17, false, created("success"))
  action leanFailsAgain = move(18, false, suites.append(mine("Lean Verify", "failure")))
  action leanReopened = move(19, false, suites.append(mine("Lean Verify", "success")))
  // A new head whose own Lean Verify run does not exist yet, next to a green run of another PR on
  // the same commit.
  action pushWithForeign = move(20, false, [mine("PR readiness tests", "success"), foreign("Lean Verify", "success")])
  action ownVerifyArrives = move(21, false, suites.append(mine("Lean Verify", "success")))
  action foreignFailure = move(22, false, suites.append(foreign("Lean Verify", "failure")))
  // A Draft-time or another PR's Lean Verify run never stands in for this PR's absent one.
  action toDraftAgain = move(23, true, suites)
  action pushDraftRuns = move(24, true, createdDraft("success"))
  action readyLateDraftLeanOnly = move(25, false, stale(suites).append(mine("PR readiness tests", "success")).append(late("Lean Verify")))
  action readyLeanArrives = move(26, false, suites.append(mine("Lean Verify", "success")))
  action pushOtherPrLean = move(27, false, [mine("PR readiness tests", "success"), foreign("Lean Verify", "success")])
  action ownLeanFails = move(28, false, suites.append(mine("Lean Verify", "failure")))
  // The author deletes the failing run: the other PR's green run is all that is left.
  action ownLeanDeleted = move(29, false, suites.select(x => not(x.wf == "Lean Verify" and x.tag == "mine")))
  action ownLeanRerun = move(30, false, suites.append(mine("Lean Verify", "success")))
  // A second run of the PR starts next to green ones: until its tag job has run, it holds the head.
  action pushGreen = move(31, false, created("success"))
  action leanSecondRun = move(32, false, suites.append({ ...mine("Lean Verify", "running"), tag: "none" }))
  // The tag job finishes before its suite. The earlier green runs must wait for the suite.
  action leanTagFailed = move(33, false, created("success").append({ ...mine("Lean Verify", "running"), tag: "failed" }))
  action leanSuiteFinished = move(34, false, update(suites, "Lean Verify", "failure"))
  // A full rerun replaces the failed tag job, so the same run becomes green again.
  action leanTagRerun = move(35, false, created("success").append({ ...mine("Lean Verify", "running"), tag: "none" }))
  action leanTagRerunPasses = move(36, false, created("success").append(mine("Lean Verify", "success")))
  // A run of this PR on the same head is cancelled, as when a push event supersedes the Ready
  // event's run. It fails whether the cancellation reaches the run or its tag job first, and its
  // own rerun, which no concurrency group shares, clears it.
  action leanCancelledBeforeTag = move(37, false, created("success").append({ ...mine("Lean Verify", "cancelled"), tag: "none" }))
  action leanTagCancelled = move(38, false, created("success").append({ ...mine("Lean Verify", "cancelled"), tag: "cancelled" }))
  action leanSupersededRerunPasses = move(39, false, created("success").append(mine("Lean Verify", "success")))
  action testsTagSkipped = move(40, false, suites.append({ ...late("PR readiness tests"), state: "running" }))
  action testsSuiteFinished = move(41, false, suites.select(x => not(x.late)).append(late("PR readiness tests")))

  action step = any {
    openDraft, draftRunPasses, promote, readyQueued, readyRunning, lateDraftRuns, leanLags,
    readyLeanFails, readyLeanRerunPasses, testsFail, testsRerunPasses, leanCancelled, leanRerunPasses,
    pushDispatchLean, pushForeignFileTests, testsArrives, forcePushBack, pushOwnRuns, leanFailsAgain,
    leanReopened, pushWithForeign, ownVerifyArrives, foreignFailure, toDraftAgain, pushDraftRuns,
    readyLateDraftLeanOnly, readyLeanArrives, pushOtherPrLean, ownLeanFails, ownLeanDeleted,
    ownLeanRerun, pushGreen, leanSecondRun, leanTagFailed, leanSuiteFinished,
    leanTagRerun, leanTagRerunPasses, leanCancelledBeforeTag, leanTagCancelled, leanSupersededRerunPasses,
    testsTagSkipped, testsSuiteFinished
  }

  val safe = all {
    status == "success" implies all {
      not(draft), observed(suites, "Lean Verify") == "success", observed(suites, "PR readiness tests") == "success"
    },
    // No counted run failed: a late or another PR's green run never hides one.
    status == "success" implies suites.foldl(true, (each, x) =>
      each and (not(counts(x, "Lean Verify") or counts(x, "PR readiness tests")) or shown(x) == "success")),
    // No finished run of this PR passes without its tag job passing (#1864).
    status == "success" implies suites.foldl(true, (each, x) =>
      each and not(x.fresh and x.file and x.pr and Set("failed", "cancelled", "none").contains(x.tag))),
    draft implies status != "success",
    phase.in(Set(1, 2, 3, 4, 5, 6, 7, 14, 15, 17, 21, 24, 25, 26, 28, 30, 33, 34, 36, 41)) implies status == "pending",
    phase.in(Set(8, 10, 12, 19, 20, 29, 35, 38, 39)) implies status == "failure",
    phase.in(Set(9, 11, 13, 16, 18, 22, 23, 27, 31, 32, 37, 40, 42)) implies status == "success"
  }

  // The seam between the two models. ci_success.qnt decides from Main PR CI (its worst counted run
  // and core jobs) with these two workflows passed; this model decides from these two with Main PR
  // CI passed. CI Success over all three workflows is the worse of the two parts, for every value
  // each workflow can show.
  pure def RUNS = Set("missing", "running", "success", "failure", "cancelled")
  pure def JOBS = Set("none", "running", "passed", "docs", "failed", "nocheck", "checkrunning")
  pure def unfinished(jobs: str): bool = Set("none", "running", "nocheck", "checkrunning").contains(jobs)
  // ci_success.qnt's part.
  pure def countingPart(isDraft: bool, main: str, jobs: str): str =
    if (rank(main) == 3 or jobs == "failed") "failure"
    else if (main != "success" or unfinished(jobs) or isDraft) "pending"
    else "success"
  // CI Success over all three workflows at once.
  pure def whole(isDraft: bool, main: str, jobs: str, lean: str, tests: str): str = {
    val runs = Set(main, lean, tests)
    if (runs.contains("failure") or runs.contains("cancelled") or jobs == "failed") "failure"
    else if (runs != Set("success") or unfinished(jobs)) "pending"
    else if (isDraft) "pending"
    else "success"
  }
  pure def worse(a: str, b: str): str =
    if (a == "failure" or b == "failure") "failure" else if (a == "pending" or b == "pending") "pending" else "success"
  run seamTest = all {
    assert(Set(true, false).forall(d => RUNS.forall(m => JOBS.forall(j => RUNS.forall(l => RUNS.forall(t =>
      whole(d, m, j, l, t) == worse(countingPart(d, m, j), tagPart(d, l, t)))))))),
    init
  }

  run walkTest = init.then(openDraft)
    .then(all { assert(status == "pending"), draftRunPasses })
    .then(all { assert(status == "pending"), promote })
    .then(all { assert(status == "pending"), readyQueued })
    .then(all { assert(status == "pending"), readyRunning })
    .then(all { assert(status == "pending"), lateDraftRuns })
    .then(all { assert(status == "pending"), leanLags })
    .then(all { assert(status == "pending"), readyLeanFails })
    .then(all { assert(status == "failure"), readyLeanRerunPasses })
    .then(all { assert(status == "success"), testsFail })
    .then(all { assert(status == "failure"), testsRerunPasses })
    .then(all { assert(status == "success"), leanCancelled })
    .then(all { assert(status == "failure"), leanRerunPasses })
    .then(all { assert(status == "success"), pushDispatchLean })
    .then(all { assert(status == "pending"), pushForeignFileTests })
    .then(all { assert(status == "pending"), testsArrives })
    .then(all { assert(status == "success"), forcePushBack })
    .then(all { assert(status == "pending"), pushOwnRuns })
    .then(all { assert(status == "success"), leanFailsAgain })
    .then(all { assert(status == "failure"), leanReopened })
    .then(all { assert(status == "failure"), pushWithForeign })
    .then(all { assert(status == "pending"), ownVerifyArrives })
    .then(all { assert(status == "success"), foreignFailure })
    .then(all { assert(status == "success"), toDraftAgain })
    .then(all { assert(status == "pending"), pushDraftRuns })
    .then(all { assert(status == "pending"), readyLateDraftLeanOnly })
    .then(all { assert(status == "pending"), readyLeanArrives })
    .then(all { assert(status == "success"), pushOtherPrLean })
    .then(all { assert(status == "pending"), ownLeanFails })
    .then(all { assert(status == "failure"), ownLeanDeleted })
    .then(all { assert(status == "pending"), ownLeanRerun })
    .then(all { assert(status == "success"), pushGreen })
    .then(all { assert(status == "success"), leanSecondRun })
    .then(all { assert(status == "pending"), leanTagFailed })
    .then(all { assert(status == "pending"), leanSuiteFinished })
    .then(all { assert(status == "failure"), leanTagRerun })
    .then(all { assert(status == "pending"), leanTagRerunPasses })
    .then(all { assert(status == "success"), leanCancelledBeforeTag })
    .then(all { assert(status == "failure"), leanTagCancelled })
    .then(all { assert(status == "failure"), leanSupersededRerunPasses })
    .then(all { assert(status == "success"), testsTagSkipped })
    .then(all { assert(status == "pending"), testsSuiteFinished })
    .then(all { assert(safe and status == "success"), init })
}
