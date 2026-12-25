// SPDX-License-Identifier: Apache-2.0
// spec-kind: boundary
module draft_ready_queued_runs {
  type Run = {id: int, path: str, event: str}
  type Page = {total: int, runs: List[Run]}
  // `min` is the limit on free PR runners, or -1 when it is off. `free` is -1 when it cannot be read.
  type Runners = {min: int, free: int}
  type Outcome = {reads: int, waits: List[int], count: int, error: str, free: int, deferred: bool}

  pure val delays = [1000, 2000, 4000, 8000]
  pure val incomplete = "incomplete queued runs"
  pure val pending: Outcome = {reads: 0, waits: [], count: -1, error: "", free: -1, deferred: false}
  pure val empty: Page = {total: 0, runs: []}
  pure val inconsistent: Page = {total: 19, runs: []}
  pure val heavyPaths = Set(
    ".github/workflows/main-pr-ci.yml",
    ".github/workflows/ci.yml",
    ".github/workflows/lean-verify.yml",
    ".github/workflows/quint-verify.yml",
  )
  pure val heavy: Run = {id: 1, path: ".github/workflows/ci.yml", event: "pull_request"}
  pure val light: Run = {id: 2, path: ".github/workflows/docs-ci.yml", event: "pull_request"}
  // The merge group of #2317 that stopped every promotion while 8 PR runners were free (#2333).
  pure val mergeGroup: Run = {id: 51179920207, path: ".github/workflows/main-pr-ci.yml", event: "merge_group"}
  // Its `Lean proofs` job waits for a PR runner, which only the limit on free runners can see.
  pure val mergeGroupLean: Run = {id: 3, path: ".github/workflows/lean-verify.yml", event: "merge_group"}
  // The replay sends no event for "" and a number for "not text".
  pure val otherEvents = [
    heavy.with("id", 4).with("event", "schedule"),
    heavy.with("id", 5).with("event", "workflow_dispatch"),
    heavy.with("id", 6).with("event", "future_event"),
    heavy.with("id", 7).with("event", ""),
    heavy.with("id", 8).with("event", "not text"),
  ]
  pure val valid: Page = {total: 3, runs: [heavy, light]}
  pure val overflow: Page = {total: 101, runs: []}
  pure val duplicate: Page = {total: 2, runs: [heavy, heavy]}
  pure val malformed: Page = {total: 1, runs: [heavy.with("path", "")]}
  pure val onlyMergeGroup: Page = {total: 1, runs: [mergeGroup]}
  pure val onlyMergeGroupLean: Page = {total: 1, runs: [mergeGroupLean]}
  pure val onlyPullRequest: Page = {total: 1, runs: [heavy]}
  pure val everyOtherEvent: Page = {total: 5, runs: otherEvents}
  pure val mixed: Page = {total: 4, runs: [mergeGroup, heavy, light]}

  pure val noLimit: Runners = {min: -1, free: -1}
  pure val free8: Runners = {min: 2, free: 8}
  pure val free2: Runners = {min: 2, free: 2}
  pure val free1: Runners = {min: 2, free: 1}
  pure val unreadable: Runners = {min: 2, free: -1}

  pure def done(outcome: Outcome): bool = outcome.count >= 0 or outcome.error != ""

  pure def inconsistentPage(page: Page): bool = page.total > 0 and page.runs.length() == 0

  pure def waitsForPrRunners(entry: Run): bool = heavyPaths.contains(entry.path) and entry.event != "merge_group"

  pure def countPage(page: Page): int = {
    val listedHeavy = page.runs.foldl(0, (count, entry) => if (waitsForPrRunners(entry)) count + 1 else count)
    val unseen = page.total - page.runs.length()
    listedHeavy + (if (unseen > 0) unseen else 0)
  }

  pure def readPage(outcome: Outcome, page: Page): Outcome =
    if (done(outcome)) outcome
    else {
      val observed = outcome.with("reads", outcome.reads + 1)
      val ids = page.runs.foldl(Set(), (seen, entry) => seen.union(Set(entry.id)))
      if (page.total > 100) observed.with("error", incomplete)
      else if (inconsistentPage(page)) {
        if (outcome.reads >= delays.length()) observed.with("error", incomplete)
        else observed.with("waits", outcome.waits.append(delays[outcome.reads]))
      } else if (ids.size() < page.runs.length()) observed.with("error", "duplicate queued run id")
      else if (page.runs.foldl(false, (bad, entry) => bad or entry.path == ""))
        observed.with("error", "invalid queued run path")
      else observed.with("count", countPage(page))
    }

  pure def fewFreeRunners(runners: Runners): bool = runners.min >= 0 and runners.free <= runners.min

  // A failed read of the queued runs leaves the count at -1, which defers as well.
  pure def evaluate(outcome: Outcome, runners: Runners): Outcome = outcome
    .with("free", runners.free)
    .with("deferred", done(outcome) and (outcome.count != 0 or fewFreeRunners(runners)))

  var outcome: Outcome
  var runners: Runners
  var lastPage: Page
  var caseIndex: int

  action init = {
    nondet limit = oneOf(Set(noLimit, free8, free2, free1, unreadable))
    all { outcome' = evaluate(pending, limit), runners' = limit, lastPage' = empty, caseIndex' = 0 }
  }

  action step = {
    nondet page = oneOf(Set(
      empty, inconsistent, valid, overflow, duplicate, malformed,
      onlyMergeGroup, onlyMergeGroupLean, onlyPullRequest, everyOtherEvent, mixed,
    ))
    all {
      outcome' = evaluate(readPage(outcome, page), runners),
      runners' = runners,
      lastPage' = if (done(outcome)) lastPage else page,
      caseIndex' = caseIndex,
    }
  }

  val safe = and {
    outcome.reads <= 5,
    outcome.waits.foldl(0, (total, wait) => total + wait) <= 15000,
    (outcome.reads == 5) implies done(outcome),
    inconsistentPage(lastPage) implies (outcome.count == -1),
    (inconsistentPage(lastPage) and outcome.reads == 5) implies (outcome.error == incomplete),
    (outcome.count >= 0) implies (outcome.count == countPage(lastPage)),
    // Merge groups alone never defer a Draft while enough PR runners are free.
    (outcome.count >= 0 and Set(onlyMergeGroup, onlyMergeGroupLean).contains(lastPage)) implies
      (outcome.deferred == fewFreeRunners(runners)),
    // Every other queued run of a heavy workflow defers, however many runners are free.
    (outcome.count >= 0 and lastPage.runs.foldl(false, (found, entry) => found or waitsForPrRunners(entry)))
      implies outcome.deferred,
    (done(outcome) and (outcome.count == -1 or fewFreeRunners(runners))) implies outcome.deferred,
  }

  pure val cases = [
    {pages: [inconsistent, inconsistent.with("total", 5), inconsistent.with("total", 1), valid], limit: noLimit},
    {pages: [inconsistent, inconsistent, inconsistent, inconsistent, inconsistent, valid], limit: noLimit},
    {pages: [overflow, valid], limit: noLimit},
    {pages: [duplicate, valid], limit: noLimit},
    {pages: [malformed, valid], limit: noLimit},
    {pages: [empty], limit: noLimit},
    {pages: [onlyMergeGroup], limit: free8},
    {pages: [onlyPullRequest], limit: free8},
    {pages: [everyOtherEvent], limit: free8},
    {pages: [mixed], limit: free8},
    {pages: [onlyMergeGroupLean], limit: free2},
    {pages: [onlyMergeGroupLean], limit: free1},
    {pages: [onlyMergeGroupLean], limit: unreadable},
    {pages: [onlyMergeGroupLean], limit: noLimit},
  ]

  action replayCase(index: int): bool = {
    nondet pages = oneOf(Set(cases[index].pages))
    nondet limit = oneOf(Set(cases[index].limit))
    val observed = pages.foldl(pending, (prior, page) => readPage(prior, page))
    all {
      outcome' = evaluate(observed, limit),
      runners' = limit,
      lastPage' = pages[observed.reads - 1],
      caseIndex' = index,
    }
  }

  action replayInit = replayCase(0)
  action mergeGroupInit = replayCase(6)
  action replayStep = replayCase(caseIndex + 1)

  run recoveryTest = replayInit.expect(
    outcome == {reads: 4, waits: [1000, 2000, 4000], count: 2, error: "", free: -1, deferred: true}
  )
  run exhaustionTest = replayInit.then(replayStep).expect(
    outcome == {reads: 5, waits: delays, count: -1, error: incomplete, free: -1, deferred: true}
  )
  run immediateStopTest = replayCase(2).expect(outcome.reads == 1 and outcome.error == incomplete)
    .then(replayStep).expect(outcome.reads == 1 and outcome.error == "duplicate queued run id")
    .then(replayStep).expect(outcome.reads == 1 and outcome.error == "invalid queued run path")
  run mergeGroupTest = mergeGroupInit.expect(outcome.count == 0 and not(outcome.deferred))
    .then(replayStep).expect(outcome.count == 1 and outcome.deferred)
    .then(replayStep).expect(outcome.count == 5 and outcome.deferred)
    .then(replayStep).expect(outcome.count == 2 and outcome.deferred)
  run mergeGroupLeanTest = replayCase(10).expect(outcome.count == 0 and outcome.deferred)
    .then(replayStep).expect(outcome.count == 0 and outcome.deferred)
    .then(replayStep).expect(outcome.count == 0 and outcome.deferred)
    .then(replayStep).expect(outcome.count == 0 and not(outcome.deferred))
}
