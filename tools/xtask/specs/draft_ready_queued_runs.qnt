// SPDX-License-Identifier: Apache-2.0
// spec-kind: boundary
module draft_ready_queued_runs {
  type Run = {id: int, path: str}
  type Page = {total: int, runs: List[Run]}
  type Outcome = {reads: int, waits: List[int], count: int, error: str}

  pure val delays = [1000, 2000, 4000, 8000]
  pure val incomplete = "incomplete queued runs"
  pure val pending: Outcome = {reads: 0, waits: [], count: -1, error: ""}
  pure val empty: Page = {total: 0, runs: []}
  pure val inconsistent: Page = {total: 19, runs: []}
  pure val heavy: Run = {id: 1, path: ".github/workflows/ci.yml"}
  pure val light: Run = {id: 2, path: ".github/workflows/docs-ci.yml"}
  pure val valid: Page = {total: 3, runs: [heavy, light]}
  pure val overflow: Page = {total: 101, runs: []}
  pure val duplicate: Page = {total: 2, runs: [heavy, heavy]}
  pure val malformed: Page = {total: 1, runs: [{id: 1, path: ""}]}

  pure def done(outcome: Outcome): bool = outcome.count >= 0 or outcome.error != ""

  pure def inconsistentPage(page: Page): bool = page.total > 0 and page.runs.length() == 0

  pure def countPage(page: Page): int = {
    val listedHeavy = page.runs.foldl(0, (count, entry) => if (entry.path == heavy.path) count + 1 else count)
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

  var outcome: Outcome
  var lastPage: Page
  var caseIndex: int

  action init = all { outcome' = pending, lastPage' = empty, caseIndex' = 0 }

  action step = {
    nondet page = oneOf(Set(empty, inconsistent, valid, overflow, duplicate, malformed))
    all {
      outcome' = readPage(outcome, page),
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
  }

  pure val cases = [
    [inconsistent, inconsistent.with("total", 5), inconsistent.with("total", 1), valid],
    [inconsistent, inconsistent, inconsistent, inconsistent, inconsistent, valid],
    [overflow, valid],
    [duplicate, valid],
    [malformed, valid],
    [empty],
  ]

  action replayCase(index: int): bool = {
    nondet pages = oneOf(Set(cases[index]))
    val observed = pages.foldl(pending, (prior, page) => readPage(prior, page))
    all { outcome' = observed, lastPage' = pages[observed.reads - 1], caseIndex' = index }
  }

  action replayInit = replayCase(0)
  action replayStep = replayCase(caseIndex + 1)

  run recoveryTest = replayInit.expect(outcome == {reads: 4, waits: [1000, 2000, 4000], count: 2, error: ""})
  run exhaustionTest = replayInit.then(replayStep).expect(
    outcome == {reads: 5, waits: delays, count: -1, error: incomplete}
  )
  run immediateStopTest = replayCase(2).expect(outcome.reads == 1 and outcome.error == incomplete)
    .then(replayStep).expect(outcome.reads == 1 and outcome.error == "duplicate queued run id")
    .then(replayStep).expect(outcome.reads == 1 and outcome.error == "invalid queued run path")
}
