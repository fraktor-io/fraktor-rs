// SPDX-License-Identifier: Apache-2.0
// spec-kind: boundary
module draft_ready_queued_runs {
  type Run = {id: int, path: str, event: str}
  // `bulk` more runs of event `bulkEvent` stand behind `runs`. The page before listed `repeated` of
  // them already, because newer runs joined the queue. No other run is on two pages. `failure`
  // stands for a response without a list.
  type Page = {total: int, runs: List[Run], bulk: int, bulkEvent: str, repeated: int, failure: str}
  // `min` is the limit on free PR runners, or -1 when it is off. `free` is -1 when it cannot be read.
  type Runners = {min: int, free: int}
  type Request = {workflow: str, page: int}
  // `held` says that the queue of a workflow could not be counted, which is backpressure and no failure.
  type Outcome = {
    requests: List[Request], waits: List[int], count: int, held: bool, error: str, exit: int,
    free: int, deferred: bool,
  }
  // The page that is read next, what its workflow has so far, and the count of the workflows before.
  type Poll = {workflow: int, pagesBefore: int, attempts: int, seen: int, waiting: int, count: int}
  type Reading = {poll: Poll, outcome: Outcome}
  // `quiet`: no response listed work for the PR runners. `demand`: one that was counted did.
  type History = {quiet: bool, demand: bool}

  pure val delays = [1000, 2000, 4000, 8000]
  pure val perPage = 100
  pure val maxPages = 5
  // Each workflow is asked for on its own, so runs of light workflows never fill a page.
  pure val heavyWorkflows = ["main-pr-ci.yml", "ci.yml", "lean-verify.yml", "quint-verify.yml"]
  pure val pending: Outcome = {
    requests: [], waits: [], count: -1, held: false, error: "", exit: 0, free: -1, deferred: false,
  }
  pure val firstPoll: Poll = {workflow: 0, pagesBefore: 0, attempts: 0, seen: 0, waiting: 0, count: 0}
  pure val empty: Page = {total: 0, runs: [], bulk: 0, bulkEvent: "pull_request", repeated: 0, failure: ""}
  pure val inconsistent: Page = empty.with("total", 19)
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
  pure def listing(total: int, runs: List[Run]): Page = empty.with("total", total).with("runs", runs)
  pure val valid = listing(3, [heavy, light])
  pure val duplicate = listing(2, [heavy, heavy])
  pure val malformed = listing(1, [heavy.with("path", "")])
  pure val onlyMergeGroup = listing(1, [mergeGroup])
  pure val onlyMergeGroupLean = listing(1, [mergeGroupLean])
  pure val onlyPullRequest = listing(1, [heavy])
  pure val everyOtherEvent = listing(5, otherEvents)
  pure val mixed = listing(4, [mergeGroup, heavy, light])
  pure val full: Page = empty.with("total", 150).with("bulk", 100)
  pure val rest: Page = empty.with("total", 150).with("bulk", 55).with("repeated", 5)
  pure val fullMergeGroup: Page = empty.with("total", 120).with("bulk", 100).with("bulkEvent", "merge_group")
  pure val tailMergeGroup: Page = empty.with("total", 110).with("bulk", 10).with("bulkEvent", "merge_group")
  // One run more than `maxPages` full pages can list.
  pure val overflow: Page = full.with("total", 501)
  pure val denied: Page = empty.with("failure", "HTTP 403")
  pure val notJson: Page = empty.with("failure", "invalid JSON response")

  pure val noLimit: Runners = {min: -1, free: -1}
  pure val free8: Runners = {min: 2, free: 8}
  pure val free2: Runners = {min: 2, free: 2}
  pure val free1: Runners = {min: 2, free: 1}
  pure val unreadable: Runners = {min: 2, free: -1}

  pure def done(outcome: Outcome): bool = outcome.count >= 0 or outcome.held or outcome.error != ""

  pure def waitsForPrRunners(entry: Run): bool = heavyPaths.contains(entry.path) and entry.event != "merge_group"

  pure def waitingRuns(page: Page): int =
    page.runs.foldl(0, (count, entry) => if (waitsForPrRunners(entry)) count + 1 else count)

  pure def brokenList(page: Page): str = {
    val ids = page.runs.foldl(Set(), (seen, entry) => seen.union(Set(entry.id)))
    if (ids.size() < page.runs.length()) "duplicate queued run id"
    else if (page.runs.foldl(false, (bad, entry) => bad or entry.path == "")) "invalid queued run path"
    else ""
  }

  // Counts the last page of a workflow. A run that no page listed counts as waiting.
  // Across multiple pages, departed non-waiting runs cannot offset `total`, because waiting runs
  // may have shifted onto earlier pages while pagination was in flight.
  pure def finishWorkflow(poll: Poll, total: int, outcome: Outcome): Reading = {
    val accounted = if (poll.pagesBefore == 0) poll.seen else poll.waiting
    val unseen = total - accounted
    val count = poll.count + poll.waiting + (if (unseen > 0) unseen else 0)
    if (poll.workflow == heavyWorkflows.length() - 1) {poll: poll, outcome: outcome.with("count", count)}
    else {poll: firstPoll.with("workflow", poll.workflow + 1).with("count", count), outcome: outcome}
  }

  pure def readPage(reading: Reading, page: Page): Reading = {
    val poll = reading.poll
    val listed = page.runs.length() + page.bulk
    val before = poll.pagesBefore * perPage
    val broken = brokenList(page)
    val asked = reading.outcome.with("requests", reading.outcome.requests.append(
      {workflow: heavyWorkflows[poll.workflow], page: poll.pagesBefore + 1}
    ))
    if (done(reading.outcome)) reading
    else if (page.failure != "") {poll: poll, outcome: asked.with("error", page.failure)}
    else if (page.total > maxPages * perPage) {poll: poll, outcome: asked.with("held", true)}
    else if (page.total > before and listed == 0) {
      if (poll.attempts >= delays.length()) {poll: poll, outcome: asked.with("held", true)}
      else {
        poll: poll.with("attempts", poll.attempts + 1),
        outcome: asked.with("waits", asked.waits.append(delays[poll.attempts])),
      }
    } else if (broken != "") {poll: poll, outcome: asked.with("error", broken)}
    else {
      val fresh = page.bulk - (if (poll.pagesBefore > 0) page.repeated else 0)
      val freshWaiting = if (page.bulkEvent == "merge_group") 0 else fresh
      val counted = poll
        .with("seen", poll.seen + page.runs.length() + fresh)
        .with("waiting", poll.waiting + waitingRuns(page) + freshWaiting)
      if (listed >= perPage and page.total > before + perPage)
        {poll: counted.with("pagesBefore", poll.pagesBefore + 1).with("attempts", 0), outcome: asked}
      else finishWorkflow(counted, page.total, asked)
    }
  }

  pure def fewFreeRunners(runners: Runners): bool = runners.min >= 0 and runners.free <= runners.min

  pure def unreadableRunners(runners: Runners): bool = runners.min >= 0 and runners.free < 0

  // A queue that is not counted leaves the count at -1, which defers as well. Only a failed read of the
  // queued runs or of the runners makes the run red.
  pure def evaluate(outcome: Outcome, runners: Runners): Outcome = outcome
    .with("free", runners.free)
    .with("deferred", done(outcome) and (outcome.count != 0 or fewFreeRunners(runners)))
    .with("exit", if (done(outcome) and (outcome.error != "" or unreadableRunners(runners))) 1 else 0)

  var outcome: Outcome
  var poll: Poll
  var runners: Runners
  var lastPage: Page
  var history: History
  var caseIndex: int

  action init = {
    nondet limit = oneOf(Set(noLimit, free8, free2, free1, unreadable))
    all {
      outcome' = evaluate(pending, limit),
      poll' = firstPoll,
      runners' = limit,
      lastPage' = empty,
      history' = {quiet: true, demand: false},
      caseIndex' = 0,
    }
  }

  action step = {
    nondet page = oneOf(Set(
      empty, inconsistent, valid, full, rest, fullMergeGroup, tailMergeGroup, overflow, duplicate,
      malformed, denied, onlyMergeGroup, onlyMergeGroupLean, onlyPullRequest, everyOtherEvent, mixed,
    ))
    val after = readPage({poll: poll, outcome: outcome}, page)
    all {
      outcome' = evaluate(after.outcome, runners),
      poll' = after.poll,
      runners' = runners,
      lastPage' = if (done(outcome)) lastPage else page,
      history' = if (done(outcome)) history else {
        quiet: history.quiet and Set(empty, onlyMergeGroup, onlyMergeGroupLean).contains(page),
        demand: history.demand
          or Set(valid, full, rest, onlyPullRequest, everyOtherEvent, mixed).contains(page),
      },
      caseIndex' = caseIndex,
    }
  }

  val bounded = and {
    poll.workflow < heavyWorkflows.length(),
    poll.pagesBefore < maxPages,
    poll.attempts <= delays.length(),
  }

  // A long queue holds the regular Drafts and never makes the run red.
  val congestionIsNoFailure = and {
    (done(outcome) and lastPage.failure == "" and lastPage.total > maxPages * perPage) implies outcome.held,
    outcome.held implies
      (outcome.count == -1 and outcome.error == "" and outcome.deferred
        and (outcome.exit == 1 iff unreadableRunners(runners))),
  }

  val failuresAreRed = outcome.error != "" implies
    (outcome.exit == 1 and outcome.count == -1 and not(outcome.held) and outcome.deferred)

  val countDecides = outcome.count >= 0 implies and {
    // Merge groups alone never defer a Draft while enough PR runners are free.
    history.quiet implies (outcome.count == 0 and outcome.deferred == fewFreeRunners(runners)),
    // Every other queued run of a heavy workflow defers, however many runners are free.
    history.demand implies outcome.deferred,
    fewFreeRunners(runners) implies outcome.deferred,
  }

  val safe = and { bounded, congestionIsNoFailure, failuresAreRed, countDecides }

  // `page` for the first workflow, and nothing queued for the others.
  pure def alone(page: Page): List[Page] = [page, empty, empty, empty]
  pure val fullOf500 = full.with("total", 500)

  pure val cases = [
    {
      pages: [inconsistent, inconsistent.with("total", 5), inconsistent.with("total", 1)].concat(alone(valid)),
      limit: noLimit,
    },
    {pages: [inconsistent, inconsistent, inconsistent, inconsistent, inconsistent, valid], limit: noLimit},
    {pages: [overflow, valid], limit: noLimit},
    {pages: [duplicate, valid], limit: noLimit},
    {pages: [malformed, valid], limit: noLimit},
    {pages: alone(empty), limit: noLimit},
    {pages: alone(onlyMergeGroup), limit: free8},
    {pages: alone(onlyPullRequest), limit: free8},
    {pages: alone(everyOtherEvent), limit: free8},
    {pages: alone(mixed), limit: free8},
    {pages: alone(onlyMergeGroupLean), limit: free2},
    {pages: alone(onlyMergeGroupLean), limit: free1},
    {pages: alone(onlyMergeGroupLean), limit: unreadable},
    {pages: alone(onlyMergeGroupLean), limit: noLimit},
    {pages: [empty, empty, empty, full, rest], limit: free8},
    {pages: [fullOf500, fullOf500, fullOf500, fullOf500].concat(alone(fullOf500)), limit: free8},
    // The queue grows beyond the bound while it is read.
    {pages: [empty, fullOf500.with("total", 480), overflow, empty], limit: free8},
    // The runs of the first page leave the queue before the second one is read.
    {pages: [full].concat(alone(inconsistent.with("total", 20))), limit: free8},
    {pages: [full, inconsistent.with("total", 150)].concat(alone(rest)), limit: free8},
    {pages: [empty, empty, empty, overflow], limit: free8},
    {pages: [empty, denied, empty], limit: free8},
    {pages: [empty, empty, notJson, empty], limit: free8},
    {pages: [onlyMergeGroup, onlyPullRequest, empty, valid], limit: free8},
    // Page 1 lists 100 merge_group runs; all 100 leave before page 2, leaving 20 unlisted runs.
    {pages: [fullMergeGroup].concat(alone(inconsistent.with("total", 20))), limit: free8},
    // Merge-group runs leave page 1 while PR runs shift onto page 1 and 10 merge_group runs sit on page 2.
    {pages: [fullMergeGroup, tailMergeGroup, empty, empty, empty], limit: free8},
  ]

  action replayCase(index: int): bool = {
    nondet pages = oneOf(Set(cases[index].pages))
    nondet limit = oneOf(Set(cases[index].limit))
    val observed = pages.foldl({poll: firstPoll, outcome: pending}, (prior, page) => readPage(prior, page))
    all {
      outcome' = evaluate(observed.outcome, limit),
      poll' = observed.poll,
      runners' = limit,
      lastPage' = pages[observed.outcome.requests.length() - 1],
      history' = {quiet: false, demand: false},
      caseIndex' = index,
    }
  }

  action replayInit = replayCase(0)
  action congestionInit = replayCase(2)
  action mergeGroupInit = replayCase(6)
  action pagingInit = replayCase(14)
  action shrinkingMergeGroupInit = replayCase(23)
  action replayStep = replayCase(caseIndex + 1)

  pure def ask(workflow: str, page: int): Request = {workflow: workflow, page: page}
  pure val onePoll = heavyWorkflows.foldl([], (requests, workflow) => requests.append(ask(workflow, 1)))

  run recoveryTest = replayInit.expect(and {
    outcome == {
      requests: [ask("main-pr-ci.yml", 1), ask("main-pr-ci.yml", 1), ask("main-pr-ci.yml", 1)].concat(onePoll),
      waits: [1000, 2000, 4000], count: 2, held: false, error: "", exit: 0, free: -1, deferred: true,
    },
    safe,
  })
  run exhaustionTest = replayInit.then(replayStep).expect(and {
    outcome.requests.length() == 5,
    outcome.waits == delays,
    outcome.held and outcome.deferred and outcome.exit == 0,
    safe,
  })
  run congestionTest = congestionInit.expect(and {
    outcome.requests == [ask("main-pr-ci.yml", 1)],
    outcome.held and outcome.deferred and outcome.exit == 0 and outcome.error == "",
    safe,
  })
  run brokenListTest = replayCase(3).expect(outcome.error == "duplicate queued run id" and outcome.exit == 1 and safe)
    .then(replayStep).expect(outcome.error == "invalid queued run path" and outcome.exit == 1 and safe)
  run mergeGroupTest = mergeGroupInit.expect(outcome.count == 0 and not(outcome.deferred) and safe)
    .then(replayStep).expect(outcome.count == 1 and outcome.deferred and safe)
    .then(replayStep).expect(outcome.count == 5 and outcome.deferred and safe)
    .then(replayStep).expect(outcome.count == 2 and outcome.deferred and safe)
  run mergeGroupLeanTest = replayCase(10).expect(outcome.count == 0 and outcome.deferred and safe)
    .then(replayStep).expect(outcome.count == 0 and outcome.deferred and safe)
    .then(replayStep).expect(outcome.count == 0 and outcome.deferred and outcome.exit == 1 and safe)
    .then(replayStep).expect(outcome.count == 0 and not(outcome.deferred) and safe)
  run pagingTest = pagingInit
    .expect(outcome.count == 150 and outcome.requests == onePoll.append(ask("quint-verify.yml", 2)) and safe)
    .then(replayStep).expect(outcome.count == 500 and outcome.requests.length() == 8 and safe)
  run movingQueueTest = replayCase(16).expect(outcome.held and outcome.requests.length() == 3 and safe)
    .then(replayStep).expect(outcome.count == 100 and outcome.requests.length() == 5 and safe)
    .then(replayStep).expect(outcome.count == 150 and outcome.waits == [1000] and safe)
  run lastWorkflowTest = replayCase(19).expect(outcome.held and outcome.requests == onePoll and safe)
  run failedReadTest = replayCase(20)
    .expect(outcome.error == "HTTP 403" and outcome.exit == 1 and outcome.requests.length() == 2 and safe)
    .then(replayStep)
    .expect(outcome.error == "invalid JSON response" and outcome.exit == 1 and outcome.requests.length() == 3 and safe)
  run sumTest = replayCase(22).expect(outcome.count == 3 and outcome.requests == onePoll and safe)
  run shrinkingMergeGroupTest = shrinkingMergeGroupInit
    .expect(outcome.count == 20 and outcome.deferred and not(outcome.held) and outcome.exit == 0 and safe)
    .then(replayStep)
    .expect(outcome.count == 110 and outcome.deferred and not(outcome.held) and outcome.exit == 0 and safe)
}
