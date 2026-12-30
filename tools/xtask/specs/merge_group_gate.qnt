// SPDX-License-Identifier: Apache-2.0
// spec-kind: boundary
module merge_group_gate {
  type Scenario = {
    event: str,
    docsOnly: bool,
    draft: bool,
    dispatchQuint: bool,
    due: bool,
    ci: str,
    check: str,
    fastGates: str,
    docsCheck: str,
    fullCheck: bool,
    itfMbtRan: bool,
    quintPrChecksNeeded: bool,
    quintPrChecksRan: bool,
    changes: str,
    shouldRun: bool,
    fullNeeded: bool,
    verifyPr: str,
    verifyFull: str,
    leanShouldRun: bool,
    leanVerify: str,
    mgPreflight: str,
    mgTests: str,
    shard1: str,
    shard2: str,
    allAccounted: bool
  }

  var index: int
  var lastEvent: str
  var lastCiQuintRuns: bool
  var lastCiItfMbtRuns: bool
  var lastQvRuns: bool
  var lastScheduleFull: bool
  var lastTestsRun: bool
  var lastShardsComplete: bool
  var lastFraktorGate: str
  var lastQuintGate: str
  var lastLeanGate: str
  var lastDownstreamRecord: bool
  var lastDownstreamNet: bool
  var lastReport: bool
  var lastMain: bool
  var lastSource: str
  var delivery: { phase: str, launches: int, url: str, callback: bool, first: str, latest: str, receipts: int, actor: str, trigger: str }

  pure val sources = ["quint", "ci", "actor", "trigger", "title", "full", "other"]
  // "deploy" is a run of docs-deploy.yml, on any event (#2241).
  pure val sourceSet = Set("quint", "ci", "actor", "trigger", "title", "full", "other", "deploy")
  pure def eligible(source: str): bool = and {
    source != "actor", source != "trigger",
    source == "ci" or (source == "quint" and source != "title" and source != "full")
  }

  pure val empty = { phase: "idle", launches: 0, url: "", callback: false, first: "pending", latest: "pending", receipts: 0,
    actor: "bot", trigger: "bot" }
  pure def watchAllowed(d) = d.actor == "bot"
  pure def advance(d) =
    if (d.phase == "idle") { ...d, phase: "launch", launches: d.launches + 1, url: "17" }
    else if (d.phase == "launch") { ...d, phase: "handoffFailed" }
    else if (d.phase == "handoffFailed") { ...d, phase: "retry" }
    else if (d.phase == "retry") { ...d, phase: "watchFailed" }
    else if (d.phase == "watchFailed") { ...d, phase: "humanRetry", trigger: "human" }
    else if (d.phase == "humanRetry" and watchAllowed(d)) { ...d, phase: "poll", first: "failure", latest: "queued" }
    else if (d.phase == "poll" and d.first == "failure" and not(d.callback))
      { ...d, phase: "reported", receipts: d.receipts + 1 }
    else d
  var lastConclusion: str

  pure def report(event: str, main: bool, trusted: bool, conclusion: str): bool =
    event == "workflow_dispatch" and main and trusted and (conclusion == "failure" or conclusion == "cancelled")

  pure val outcomes = ["failure", "cancelled", "success", "skipped"]
  pure val outcomeSet = Set("failure", "cancelled", "success", "skipped")

  var lastDownstreamReadiness: bool

  pure def ciQuintRuns(event: str, dispatchQuint: bool): bool =
    if (event == "pull_request") false
    else if (event == "merge_group") false
    else if (event == "push_main") false
    else if (event == "workflow_dispatch") dispatchQuint
    else if (event == "schedule") true
    else false

  pure def ciItfMbtRuns(event: str, docsOnly: bool, draft: bool): bool =
    event == "pull_request" and not(docsOnly) and not(draft)

  pure def qvPrRuns(event: str, due: bool, draft: bool): bool =
    if (event == "pull_request") (due and not(draft))
    else false

  pure def qvScheduleFullRuns(event: str): bool =
    event == "schedule" or event == "workflow_dispatch"

  pure def downstreamTriggered(workflow: str, upstreamEvent: str): bool =
    if (workflow == "quint_result_record") upstreamEvent == "pull_request"
    else if (workflow == "quint_net") Set("push_main", "schedule", "workflow_dispatch").contains(upstreamEvent)
    else false

  // Quint Net's open issues of each cause, and the causes the last run reported (#2219). "run" is a
  // failed run whose failure no job explains.
  var net: { issues: str -> int, last: Set[str] }
  var lastFailed: Set[str]

  pure val failedSets = Set(Set(), Set("quint (specs)"), Set("check-tests", "check"), Set("check"),
    Set("Deploy to Cloudflare Pages"))

  // ci.yml's check fails whenever check-tests does, so then it is no cause of its own.
  pure def causes(result: str, failed: Set[str]): Set[str] =
    if (failed == Set()) (if (result == "failure") Set("run") else Set())
    else if (failed.contains("check-tests")) failed.exclude(Set("check"))
    else failed

  pure val causeSet = Set("quint (specs)", "check-tests", "check", "Deploy to Cloudflare Pages", "run")

  pure def publish(n, reported) = {
    issues: causeSet.mapBy(c => if (reported.contains(c) and n.issues.get(c) == 0) 1 else n.issues.get(c)),
    last: reported
  }

  // merge-group-tests waits for neither merge-group-preflight nor fast-gates.
  pure def mergeGroupTestsRun(event: str, docsOnly: bool): bool =
    event == "merge_group" and not(docsOnly)

  // The value ci.yml hands to the gate: the output of merge-group-tests-gate. That job runs only
  // when every shard succeeded, so the output is empty in every other case. `shards` are the ways in
  // which the shards ended, whatever their number is; `boundary/merge_group_shards_boundary.qnt` has
  // the number and each shard.
  pure def mergeGroupTestsResult(shards: Set[str]): str =
    if (shards == Set("success")) "success" else ""

  pure def nextestShardsComplete(s1: str, s2: str, allAccounted: bool): bool =
    s1 == "success" and s2 == "success" and allAccounted

  pure def fraktorCiGate(s: Scenario): str =
    if (s.event != "pull_request" and s.event != "merge_group") "fail"
    else if (s.docsOnly) (if (s.ci == "success" and s.docsCheck == "success") "pass" else "fail")
    else if (s.event == "merge_group")
      (if (s.ci == "success" and s.fastGates == "success" and s.mgPreflight == "success" and s.mgTests == "success") "pass" else "fail")
    else if (s.draft) (if (s.ci == "success" and s.fastGates == "success") "pass" else "fail")
    else if (s.ci != "success" or s.check != "success" or s.fastGates != "success" or not(s.fullCheck)) "fail"
    else if (s.itfMbtRan and (not(s.quintPrChecksNeeded) or s.quintPrChecksRan)) "pass"
    else "fail"

  pure def quintVerifyGate(s: Scenario): str =
    if (s.event != "pull_request" and s.event != "merge_group") "fail"
    else if (s.changes != "success") "fail"
    else if (s.event == "merge_group") (if (s.verifyPr == "skipped" and s.verifyFull == "skipped") "pass" else "fail")
    else if (s.draft and (s.shouldRun or s.fullNeeded)) (if (s.verifyPr == "skipped" and s.verifyFull == "skipped") "pass" else "fail")
    else {
      val prOk = if (s.shouldRun) s.verifyPr == "success" else (s.verifyPr == "success" or s.verifyPr == "skipped")
      val fullOk = if (s.fullNeeded) s.verifyFull == "success" else (s.verifyFull == "success" or s.verifyFull == "skipped")
      if (prOk and fullOk) "pass" else "fail"
    }

  pure def leanVerifyGate(s: Scenario): str =
    if (s.event != "pull_request" and s.event != "merge_group") "fail"
    else if (s.changes != "success") "fail"
    else if (s.event == "pull_request" and s.draft and s.leanShouldRun) (if (s.leanVerify == "skipped") "pass" else "fail")
    else if (s.leanShouldRun) (if (s.leanVerify == "success") "pass" else "fail")
    else if (s.leanVerify == "success" or s.leanVerify == "skipped") "pass"
    else "fail"

  // 0: merge_group happy path (fast-gates, preflight and merge-group-tests pass side by side, Quint skipped)
  pure val scenario0: Scenario =
    { event: "merge_group", docsOnly: false, draft: false, dispatchQuint: false, due: true,
      ci: "success", check: "skipped", fastGates: "success", docsCheck: "skipped",
      fullCheck: false, itfMbtRan: false, quintPrChecksNeeded: false, quintPrChecksRan: false,
      changes: "success", shouldRun: true, fullNeeded: true, verifyPr: "skipped", verifyFull: "skipped",
      leanShouldRun: true, leanVerify: "success",
      mgPreflight: "success", mgTests: "success", shard1: "success", shard2: "success", allAccounted: true }
  // 1: merge_group docs-only path
  pure val scenario1: Scenario =
    { event: "merge_group", docsOnly: true, draft: false, dispatchQuint: false, due: false,
      ci: "success", check: "skipped", fastGates: "skipped", docsCheck: "success",
      fullCheck: false, itfMbtRan: false, quintPrChecksNeeded: false, quintPrChecksRan: false,
      changes: "success", shouldRun: false, fullNeeded: false, verifyPr: "skipped", verifyFull: "skipped",
      leanShouldRun: false, leanVerify: "skipped",
      mgPreflight: "skipped", mgTests: "skipped", shard1: "skipped", shard2: "skipped", allAccounted: false }
  // 2: merge_group fails closed when the preflight fails although the tests beside it passed
  pure val scenario2: Scenario =
    { event: "merge_group", docsOnly: false, draft: false, dispatchQuint: false, due: true,
      ci: "success", check: "skipped", fastGates: "success", docsCheck: "skipped",
      fullCheck: false, itfMbtRan: false, quintPrChecksNeeded: false, quintPrChecksRan: false,
      changes: "success", shouldRun: true, fullNeeded: false, verifyPr: "skipped", verifyFull: "skipped",
      leanShouldRun: false, leanVerify: "skipped",
      mgPreflight: "failure", mgTests: "success", shard1: "success", shard2: "success", allAccounted: true }
  // 3: merge_group fails closed when Quint Verify unexpectedly ran or failed
  pure val scenario3: Scenario =
    { event: "merge_group", docsOnly: false, draft: false, dispatchQuint: false, due: true,
      ci: "success", check: "skipped", fastGates: "success", docsCheck: "skipped",
      fullCheck: false, itfMbtRan: false, quintPrChecksNeeded: false, quintPrChecksRan: false,
      changes: "success", shouldRun: true, fullNeeded: true, verifyPr: "failure", verifyFull: "skipped",
      leanShouldRun: false, leanVerify: "skipped",
      mgPreflight: "success", mgTests: "success", shard1: "success", shard2: "success", allAccounted: true }
  // 4: pull_request ready happy path (all shards, cached ITF MBT, quint-pr-checks, Quint Verify & Lean pass)
  pure val scenario4: Scenario =
    { event: "pull_request", docsOnly: false, draft: false, dispatchQuint: false, due: true,
      ci: "success", check: "success", fastGates: "success", docsCheck: "skipped",
      fullCheck: true, itfMbtRan: true, quintPrChecksNeeded: true, quintPrChecksRan: true,
      changes: "success", shouldRun: true, fullNeeded: true, verifyPr: "success", verifyFull: "success",
      leanShouldRun: true, leanVerify: "success",
      mgPreflight: "skipped", mgTests: "skipped", shard1: "success", shard2: "success", allAccounted: true }
  // 5: pull_request ready fails closed if itf-mbt or quint-pr-checks skipped or shard 2 skipped (negative control)
  pure val scenario5: Scenario =
    { event: "pull_request", docsOnly: false, draft: false, dispatchQuint: false, due: true,
      ci: "success", check: "success", fastGates: "success", docsCheck: "skipped",
      fullCheck: true, itfMbtRan: false, quintPrChecksNeeded: true, quintPrChecksRan: false,
      changes: "success", shouldRun: true, fullNeeded: true, verifyPr: "skipped", verifyFull: "skipped",
      leanShouldRun: true, leanVerify: "skipped",
      mgPreflight: "skipped", mgTests: "skipped", shard1: "success", shard2: "skipped", allAccounted: false }
  // 6: pull_request draft skips heavy jobs and passes
  pure val scenario6: Scenario =
    { event: "pull_request", docsOnly: false, draft: true, dispatchQuint: false, due: true,
      ci: "success", check: "skipped", fastGates: "success", docsCheck: "skipped",
      fullCheck: false, itfMbtRan: false, quintPrChecksNeeded: false, quintPrChecksRan: false,
      changes: "success", shouldRun: true, fullNeeded: true, verifyPr: "skipped", verifyFull: "skipped",
      leanShouldRun: true, leanVerify: "skipped",
      mgPreflight: "skipped", mgTests: "skipped", shard1: "skipped", shard2: "skipped", allAccounted: false }
  // 7: push_main starts no CI Quint, only main-smoke.yml (#1217), then Quint Net (#2219)
  pure val scenario7: Scenario =
    { event: "push_main", docsOnly: false, draft: false, dispatchQuint: false, due: true,
      ci: "success", check: "success", fastGates: "success", docsCheck: "skipped",
      fullCheck: true, itfMbtRan: false, quintPrChecksNeeded: false, quintPrChecksRan: false,
      changes: "success", shouldRun: true, fullNeeded: true, verifyPr: "skipped", verifyFull: "skipped",
      leanShouldRun: true, leanVerify: "success",
      mgPreflight: "skipped", mgTests: "skipped", shard1: "success", shard2: "success", allAccounted: true }
  // 8: schedule runs weekly Quint Verify Full and the hourly CI with every Quint part, then Quint Net (#1217)
  pure val scenario8: Scenario =
    { event: "schedule", docsOnly: false, draft: false, dispatchQuint: false, due: true,
      ci: "skipped", check: "skipped", fastGates: "skipped", docsCheck: "skipped",
      fullCheck: false, itfMbtRan: false, quintPrChecksNeeded: false, quintPrChecksRan: false,
      changes: "skipped", shouldRun: false, fullNeeded: false, verifyPr: "skipped", verifyFull: "skipped",
      leanShouldRun: false, leanVerify: "skipped",
      mgPreflight: "skipped", mgTests: "skipped", shard1: "success", shard2: "success", allAccounted: true }
  // 9: workflow_dispatch with quint enabled runs both ci quint and schedule full
  pure val scenario9: Scenario =
    { event: "workflow_dispatch", docsOnly: false, draft: false, dispatchQuint: true, due: false,
      ci: "success", check: "skipped", fastGates: "skipped", docsCheck: "skipped",
      fullCheck: false, itfMbtRan: false, quintPrChecksNeeded: false, quintPrChecksRan: false,
      changes: "skipped", shouldRun: false, fullNeeded: false, verifyPr: "skipped", verifyFull: "skipped",
      leanShouldRun: false, leanVerify: "skipped",
      mgPreflight: "skipped", mgTests: "skipped", shard1: "skipped", shard2: "skipped", allAccounted: false }

  pure val scenarios: List[Scenario] = [
    scenario0, scenario1, scenario2, scenario3, scenario4,
    scenario5, scenario6, scenario7, scenario8, scenario9
  ]

  // Only a pull_request has a Draft (#1889): with change detection passed and both Quint Verify
  // jobs skipped, a merge group passes and every event other than a pull_request or a merge group
  // fails, whether or not draft is set and whether or not a PR shard should run.
  run quintGateIgnoresDraftOutsidePullRequestTest =
    init.then(apply(scenarios[7].with("draft", true), true, "quint", "success"))
      .expect(lastEvent == "push_main" and lastQuintGate == "fail"
        and scenarios.indices().forall(i => Set(true, false).forall(draft => Set(true, false).forall(shard => {
          val s = scenarios[i].with("draft", draft).with("changes", "success").with("shouldRun", shard)
            .with("verifyPr", "skipped").with("verifyFull", "skipped")
          s.event == "pull_request" or quintVerifyGate(s) == (if (s.event == "merge_group") "pass" else "fail")
        }))))

  action init = all {
    index' = 0,
    lastEvent' = "merge_group",
    lastCiQuintRuns' = false,
    lastCiItfMbtRuns' = false,
    lastQvRuns' = false,
    lastScheduleFull' = false,
    lastTestsRun' = false,
    lastShardsComplete' = false,
    lastFraktorGate' = "pass",
    lastQuintGate' = "pass",
    lastLeanGate' = "pass",
    lastDownstreamRecord' = false,
    lastDownstreamNet' = false,
    lastMain' = false,
    lastSource' = "other",
    delivery' = empty,
    lastConclusion' = "success",
    lastReport' = false,
    lastDownstreamReadiness' = false,
    net' = { issues: causeSet.mapBy(c => 0), last: Set() },
    lastFailed' = Set(),
  }

  type Eval = {
    event: str,
    ciQuintRuns: bool,
    ciItfMbtRuns: bool,
    qvRuns: bool,
    scheduleFull: bool,
    testsRun: bool,
    shardsComplete: bool,
    fraktorGate: str,
    quintGate: str,
    leanGate: str,
    downstreamRecord: bool,
    downstreamNet: bool,
    downstreamReadiness: bool,
  }

  pure def evalScenario(s: Scenario): Eval = {
    event: s.event,
    ciQuintRuns: ciQuintRuns(s.event, s.dispatchQuint),
    ciItfMbtRuns: ciItfMbtRuns(s.event, s.docsOnly, s.draft),
    qvRuns: qvPrRuns(s.event, s.due, s.draft),
    scheduleFull: qvScheduleFullRuns(s.event),
    testsRun: mergeGroupTestsRun(s.event, s.docsOnly),
    shardsComplete: nextestShardsComplete(s.shard1, s.shard2, s.allAccounted),
    fraktorGate: fraktorCiGate(s),
    quintGate: quintVerifyGate(s),
    leanGate: leanVerifyGate(s),
    downstreamRecord: downstreamTriggered("quint_result_record", s.event),
    downstreamNet: downstreamTriggered("quint_net", s.event),
    downstreamReadiness: downstreamTriggered("pr_readiness", s.event),
  }

  pure val eval0: Eval = evalScenario(scenario0)
  pure val eval1: Eval = evalScenario(scenario1)
  pure val eval2: Eval = evalScenario(scenario2)
  pure val eval3: Eval = evalScenario(scenario3)
  pure val eval4: Eval = evalScenario(scenario4)
  pure val eval5: Eval = evalScenario(scenario5)
  pure val eval6: Eval = evalScenario(scenario6)
  pure val eval7: Eval = evalScenario(scenario7)
  pure val eval8: Eval = evalScenario(scenario8)
  pure val eval9: Eval = evalScenario(scenario9)

  pure def evalAt(idx: int): Eval =
    if (idx == 0) eval0
    else if (idx == 1) eval1
    else if (idx == 2) eval2
    else if (idx == 3) eval3
    else if (idx == 4) eval4
    else if (idx == 5) eval5
    else if (idx == 6) eval6
    else if (idx == 7) eval7
    else if (idx == 8) eval8
    else eval9

  action fire(ev: Eval, main: bool, source: str, result: str, failed: Set[str]): bool = all {
    index' = index + 1,
    lastEvent' = ev.event,
    lastMain' = main,
    lastSource' = source,
    delivery' = advance(delivery),
    lastConclusion' = result,
    lastReport' = report(ev.event, main, eligible(source), result),
    lastCiQuintRuns' = ev.ciQuintRuns,
    lastCiItfMbtRuns' = ev.ciItfMbtRuns,
    lastQvRuns' = ev.qvRuns,
    lastScheduleFull' = ev.scheduleFull,
    lastTestsRun' = ev.testsRun,
    lastShardsComplete' = ev.shardsComplete,
    lastFraktorGate' = ev.fraktorGate,
    lastQuintGate' = ev.quintGate,
    lastLeanGate' = ev.leanGate,
    lastDownstreamRecord' = ev.downstreamRecord,
    lastDownstreamNet' = ev.downstreamNet,
    lastDownstreamReadiness' = ev.downstreamReadiness,
    net' = publish(net, if (ev.downstreamNet and main and result == "failure") causes(result, failed)
      else Set()),
    lastFailed' = failed,
  }

  action apply(s: Scenario, main: bool, source: str, result: str): bool = fire(evalScenario(s), main, source, result, Set())

  action step = {
    nondet idx = 0.to(9).oneOf()
    nondet main = Bool.oneOf()
    nondet source = sourceSet.oneOf()
    nondet result = outcomeSet.oneOf()
    nondet failed = failedSets.oneOf()
    fire(evalAt(idx), main, source, result, failed)
  }

  // After the 20 deliveries: Main Smoke fails, the hourly CI fails for the same cause, a run fails
  // with no failed job, a push run is superseded, check fails alone, and a run is cancelled after a
  // job failed (#2219). Then the documentation deployment fails on a push, on the daily run and on
  // a manual run, for one cause (#2241).
  pure val mainRuns = [
    { idx: 7, source: "quint", result: "failure", failed: Set("check-tests", "check") },
    { idx: 8, source: "quint", result: "failure", failed: Set("check-tests", "check") },
    { idx: 8, source: "quint", result: "failure", failed: Set() },
    { idx: 7, source: "quint", result: "cancelled", failed: Set() },
    { idx: 7, source: "quint", result: "failure", failed: Set("check") },
    { idx: 7, source: "quint", result: "cancelled", failed: Set("check-tests", "check") },
    { idx: 7, source: "deploy", result: "failure", failed: Set("Deploy to Cloudflare Pages") },
    { idx: 8, source: "deploy", result: "failure", failed: Set("Deploy to Cloudflare Pages") },
    { idx: 9, source: "deploy", result: "failure", failed: Set("Deploy to Cloudflare Pages") },
  ]

  // One choice each: the replay reads its inputs from the choices in the trace.
  action replay = {
    val late = index >= 20
    val delivered = mainRuns[if (late) (index - 20) % 9 else 0]
    nondet idx = Set(if (late) delivered.idx else if (index < 10) index else 9).oneOf()
    nondet main = Set(index != 13).oneOf()
    nondet source = Set(if (late) delivered.source else if (index < 14) "quint" else sources[(index - 13) % 7]).oneOf()
    nondet result = Set(if (late) delivered.result else if (index < 14) outcomes[(index + 3) % 4] else "failure").oneOf()
    nondet failed = Set(if (late) delivered.failed else Set("quint (specs)")).oneOf()
    fire(evalAt(idx), main, source, result, failed)
  }

  run reportsDispatchTest = init.then(apply(scenarios[9], true, "quint", "failure")).expect(lastDownstreamNet and lastReport)
  run isolatesPrTest = init.then(apply(scenarios[4], true, "quint", "failure")).expect(not(lastDownstreamNet) and not(lastReport))

  // A merge group has no Draft: draft must not change the Lean Verify Gate verdict (#1880).
  run mergeGroupLeanGateIgnoresDraftTest =
    init.then(apply(scenarios[0].with("draft", true).with("leanVerify", "skipped"), true, "quint", "success"))
      .expect(lastEvent == "merge_group" and lastLeanGate == "fail"
        and scenarios.indices().forall(i => scenarios[i].event != "merge_group"
          or leanVerifyGate(scenarios[i].with("draft", true)) == leanVerifyGate(scenarios[i])))

  run retryTest = init.then(replay).then(replay).then(replay).then(replay).then(replay)
    .then(replay).then(replay)
    .expect(delivery.receipts == 1 and delivery.latest == "queued" and delivery.trigger == "human")

  run rejectHumanDispatchTest = init.expect(not(watchAllowed(delivery.with("actor", "human"))))

  // A merge group has no Draft: draft must not change the Fraktor CI Gate verdict (#1803).
  run mergeGroupGateIgnoresDraftTest = init.then(apply(scenarios[2].with("draft", true), true, "quint", "success"))
    .expect(lastEvent == "merge_group" and lastFraktorGate == "fail"
      and scenarios.indices().forall(i => scenarios[i].event != "merge_group"
        or fraktorCiGate(scenarios[i].with("draft", true)) == fraktorCiGate(scenarios[i])))

  // The tests start beside the preflight, and their success never makes up for its failure.
  run preflightFailureFailsGateBesidePassedTestsTest =
    init.then(apply(scenarios[2], true, "quint", "success"))
      .expect(lastEvent == "merge_group" and lastTestsRun and lastShardsComplete and lastFraktorGate == "fail")

  // Whatever the three parallel jobs end as, and even if the workflow result misses it, the gate
  // passes only when all of them succeeded, the tests with every shard.
  run mergeGroupGateRequiresEveryParallelJobTest =
    init.then(apply(scenarios[0], true, "quint", "success"))
      .expect(lastFraktorGate == "pass"
        and outcomeSet.forall(preflight => outcomeSet.forall(fast => outcomeSet.powerset().forall(shards =>
          fraktorCiGate({ ...scenario0, mgPreflight: preflight, fastGates: fast, mgTests: mergeGroupTestsResult(shards) })
            == (if (preflight == "success" and fast == "success" and shards == Set("success")) "pass" else "fail")))))

  // The tests start beside fast-gates, while a fast-gates failure still fails Fraktor CI Gate
  // closed (#2151).
  run fastGatesFailureStillFailsGateTest =
    init.then(apply(scenarios[0].with("fastGates", "failure"), true, "quint", "success"))
      .expect(lastEvent == "merge_group" and lastTestsRun and lastFraktorGate == "fail")

  // Nextest shard completeness rejects a skipped shard (#2070).
  run skippedShardFailsCompletenessTest =
    init.then(apply(scenarios[5], true, "quint", "success"))
      .expect(not(lastShardsComplete))

  // Ready non-docs pull_request runs itf-mbt (never legacy quint) and Fraktor CI Gate fails closed
  // unless ITF_MBT_RAN=true; schedule and workflow_dispatch keep live quint (#2879 Phase 3).
  run prItfMbtCutoverFailClosedTest =
    init.then(apply(scenario4, true, "quint", "success"))
      .expect(and {
        not(lastCiQuintRuns),
        lastCiItfMbtRuns,
        lastFraktorGate == "pass",
        fraktorCiGate(scenario4.with("itfMbtRan", false)) == "fail",
        fraktorCiGate(scenario4.with("quintPrChecksNeeded", true).with("quintPrChecksRan", false)) == "fail",
        fraktorCiGate(scenario4.with("quintPrChecksNeeded", false).with("quintPrChecksRan", false)) == "pass",
        fraktorCiGate(scenario4.with("check", "failure")) == "fail",
        fraktorCiGate(scenario4.with("fastGates", "skipped")) == "fail",
        fraktorCiGate(scenario4.with("fullCheck", false)) == "fail",
        not(ciItfMbtRuns("pull_request", true, false)),
        not(ciItfMbtRuns("pull_request", false, true)),
        not(ciItfMbtRuns("schedule", false, false)),
        not(ciItfMbtRuns("workflow_dispatch", false, false)),
        not(ciItfMbtRuns("merge_group", false, false)),
        not(ciItfMbtRuns("push_main", false, false)),
        ciQuintRuns("schedule", false),
        ciQuintRuns("workflow_dispatch", true),
        not(ciQuintRuns("pull_request", false)),
        not(ciQuintRuns("merge_group", false)),
        not(ciQuintRuns("push_main", false)),
      })

  val safe = and {
    index > 0 implies (delivery.launches == 1 and delivery.url == "17"),
    index == 2 implies delivery.phase == "handoffFailed",
    index == 3 implies delivery.phase == "retry",
    index == 4 implies delivery.phase == "watchFailed",
    index >= 5 implies (delivery.actor == "bot" and delivery.trigger == "human"),
    index >= 6 implies (delivery.first == "failure" and delivery.latest == "queued" and not(delivery.callback)),
    delivery.receipts == (if (index >= 7) 1 else 0),
    lastDownstreamNet == Set("push_main", "schedule", "workflow_dispatch").contains(lastEvent),
    lastReport == (lastEvent == "workflow_dispatch" and lastMain
      and (lastSource == "quint" or lastSource == "ci")
      and (lastConclusion == "failure" or lastConclusion == "cancelled")),
    lastEvent == "merge_group" implies (not(lastCiQuintRuns) and not(lastQvRuns) and not(lastScheduleFull)),
    lastEvent == "merge_group" implies (not(lastDownstreamRecord) and not(lastDownstreamNet) and not(lastDownstreamReadiness)),
    lastEvent == "push_main" implies (not(lastCiQuintRuns) and not(lastDownstreamRecord)),
    lastEvent == "schedule" implies (lastScheduleFull and lastCiQuintRuns and lastDownstreamNet),
    // Every failed run of main is reported.
    (lastDownstreamNet and lastMain and lastConclusion == "failure") implies net.last != Set(),
    // Every failed job of a failed run of main is reported; check may be left to check-tests.
    (lastDownstreamNet and lastMain and lastConclusion == "failure") implies
      lastFailed.forall(job => net.last.contains(job) or (job == "check" and net.last.contains("check-tests"))),
    // Only a failed run of main is reported. A cancelled one tells nothing, whatever its jobs did (#2235).
    // Timeouts and recovered issues are in boundary/quint_net_recovery_boundary.qnt.
    net.last != Set() implies (lastDownstreamNet and lastMain and lastConclusion == "failure"),
    // The run itself is reported only when it failed and no job explains the failure.
    net.last.contains("run") implies (lastConclusion == "failure" and lastFailed == Set()),
    // A failure that check only repeats is one cause.
    not(Set("check", "check-tests").subseteq(net.last)),
    // Every reported cause has an open issue, and no cause has two.
    causeSet.forall(c => net.issues.get(c) <= 1 and (net.last.contains(c) implies net.issues.get(c) == 1)),
  }
}
