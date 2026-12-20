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
    quintRan: bool,
    quintSpecs: bool,
    changes: str,
    shouldRun: bool,
    fullNeeded: bool,
    verifyPr: str,
    verifyFull: str,
    leanShouldRun: bool,
    leanVerify: str
  }

  var index: int
  var lastEvent: str
  var lastCiQuintRuns: bool
  var lastQvRuns: bool
  var lastScheduleFull: bool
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
  pure def eligible(source: str): bool = and {
    source != "actor", source != "trigger",
    source == "ci" or (Set("quint", "actor", "trigger", "title", "full").contains(source) and source != "title" and source != "full")
  }

  pure val empty = { phase: "idle", launches: 0, url: "", callback: false, first: "pending", latest: "pending", receipts: 0,
    actor: "bot", trigger: "bot" }
  pure def watchAllowed(d) = d.actor == "bot"
  pure def advance(d) =
    if (d.phase == "idle") d.with("phase", "launch").with("launches", d.launches + 1).with("url", "17")
    else if (d.phase == "launch") d.with("phase", "handoffFailed")
    else if (d.phase == "handoffFailed") d.with("phase", "retry")
    else if (d.phase == "retry") d.with("phase", "watchFailed")
    else if (d.phase == "watchFailed") d.with("phase", "humanRetry").with("trigger", "human")
    else if (d.phase == "humanRetry" and watchAllowed(d)) d.with("phase", "poll").with("first", "failure").with("latest", "queued")
    else if (d.phase == "poll" and d.first == "failure" and not(d.callback))
      d.with("phase", "reported").with("receipts", d.receipts + 1)
    else d
  var lastConclusion: str

  pure def report(event: str, main: bool, trusted: bool, conclusion: str): bool =
    event == "workflow_dispatch" and main and trusted and (conclusion == "failure" or conclusion == "cancelled")

  pure val outcomes = ["failure", "cancelled", "success", "skipped"]

  var lastDownstreamReadiness: bool

  pure def ciQuintRuns(event: str, docsOnly: bool, draft: bool, dispatchQuint: bool): bool =
    if (event == "pull_request") (not(docsOnly) and not(draft))
    else if (event == "merge_group") false
    else if (event == "push_main") false
    else if (event == "workflow_dispatch") dispatchQuint
    else if (event == "schedule") true
    else false

  pure def qvPrRuns(event: str, due: bool, draft: bool): bool =
    if (event == "pull_request") (due and not(draft))
    else false

  pure def qvScheduleFullRuns(event: str): bool =
    event == "schedule" or event == "workflow_dispatch"

  pure def downstreamTriggered(workflow: str, upstreamEvent: str): bool =
    if (workflow == "quint_result_record") upstreamEvent == "pull_request"
    else if (workflow == "quint_net") (upstreamEvent == "schedule" or upstreamEvent == "workflow_dispatch")
    else false

  pure def fraktorCiGate(s: Scenario): str =
    if (s.event != "pull_request" and s.event != "merge_group") "fail"
    else if (s.docsOnly) (if (s.ci == "success" and s.docsCheck == "success") "pass" else "fail")
    else if (s.event == "pull_request" and s.draft) (if (s.ci == "success" and s.fastGates == "success") "pass" else "fail")
    else if (s.ci != "success" or s.check != "success" or s.fastGates != "success" or not(s.fullCheck)) "fail"
    else if (s.event == "merge_group") "pass"
    else if (s.quintRan and s.quintSpecs) "pass"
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

  pure val scenarios: List[Scenario] = [
    // 0: merge_group happy path (Quint skipped, core & Lean pass -> all 3 gates pass)
    { event: "merge_group", docsOnly: false, draft: false, dispatchQuint: false, due: true,
      ci: "success", check: "success", fastGates: "success", docsCheck: "skipped",
      fullCheck: true, quintRan: false, quintSpecs: false,
      changes: "success", shouldRun: true, fullNeeded: true, verifyPr: "skipped", verifyFull: "skipped",
      leanShouldRun: true, leanVerify: "success" },
    // 1: merge_group docs-only path
    { event: "merge_group", docsOnly: true, draft: false, dispatchQuint: false, due: false,
      ci: "success", check: "skipped", fastGates: "skipped", docsCheck: "success",
      fullCheck: false, quintRan: false, quintSpecs: false,
      changes: "success", shouldRun: false, fullNeeded: false, verifyPr: "skipped", verifyFull: "skipped",
      leanShouldRun: false, leanVerify: "skipped" },
    // 2: merge_group fails closed when check or fast-gates skipped
    { event: "merge_group", docsOnly: false, draft: false, dispatchQuint: false, due: true,
      ci: "success", check: "skipped", fastGates: "success", docsCheck: "skipped",
      fullCheck: false, quintRan: false, quintSpecs: false,
      changes: "success", shouldRun: true, fullNeeded: false, verifyPr: "skipped", verifyFull: "skipped",
      leanShouldRun: false, leanVerify: "skipped" },
    // 3: merge_group fails closed when Quint Verify unexpectedly ran or failed
    { event: "merge_group", docsOnly: false, draft: false, dispatchQuint: false, due: true,
      ci: "success", check: "success", fastGates: "success", docsCheck: "skipped",
      fullCheck: true, quintRan: false, quintSpecs: false,
      changes: "success", shouldRun: true, fullNeeded: true, verifyPr: "failure", verifyFull: "skipped",
      leanShouldRun: false, leanVerify: "skipped" },
    // 4: pull_request ready happy path (all Quint & Lean pass)
    { event: "pull_request", docsOnly: false, draft: false, dispatchQuint: false, due: true,
      ci: "success", check: "success", fastGates: "success", docsCheck: "skipped",
      fullCheck: true, quintRan: true, quintSpecs: true,
      changes: "success", shouldRun: true, fullNeeded: true, verifyPr: "success", verifyFull: "success",
      leanShouldRun: true, leanVerify: "success" },
    // 5: pull_request ready fails closed if Quint skipped (negative control)
    { event: "pull_request", docsOnly: false, draft: false, dispatchQuint: false, due: true,
      ci: "success", check: "success", fastGates: "success", docsCheck: "skipped",
      fullCheck: true, quintRan: false, quintSpecs: false,
      changes: "success", shouldRun: true, fullNeeded: true, verifyPr: "skipped", verifyFull: "skipped",
      leanShouldRun: true, leanVerify: "skipped" },
    // 6: pull_request draft skips heavy jobs and passes
    { event: "pull_request", docsOnly: false, draft: true, dispatchQuint: false, due: true,
      ci: "success", check: "skipped", fastGates: "success", docsCheck: "skipped",
      fullCheck: false, quintRan: false, quintSpecs: false,
      changes: "success", shouldRun: true, fullNeeded: true, verifyPr: "skipped", verifyFull: "skipped",
      leanShouldRun: true, leanVerify: "skipped" },
    // 7: push_main starts no CI Quint and no downstream; only main-smoke.yml runs (#1217)
    { event: "push_main", docsOnly: false, draft: false, dispatchQuint: false, due: true,
      ci: "success", check: "success", fastGates: "success", docsCheck: "skipped",
      fullCheck: true, quintRan: true, quintSpecs: true,
      changes: "success", shouldRun: true, fullNeeded: true, verifyPr: "skipped", verifyFull: "skipped",
      leanShouldRun: true, leanVerify: "success" },
    // 8: schedule runs weekly Quint Verify Full and the hourly CI with every Quint part, then Quint Net (#1217)
    { event: "schedule", docsOnly: false, draft: false, dispatchQuint: false, due: true,
      ci: "skipped", check: "skipped", fastGates: "skipped", docsCheck: "skipped",
      fullCheck: false, quintRan: false, quintSpecs: false,
      changes: "skipped", shouldRun: false, fullNeeded: false, verifyPr: "skipped", verifyFull: "skipped",
      leanShouldRun: false, leanVerify: "skipped" },
    // 9: workflow_dispatch with quint enabled runs both ci quint and schedule full
    { event: "workflow_dispatch", docsOnly: false, draft: false, dispatchQuint: true, due: false,
      ci: "success", check: "skipped", fastGates: "skipped", docsCheck: "skipped",
      fullCheck: false, quintRan: true, quintSpecs: true,
      changes: "skipped", shouldRun: false, fullNeeded: false, verifyPr: "skipped", verifyFull: "skipped",
      leanShouldRun: false, leanVerify: "skipped" }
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
    lastQvRuns' = false,
    lastScheduleFull' = false,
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
  }

  action apply(s: Scenario, main: bool, source: str, result: str): bool = all {
    index' = index + 1,
    lastEvent' = s.event,
    lastMain' = main,
    lastSource' = source,
    delivery' = advance(delivery),
    lastConclusion' = result,
    lastReport' = report(s.event, main, eligible(source), result),
    lastCiQuintRuns' = ciQuintRuns(s.event, s.docsOnly, s.draft, s.dispatchQuint),
    lastQvRuns' = qvPrRuns(s.event, s.due, s.draft),
    lastScheduleFull' = qvScheduleFullRuns(s.event),
    lastFraktorGate' = fraktorCiGate(s),
    lastQuintGate' = quintVerifyGate(s),
    lastLeanGate' = leanVerifyGate(s),
    lastDownstreamRecord' = downstreamTriggered("quint_result_record", s.event),
    lastDownstreamNet' = downstreamTriggered("quint_net", s.event),
    lastDownstreamReadiness' = downstreamTriggered("pr_readiness", s.event),
  }

  action step = {
    nondet idx = 0.to(scenarios.length() - 1).oneOf()
    nondet main = Bool.oneOf()
    nondet source = sources.indices().oneOf()
    nondet result = outcomes.indices().oneOf()
    apply(scenarios[idx], main, sources[source], outcomes[result])
  }

  action replay = apply(scenarios[if (index < 10) index else 9], index != 13, if (index < 14) "quint" else sources[(index - 13) % 7],
    if (index < 14) outcomes[(index + 3) % 4] else "failure")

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

  val safe = and {
    index > 0 implies (delivery.launches == 1 and delivery.url == "17"),
    index == 2 implies delivery.phase == "handoffFailed",
    index == 3 implies delivery.phase == "retry",
    index == 4 implies delivery.phase == "watchFailed",
    index >= 5 implies (delivery.actor == "bot" and delivery.trigger == "human"),
    index >= 6 implies (delivery.first == "failure" and delivery.latest == "queued" and not(delivery.callback)),
    delivery.receipts == (if (index >= 7) 1 else 0),
    lastDownstreamNet == (lastEvent == "schedule" or lastEvent == "workflow_dispatch"),
    lastReport == (lastDownstreamNet and lastEvent != "schedule" and lastMain and Set("quint", "ci").contains(lastSource)
      and Set("failure", "cancelled").contains(lastConclusion)),
    lastEvent == "merge_group" implies (not(lastCiQuintRuns) and not(lastQvRuns) and not(lastScheduleFull)),
    lastEvent == "merge_group" implies (not(lastDownstreamRecord) and not(lastDownstreamNet) and not(lastDownstreamReadiness)),
    lastEvent == "push_main" implies (not(lastCiQuintRuns) and not(lastDownstreamNet) and not(lastDownstreamRecord)),
    lastEvent == "schedule" implies (lastScheduleFull and lastCiQuintRuns and lastDownstreamNet),
  }
}
