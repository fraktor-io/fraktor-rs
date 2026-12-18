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
    else if (workflow == "quint_net") upstreamEvent == "schedule"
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
    lastDownstreamReadiness' = false,
  }

  action apply(s: Scenario): bool = all {
    index' = index + 1,
    lastEvent' = s.event,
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
    apply(scenarios[idx])
  }

  action replay = apply(scenarios[index % scenarios.length()])

  val safe = and {
    lastEvent == "merge_group" implies (not(lastCiQuintRuns) and not(lastQvRuns) and not(lastScheduleFull)),
    lastEvent == "merge_group" implies (not(lastDownstreamRecord) and not(lastDownstreamNet) and not(lastDownstreamReadiness)),
    lastEvent == "push_main" implies (not(lastCiQuintRuns) and not(lastDownstreamNet) and not(lastDownstreamRecord)),
    lastEvent == "schedule" implies (lastScheduleFull and lastCiQuintRuns and lastDownstreamNet),
  }
}
