// SPDX-License-Identifier: Apache-2.0
// spec-kind: boundary
/// Completeness model for the consolidated `kernel-no-std` short-checks job (#2187).
///
/// Five short Linux checks (`kernel-no-std`, `execution-host-link-check`, `embedded-link-check`,
/// `fsm-timer-scan-coverage`, `condition-one-coverage`) share one `fraktor-pr` job. Each check
/// runs only when selected, continues when an earlier check fails, and a final completeness gate
/// fails the job whenever any selected check's step did not end in `"success"` or any unselected
/// step ended in `"failure"` or `"cancelled"`.
module short_checks {
  type Selection = {
    kernelNoStd: bool,
    executionHostLink: bool,
    embeddedLink: bool,
    fsmTimerScan: bool,
    conditionOne: bool,
  }

  type Outcomes = {
    kernelNoStdTests: str,
    kernelTestHost: str,
    kernelBlockingTests: str,
    kernelMbtReplays: str,
    executionHostLink: str,
    embeddedLink: str,
    coverageBuild: str,
    fsmTimerScan: str,
    conditionOne: str,
  }

  pure def jobRuns(sel: Selection): bool =
    sel.kernelNoStd or sel.executionHostLink or sel.embeddedLink or sel.fsmTimerScan or sel.conditionOne

  pure def coverageBuildNeeded(sel: Selection): bool =
    sel.fsmTimerScan or sel.conditionOne

  pure def isSuccess(outcome: str): bool = outcome == "success"

  pure def isUnselectedFault(outcome: str): bool =
    outcome == "failure" or outcome == "cancelled"

  pure def verdict(sel: Selection, out: Outcomes): str =
    if (sel.kernelNoStd and not (
      isSuccess(out.kernelNoStdTests)
        and isSuccess(out.kernelTestHost)
        and isSuccess(out.kernelBlockingTests)
        and isSuccess(out.kernelMbtReplays)
    )) "kernel-no-std-incomplete"
    else if (not(sel.kernelNoStd) and (
      isUnselectedFault(out.kernelNoStdTests)
        or isUnselectedFault(out.kernelTestHost)
        or isUnselectedFault(out.kernelBlockingTests)
        or isUnselectedFault(out.kernelMbtReplays)
    )) "unexpected-step-failure"
    else if (sel.executionHostLink and not(isSuccess(out.executionHostLink))) "execution-host-link-incomplete"
    else if (not(sel.executionHostLink) and isUnselectedFault(out.executionHostLink)) "unexpected-step-failure"
    else if (sel.embeddedLink and not(isSuccess(out.embeddedLink))) "embedded-link-incomplete"
    else if (not(sel.embeddedLink) and isUnselectedFault(out.embeddedLink)) "unexpected-step-failure"
    else if (coverageBuildNeeded(sel) and not(isSuccess(out.coverageBuild))) "coverage-build-incomplete"
    else if (not(coverageBuildNeeded(sel)) and isUnselectedFault(out.coverageBuild)) "unexpected-step-failure"
    else if (sel.fsmTimerScan and not(isSuccess(out.fsmTimerScan))) "fsm-timer-scan-incomplete"
    else if (not(sel.fsmTimerScan) and isUnselectedFault(out.fsmTimerScan)) "unexpected-step-failure"
    else if (sel.conditionOne and not(isSuccess(out.conditionOne))) "condition-one-incomplete"
    else if (not(sel.conditionOne) and isUnselectedFault(out.conditionOne)) "unexpected-step-failure"
    else "pass"

  pure val allSelected: Selection = {
    kernelNoStd: true,
    executionHostLink: true,
    embeddedLink: true,
    fsmTimerScan: true,
    conditionOne: true,
  }

  pure val allSuccess: Outcomes = {
    kernelNoStdTests: "success",
    kernelTestHost: "success",
    kernelBlockingTests: "success",
    kernelMbtReplays: "success",
    executionHostLink: "success",
    embeddedLink: "success",
    coverageBuild: "success",
    fsmTimerScan: "success",
    conditionOne: "success",
  }

  pure val allSkipped: Outcomes = {
    kernelNoStdTests: "skipped",
    kernelTestHost: "skipped",
    kernelBlockingTests: "skipped",
    kernelMbtReplays: "skipped",
    executionHostLink: "skipped",
    embeddedLink: "skipped",
    coverageBuild: "skipped",
    fsmTimerScan: "skipped",
    conditionOne: "skipped",
  }

  pure val outcomeSpace: Set[str] = Set("success", "failure", "cancelled", "skipped", "missing")

  var currentSelection: Selection
  var currentOutcomes: Outcomes
  var currentVerdict: str

  action init = all {
    currentSelection' = allSelected,
    currentOutcomes' = allSuccess,
    currentVerdict' = verdict(allSelected, allSuccess),
  }

  action evaluateCase(sel: Selection, out: Outcomes): bool = all {
    currentSelection' = sel,
    currentOutcomes' = out,
    currentVerdict' = verdict(sel, out),
  }

  action step = {
    nondet k = oneOf(Set(true, false))
    nondet h = oneOf(Set(true, false))
    nondet e = oneOf(Set(true, false))
    nondet f = oneOf(Set(true, false))
    nondet c = oneOf(Set(true, false))
    nondet oKt = oneOf(outcomeSpace)
    nondet oKh = oneOf(outcomeSpace)
    nondet oKb = oneOf(outcomeSpace)
    nondet oKm = oneOf(outcomeSpace)
    nondet oH = oneOf(outcomeSpace)
    nondet oE = oneOf(outcomeSpace)
    nondet oCb = oneOf(outcomeSpace)
    nondet oF = oneOf(outcomeSpace)
    nondet oC = oneOf(outcomeSpace)
    val sel = {
      kernelNoStd: k,
      executionHostLink: h,
      embeddedLink: e,
      fsmTimerScan: f,
      conditionOne: c,
    }
    val out = {
      kernelNoStdTests: oKt,
      kernelTestHost: oKh,
      kernelBlockingTests: oKb,
      kernelMbtReplays: oKm,
      executionHostLink: oH,
      embeddedLink: oE,
      coverageBuild: oCb,
      fsmTimerScan: oF,
      conditionOne: oC,
    }
    evaluateCase(sel, out)
  }

  /// Safety invariant: "pass" holds iff every selected check succeeded and no unselected step failed/cancelled.
  val invPassMatchesSelection =
    (currentVerdict == "pass") iff (
      (if (currentSelection.kernelNoStd) (
        isSuccess(currentOutcomes.kernelNoStdTests)
          and isSuccess(currentOutcomes.kernelTestHost)
          and isSuccess(currentOutcomes.kernelBlockingTests)
          and isSuccess(currentOutcomes.kernelMbtReplays)
      ) else not (
        isUnselectedFault(currentOutcomes.kernelNoStdTests)
          or isUnselectedFault(currentOutcomes.kernelTestHost)
          or isUnselectedFault(currentOutcomes.kernelBlockingTests)
          or isUnselectedFault(currentOutcomes.kernelMbtReplays)
      ))
      and (if (currentSelection.executionHostLink) isSuccess(currentOutcomes.executionHostLink)
           else not(isUnselectedFault(currentOutcomes.executionHostLink)))
      and (if (currentSelection.embeddedLink) isSuccess(currentOutcomes.embeddedLink)
           else not(isUnselectedFault(currentOutcomes.embeddedLink)))
      and (if (coverageBuildNeeded(currentSelection)) isSuccess(currentOutcomes.coverageBuild)
           else not(isUnselectedFault(currentOutcomes.coverageBuild)))
      and (if (currentSelection.fsmTimerScan) isSuccess(currentOutcomes.fsmTimerScan)
           else not(isUnselectedFault(currentOutcomes.fsmTimerScan)))
      and (if (currentSelection.conditionOne) isSuccess(currentOutcomes.conditionOne)
           else not(isUnselectedFault(currentOutcomes.conditionOne)))
    )

  run allSelectedPassTest =
    init
      .then(evaluateCase(allSelected, allSuccess))
      .then(all { assert(currentVerdict == "pass"), currentSelection' = currentSelection, currentOutcomes' = currentOutcomes, currentVerdict' = currentVerdict })

  run skippedSelectedCheckFailsTest =
    init
      .then(evaluateCase(allSelected, allSuccess.with("embeddedLink", "skipped")))
      .then(all { assert(currentVerdict == "embedded-link-incomplete"), currentSelection' = currentSelection, currentOutcomes' = currentOutcomes, currentVerdict' = currentVerdict })

  run unselectedSkippedDoesNotFailTest =
    init
      .then(evaluateCase(
        { kernelNoStd: false, executionHostLink: false, embeddedLink: true, fsmTimerScan: false, conditionOne: false },
        allSkipped.with("embeddedLink", "success")
      ))
      .then(all { assert(currentVerdict == "pass"), currentSelection' = currentSelection, currentOutcomes' = currentOutcomes, currentVerdict' = currentVerdict })

  run coverageBuildFailureBlocksCoverageChecksTest =
    init
      .then(evaluateCase(
        { kernelNoStd: false, executionHostLink: false, embeddedLink: false, fsmTimerScan: true, conditionOne: true },
        allSkipped.with("coverageBuild", "failure").with("fsmTimerScan", "skipped").with("conditionOne", "skipped")
      ))
      .then(all { assert(currentVerdict == "coverage-build-incomplete"), currentSelection' = currentSelection, currentOutcomes' = currentOutcomes, currentVerdict' = currentVerdict })
}
