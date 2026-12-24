// SPDX-License-Identifier: Apache-2.0
// spec-kind: boundary
/// Completeness model for the consolidated `kernel-no-std` short-checks job (#2187).
///
/// Four short Linux checks (`kernel-no-std`, `execution-host-link-check`, `embedded-link-check`,
/// `condition-one-coverage`) share one `fraktor-pr` job. Each check runs only when selected,
/// continues when an earlier check fails, and a final completeness gate fails the job whenever any
/// selected check's step did not end in `"success"` or any unselected step ended in `"failure"` or
/// `"cancelled"`.
module short_checks {
  type Selection = {
    kernelNoStd: bool,
    executionHostLink: bool,
    embeddedLink: bool,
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
    conditionOne: str,
  }

  type CheckCase = {
    sel: Selection,
    out: Outcomes,
  }

  pure def jobRuns(sel: Selection): bool =
    sel.kernelNoStd or sel.executionHostLink or sel.embeddedLink or sel.conditionOne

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
    else if (sel.conditionOne and not(isSuccess(out.coverageBuild))) "coverage-build-incomplete"
    else if (not(sel.conditionOne) and isUnselectedFault(out.coverageBuild)) "unexpected-step-failure"
    else if (sel.conditionOne and not(isSuccess(out.conditionOne))) "condition-one-incomplete"
    else if (not(sel.conditionOne) and isUnselectedFault(out.conditionOne)) "unexpected-step-failure"
    else "pass"

  pure val allSelected: Selection = {
    kernelNoStd: true,
    executionHostLink: true,
    embeddedLink: true,
    conditionOne: true,
  }

  pure val noneSelected: Selection = {
    kernelNoStd: false,
    executionHostLink: false,
    embeddedLink: false,
    conditionOne: false,
  }

  pure val allSuccess: Outcomes = {
    kernelNoStdTests: "success",
    kernelTestHost: "success",
    kernelBlockingTests: "success",
    kernelMbtReplays: "success",
    executionHostLink: "success",
    embeddedLink: "success",
    coverageBuild: "success",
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
    conditionOne: "skipped",
  }

  pure val cases: List[CheckCase] = [
    // 0: all selected and all succeeded -> pass
    { sel: allSelected, out: allSuccess },
    // 1: only embedded-link selected, rest skipped -> pass
    { sel: noneSelected.with("embeddedLink", true), out: allSkipped.with("embeddedLink", "success") },
    // 2: kernel-no-std selected, one step skipped -> kernel-no-std-incomplete
    { sel: allSelected, out: allSuccess.with("kernelBlockingTests", "skipped") },
    // 3: execution-host-link selected, failed -> execution-host-link-incomplete
    { sel: allSelected, out: allSuccess.with("executionHostLink", "failure") },
    // 4: embedded-link selected, skipped -> embedded-link-incomplete
    { sel: allSelected, out: allSuccess.with("embeddedLink", "skipped") },
    // 5: condition-one selected, coverage build failed -> coverage-build-incomplete
    {
      sel: noneSelected.with("conditionOne", true),
      out: allSkipped.with("coverageBuild", "failure"),
    },
    // 6: condition-one selected, missing -> condition-one-incomplete
    { sel: allSelected, out: allSuccess.with("conditionOne", "missing") },
    // 7: embedded-link unselected, failed -> unexpected-step-failure
    {
      sel: noneSelected.with("executionHostLink", true),
      out: allSkipped.with("executionHostLink", "success").with("embeddedLink", "failure"),
    },
    // 8: condition-one unselected, coverage build cancelled -> unexpected-step-failure
    {
      sel: noneSelected.with("embeddedLink", true),
      out: allSkipped.with("embeddedLink", "success").with("coverageBuild", "cancelled"),
    },
    // 9: kernel-no-std selected, kernelNoStdTests failed -> kernel-no-std-incomplete
    { sel: allSelected, out: allSuccess.with("kernelNoStdTests", "failure") },
    // 10: kernel-no-std selected, kernelTestHost skipped -> kernel-no-std-incomplete
    { sel: allSelected, out: allSuccess.with("kernelTestHost", "skipped") },
    // 11: kernel-no-std selected, kernelMbtReplays cancelled -> kernel-no-std-incomplete
    { sel: allSelected, out: allSuccess.with("kernelMbtReplays", "cancelled") },
    // 12: only condition-one selected, coverage build skipped -> coverage-build-incomplete
    {
      sel: noneSelected.with("conditionOne", true),
      out: allSkipped.with("coverageBuild", "skipped").with("conditionOne", "success"),
    },
    // 13: only condition-one selected, coverage build and condition-one succeeded -> pass
    {
      sel: noneSelected.with("conditionOne", true),
      out: allSkipped.with("coverageBuild", "success").with("conditionOne", "success"),
    },
  ]

  var index: int
  var currentSelection: Selection
  var currentOutcomes: Outcomes
  var currentVerdict: str

  action visit(i: int): bool = all {
    index' = i,
    currentSelection' = cases[i].sel,
    currentOutcomes' = cases[i].out,
    currentVerdict' = verdict(cases[i].sel, cases[i].out),
  }

  action init = visit(0)
  action step = visit((index + 1) % cases.length())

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
      and (if (currentSelection.conditionOne) isSuccess(currentOutcomes.coverageBuild)
           else not(isUnselectedFault(currentOutcomes.coverageBuild)))
      and (if (currentSelection.conditionOne) isSuccess(currentOutcomes.conditionOne)
           else not(isUnselectedFault(currentOutcomes.conditionOne)))
    )

  run allCasesTest =
    init.expect(currentVerdict == "pass")
      .then(step).expect(currentVerdict == "pass")
      .then(step).expect(currentVerdict == "kernel-no-std-incomplete")
      .then(step).expect(currentVerdict == "execution-host-link-incomplete")
      .then(step).expect(currentVerdict == "embedded-link-incomplete")
      .then(step).expect(currentVerdict == "coverage-build-incomplete")
      .then(step).expect(currentVerdict == "condition-one-incomplete")
      .then(step).expect(currentVerdict == "unexpected-step-failure")
      .then(step).expect(currentVerdict == "unexpected-step-failure")
      .then(step).expect(currentVerdict == "kernel-no-std-incomplete")
      .then(step).expect(currentVerdict == "kernel-no-std-incomplete")
      .then(step).expect(currentVerdict == "kernel-no-std-incomplete")
      .then(step).expect(currentVerdict == "coverage-build-incomplete")
      .then(step).expect(currentVerdict == "pass")
}
