// SPDX-License-Identifier: Apache-2.0
//! Pure `#![no_std]` completeness decision for the consolidated `kernel-no-std` short-checks job (#2187).
//!
//! Extracted to Lean 4 via Charon/Aeneas (`tools/lean/targets/WorkflowsPolicy.json`) and proved in
//! `tools/lean/tooling/WorkflowsPolicy.lean`.

/// Outcome of one workflow step as reported by GitHub Actions `steps.<id>.outcome`.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum StepOutcome {
  Success,
  Failure,
  Cancelled,
  Skipped,
  Missing,
}

/// Which of the five short checks `pr-ci-jobs` selected for the run.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ShortCheckSelection {
  pub kernel_no_std:       bool,
  pub execution_host_link: bool,
  pub embedded_link:       bool,
  pub fsm_timer_scan:      bool,
  pub condition_one:       bool,
}

/// Recorded outcomes of the checked steps inside the consolidated `kernel-no-std` job.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ShortCheckOutcomes {
  pub kernel_no_std_tests:   StepOutcome,
  pub kernel_test_host:      StepOutcome,
  pub kernel_blocking_tests: StepOutcome,
  pub kernel_mbt_replays:    StepOutcome,
  pub execution_host_link:   StepOutcome,
  pub embedded_link:         StepOutcome,
  pub coverage_build:        StepOutcome,
  pub fsm_timer_scan:        StepOutcome,
  pub condition_one:         StepOutcome,
}

/// Verdict of the final completeness step of `kernel-no-std`.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ShortChecksVerdict {
  Pass,
  KernelNoStdIncomplete,
  ExecutionHostLinkIncomplete,
  EmbeddedLinkIncomplete,
  CoverageBuildIncomplete,
  FsmTimerScanIncomplete,
  ConditionOneIncomplete,
  UnexpectedStepFailure,
}

/// Whether the consolidated `kernel-no-std` job should run for `sel`.
pub fn short_checks_job_runs(sel: ShortCheckSelection) -> bool {
  sel.kernel_no_std || sel.execution_host_link || sel.embedded_link || sel.fsm_timer_scan || sel.condition_one
}

/// Whether the shared coverage test binary build step is needed for `sel`.
pub fn coverage_build_needed(sel: ShortCheckSelection) -> bool {
  sel.fsm_timer_scan || sel.condition_one
}

/// Evaluate a single step against whether its check was selected.
pub fn check_step_outcome(
  selected: bool,
  outcome: StepOutcome,
  incomplete: ShortChecksVerdict,
) -> Option<ShortChecksVerdict> {
  if selected {
    match outcome {
      | StepOutcome::Success => None,
      | StepOutcome::Failure | StepOutcome::Cancelled | StepOutcome::Skipped | StepOutcome::Missing => Some(incomplete),
    }
  } else {
    match outcome {
      | StepOutcome::Failure | StepOutcome::Cancelled => Some(ShortChecksVerdict::UnexpectedStepFailure),
      | StepOutcome::Success | StepOutcome::Skipped | StepOutcome::Missing => None,
    }
  }
}

/// Check that every selected short check's required steps ended with `Success`, and no unselected
/// step ended with `Failure` or `Cancelled`.
pub fn short_checks_complete(sel: ShortCheckSelection, out: ShortCheckOutcomes) -> ShortChecksVerdict {
  if let Some(v) = check_step_outcome(sel.kernel_no_std, out.kernel_no_std_tests, ShortChecksVerdict::KernelNoStdIncomplete) {
    return v;
  }
  if let Some(v) = check_step_outcome(sel.kernel_no_std, out.kernel_test_host, ShortChecksVerdict::KernelNoStdIncomplete) {
    return v;
  }
  if let Some(v) = check_step_outcome(sel.kernel_no_std, out.kernel_blocking_tests, ShortChecksVerdict::KernelNoStdIncomplete) {
    return v;
  }
  if let Some(v) = check_step_outcome(sel.kernel_no_std, out.kernel_mbt_replays, ShortChecksVerdict::KernelNoStdIncomplete) {
    return v;
  }
  if let Some(v) = check_step_outcome(sel.execution_host_link, out.execution_host_link, ShortChecksVerdict::ExecutionHostLinkIncomplete) {
    return v;
  }
  if let Some(v) = check_step_outcome(sel.embedded_link, out.embedded_link, ShortChecksVerdict::EmbeddedLinkIncomplete) {
    return v;
  }
  if let Some(v) = check_step_outcome(coverage_build_needed(sel), out.coverage_build, ShortChecksVerdict::CoverageBuildIncomplete) {
    return v;
  }
  if let Some(v) = check_step_outcome(sel.fsm_timer_scan, out.fsm_timer_scan, ShortChecksVerdict::FsmTimerScanIncomplete) {
    return v;
  }
  if let Some(v) = check_step_outcome(sel.condition_one, out.condition_one, ShortChecksVerdict::ConditionOneIncomplete) {
    return v;
  }
  ShortChecksVerdict::Pass
}
