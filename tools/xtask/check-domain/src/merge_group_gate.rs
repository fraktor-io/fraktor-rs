// SPDX-License-Identifier: Apache-2.0

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum TriggerEvent {
  PullRequest,
  MergeGroup,
  PushMain,
  WorkflowDispatch,
  Schedule,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum JobOutcome {
  Success,
  Failure,
  Cancelled,
  Skipped,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum GateVerdict {
  Pass,
  Fail,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum DownstreamWorkflow {
  QuintResultRecord,
  QuintNet,
  PrReadiness,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum PrQuintMbtMode {
  On,
  Off,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct FraktorGateInput {
  pub event:                        TriggerEvent,
  pub docs_only:                    bool,
  pub draft:                        bool,
  pub ci_result:                    JobOutcome,
  pub check_result:                 JobOutcome,
  pub fast_gates_result:            JobOutcome,
  pub docs_check_result:            JobOutcome,
  pub full_check:                   bool,
  pub quint_ran:                    bool,
  pub quint_specs_valid:            bool,
  pub pr_quint_mbt_mode:            PrQuintMbtMode,
  pub merge_group_preflight_result: JobOutcome,
  pub merge_group_tests_result:     JobOutcome,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct QuintVerifyGateInput {
  pub event: TriggerEvent,
  pub draft: bool,
  pub changes_result: JobOutcome,
  pub should_run: bool,
  pub full_needed: bool,
  pub verify_pr_result: JobOutcome,
  pub verify_full_result: JobOutcome,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct LeanVerifyGateInput {
  pub event: TriggerEvent,
  pub draft: bool,
  pub changes_result: JobOutcome,
  pub should_run: bool,
  pub verify_result: JobOutcome,
}

pub fn ci_quint_runs(
  event: TriggerEvent,
  docs_only: bool,
  draft: bool,
  dispatch_runs_quint: bool,
  pr_quint_mbt_mode: PrQuintMbtMode,
) -> bool {
  match event {
    | TriggerEvent::PullRequest => !docs_only && !draft && matches!(pr_quint_mbt_mode, PrQuintMbtMode::On),
    | TriggerEvent::MergeGroup => false,
    // ci.yml runs every Quint part on its hourly schedule, not on a push to main (#1217).
    | TriggerEvent::PushMain => false,
    | TriggerEvent::WorkflowDispatch => dispatch_runs_quint,
    | TriggerEvent::Schedule => true,
  }
}

pub fn quint_verify_pr_runs(event: TriggerEvent, due: bool, draft: bool) -> bool {
  match event {
    | TriggerEvent::PullRequest => due && !draft,
    | TriggerEvent::MergeGroup | TriggerEvent::PushMain | TriggerEvent::WorkflowDispatch | TriggerEvent::Schedule => {
      false
    },
  }
}

pub fn quint_verify_full_schedule_runs(event: TriggerEvent) -> bool {
  matches!(event, TriggerEvent::Schedule | TriggerEvent::WorkflowDispatch)
}

pub fn downstream_workflow_run_triggered(workflow: DownstreamWorkflow, upstream_event: TriggerEvent) -> bool {
  match workflow {
    | DownstreamWorkflow::QuintResultRecord => matches!(upstream_event, TriggerEvent::PullRequest),
    | DownstreamWorkflow::QuintNet => {
      matches!(upstream_event, TriggerEvent::PushMain | TriggerEvent::Schedule | TriggerEvent::WorkflowDispatch)
    },
    | DownstreamWorkflow::PrReadiness => false,
  }
}

/// The direct handoff from Heavy Dispatch only covers its own runs. The workflow_run
/// path also handles scheduled and manual runs.
pub fn report_hourly_quint(event: TriggerEvent, main: bool, trusted: bool, outcome: JobOutcome) -> bool {
  matches!(event, TriggerEvent::WorkflowDispatch)
    && main
    && trusted
    && matches!(outcome, JobOutcome::Failure | JobOutcome::Cancelled)
}

/// `merge-group-tests` starts on every non-docs-only `merge_group`, beside `fast-gates` and
/// `merge-group-preflight`, and waits for neither (#2070, #2151). So the tests can succeed in a
/// group whose preflight failed, and only `fraktor_ci_gate`, which requires all three, stops it.
pub fn merge_group_tests_run(event: TriggerEvent, docs_only: bool) -> bool {
  matches!(event, TriggerEvent::MergeGroup) && !docs_only
}

/// Sharded nextest execution is complete only when every shard succeeded and
/// every expected workspace test was accounted for across the merged shard receipts (#2070).
pub fn nextest_shards_complete(shard1: JobOutcome, shard2: JobOutcome, all_tests_accounted: bool) -> bool {
  matches!(shard1, JobOutcome::Success) && matches!(shard2, JobOutcome::Success) && all_tests_accounted
}

pub fn fraktor_ci_gate(input: FraktorGateInput) -> GateVerdict {
  if !matches!(input.event, TriggerEvent::PullRequest | TriggerEvent::MergeGroup) {
    return GateVerdict::Fail;
  }
  if input.docs_only {
    return if matches!(input.ci_result, JobOutcome::Success) && matches!(input.docs_check_result, JobOutcome::Success) {
      GateVerdict::Pass
    } else {
      GateVerdict::Fail
    };
  }
  if matches!(input.event, TriggerEvent::MergeGroup) {
    return if matches!(input.ci_result, JobOutcome::Success)
      && matches!(input.fast_gates_result, JobOutcome::Success)
      && matches!(input.merge_group_preflight_result, JobOutcome::Success)
      && matches!(input.merge_group_tests_result, JobOutcome::Success)
    {
      GateVerdict::Pass
    } else {
      GateVerdict::Fail
    };
  }
  if input.draft {
    return if matches!(input.ci_result, JobOutcome::Success) && matches!(input.fast_gates_result, JobOutcome::Success) {
      GateVerdict::Pass
    } else {
      GateVerdict::Fail
    };
  }
  let core_ok = matches!(input.ci_result, JobOutcome::Success)
    && matches!(input.check_result, JobOutcome::Success)
    && matches!(input.fast_gates_result, JobOutcome::Success)
    && input.full_check;
  if !core_ok {
    return GateVerdict::Fail;
  }
  let quint_ran_ok = input.quint_ran || matches!(input.pr_quint_mbt_mode, PrQuintMbtMode::Off);
  if quint_ran_ok && input.quint_specs_valid {
    GateVerdict::Pass
  } else {
    GateVerdict::Fail
  }
}

pub fn quint_verify_gate(input: QuintVerifyGateInput) -> GateVerdict {
  if !matches!(input.event, TriggerEvent::PullRequest | TriggerEvent::MergeGroup) {
    return GateVerdict::Fail;
  }
  if !matches!(input.changes_result, JobOutcome::Success) {
    return GateVerdict::Fail;
  }
  if matches!(input.event, TriggerEvent::MergeGroup) {
    return if matches!(input.verify_pr_result, JobOutcome::Skipped)
      && matches!(input.verify_full_result, JobOutcome::Skipped)
    {
      GateVerdict::Pass
    } else {
      GateVerdict::Fail
    };
  }
  if input.draft && (input.should_run || input.full_needed) {
    return if matches!(input.verify_pr_result, JobOutcome::Skipped)
      && matches!(input.verify_full_result, JobOutcome::Skipped)
    {
      GateVerdict::Pass
    } else {
      GateVerdict::Fail
    };
  }
  let pr_ok = if input.should_run {
    matches!(input.verify_pr_result, JobOutcome::Success)
  } else {
    matches!(input.verify_pr_result, JobOutcome::Success | JobOutcome::Skipped)
  };
  let full_ok = if input.full_needed {
    matches!(input.verify_full_result, JobOutcome::Success)
  } else {
    matches!(input.verify_full_result, JobOutcome::Success | JobOutcome::Skipped)
  };
  if pr_ok && full_ok {
    GateVerdict::Pass
  } else {
    GateVerdict::Fail
  }
}

pub fn lean_verify_gate(input: LeanVerifyGateInput) -> GateVerdict {
  if !matches!(input.event, TriggerEvent::PullRequest | TriggerEvent::MergeGroup) {
    return GateVerdict::Fail;
  }
  if !matches!(input.changes_result, JobOutcome::Success) {
    return GateVerdict::Fail;
  }
  if matches!(input.event, TriggerEvent::PullRequest) && input.draft && input.should_run {
    return if matches!(input.verify_result, JobOutcome::Skipped) { GateVerdict::Pass } else { GateVerdict::Fail };
  }
  let ok = if input.should_run {
    matches!(input.verify_result, JobOutcome::Success)
  } else {
    matches!(input.verify_result, JobOutcome::Success | JobOutcome::Skipped)
  };
  if ok {
    GateVerdict::Pass
  } else {
    GateVerdict::Fail
  }
}

/// Only the first attempt can hold the notification open.
pub fn wait_for_first(first: bool, completed: bool) -> bool {
  first && !completed
}

/// Named and full Quint runs share the title but do not run an hourly shard.
pub fn hourly_source(
  ci: bool,
  ci_title: bool,
  quint: bool,
  quint_title: bool,
  shard: bool,
  actor: bool,
  trigger: bool,
) -> bool {
  actor && trigger && ((ci && ci_title) || (quint && quint_title && shard))
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum IssueAction {
  Skip,
  Comment,
  Open,
}

/// A job that only repeats the result of its lanes is not a second cause (#2219).
pub fn reports_job(failed: bool, repeats_lanes: bool, lane_failed: bool) -> bool {
  failed && !(repeats_lanes && lane_failed)
}

/// A failed run without a job to blame is reported itself, so it never ends in silence (#2219).
pub fn reports_run(run_failed: bool, job_reported: bool) -> bool {
  run_failed && !job_reported
}

/// One attempt posts a cause once, and an open issue of that cause collects later attempts.
pub fn issue_action(attempt_reported: bool, issue_open: bool) -> IssueAction {
  if attempt_reported {
    IssueAction::Skip
  } else if issue_open {
    IssueAction::Comment
  } else {
    IssueAction::Open
  }
}
