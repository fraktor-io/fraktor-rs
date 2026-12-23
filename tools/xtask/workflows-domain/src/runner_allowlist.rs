// SPDX-License-Identifier: Apache-2.0
//! GitHub-hosted runner allowlist for workflow jobs outside the runner/event contract (#1814).
//! Modelled in `tools/xtask/specs/workflow_runner_allowlist.qnt` and proved in
//! `tools/lean/tooling/WorkflowRunnerAllowlist.lean`.

/// Classification of one concrete `runs-on` label value.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum HostedRunnerLabel {
  /// `ubuntu-latest`
  UbuntuLatest,
  /// `ubuntu-24.04`
  Ubuntu2404,
  /// `windows-latest`
  WindowsLatest,
  /// `macos-latest`
  MacosLatest,
  /// Any other label (including `self-hosted`, `fraktor-pr`, `fraktor-mq`, `linux`, `fraktor`),
  /// label array, runner-group mapping, or unresolved expression.
  Other,
}

/// Summary of how a workflow job selects its runner, after inspecting YAML and `strategy.matrix`.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum JobRunnerShape {
  /// Reusable workflow call (`uses:` with no `runs-on:`): delegates to the called workflow.
  ReusableWorkflow,
  /// Single scalar `runs-on` label.
  Literal(HostedRunnerLabel),
  /// `${{ matrix.<key> }}` with statically known expansion:
  /// `non_empty` is true iff at least one value was expanded, and `all_hosted` is true iff every
  /// expanded value is an explicitly allowed GitHub-hosted label.
  Matrix { non_empty: bool, all_hosted: bool },
  /// Any other form: label array (`[linux, fraktor, fraktor-pr]`, `[self-hosted, ...]`),
  /// runner-group mapping, dynamic matrix (`fromJSON`), non-matrix expression, or missing
  /// `runs-on`.
  Unresolved,
}

/// Verdict of the GitHub-hosted runner allowlist check.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum RunnerAllowlistVerdict {
  /// Every possible runner for this job is an explicitly allowed GitHub-hosted label
  /// (or the job is a reusable workflow call with no `runs-on`).
  Allowed,
  /// The job may target a self-hosted or unreviewed runner and must fail closed.
  Rejected,
}

/// Whether one classified runner label is in the GitHub-hosted allowlist.
pub fn is_hosted_runner_label(label: HostedRunnerLabel) -> bool {
  matches!(
    label,
    HostedRunnerLabel::UbuntuLatest
      | HostedRunnerLabel::Ubuntu2404
      | HostedRunnerLabel::WindowsLatest
      | HostedRunnerLabel::MacosLatest
  )
}

/// Fold step for checking whether every expanded matrix label is in the GitHub-hosted allowlist.
pub fn fold_matrix_label(all_hosted_so_far: bool, label: HostedRunnerLabel) -> bool {
  all_hosted_so_far && is_hosted_runner_label(label)
}

/// Evaluate whether an uncontracted or unrouted job is guaranteed to run only on explicitly
/// allowed GitHub-hosted runners. Fails closed on any non-hosted label, label array, empty or
/// partially non-hosted matrix, or unresolved expression.
pub fn runner_allowlist_verdict(shape: JobRunnerShape) -> RunnerAllowlistVerdict {
  match shape {
    | JobRunnerShape::ReusableWorkflow => RunnerAllowlistVerdict::Allowed,
    | JobRunnerShape::Literal(label) => {
      if is_hosted_runner_label(label) {
        RunnerAllowlistVerdict::Allowed
      } else {
        RunnerAllowlistVerdict::Rejected
      }
    },
    | JobRunnerShape::Matrix { non_empty, all_hosted } => {
      if non_empty && all_hosted {
        RunnerAllowlistVerdict::Allowed
      } else {
        RunnerAllowlistVerdict::Rejected
      }
    },
    | JobRunnerShape::Unresolved => RunnerAllowlistVerdict::Rejected,
  }
}

/// Classify a raw string label into `HostedRunnerLabel`.
pub fn classify_runner_label(raw: &str) -> HostedRunnerLabel {
  match raw {
    | "ubuntu-latest" => HostedRunnerLabel::UbuntuLatest,
    | "ubuntu-24.04" => HostedRunnerLabel::Ubuntu2404,
    | "windows-latest" => HostedRunnerLabel::WindowsLatest,
    // `macos-15-intel` is GitHub's hosted Intel macOS 15 pool (#1971, #2187).
    | "macos-latest" | "macos-15-intel" => HostedRunnerLabel::MacosLatest,
    | _ => HostedRunnerLabel::Other,
  }
}

/// Summarize a slice of statically expanded matrix runner labels into a `JobRunnerShape`.
pub fn evaluate_matrix_labels(labels: &[HostedRunnerLabel]) -> JobRunnerShape {
  if labels.is_empty() {
    return JobRunnerShape::Matrix { non_empty: false, all_hosted: false };
  }
  let mut all_hosted = true;
  let mut index = 0;
  while index < labels.len() {
    all_hosted = fold_matrix_label(all_hosted, labels[index]);
    index += 1;
  }
  JobRunnerShape::Matrix { non_empty: true, all_hosted }
}

/// Convenience boolean wrapper around `runner_allowlist_verdict`.
pub fn is_github_hosted_allowed(shape: JobRunnerShape) -> bool {
  matches!(runner_allowlist_verdict(shape), RunnerAllowlistVerdict::Allowed)
}

#[cfg(test)]
mod tests {
  use super::*;

  #[test]
  fn hosted_labels_are_allowed_and_self_hosted_labels_are_rejected() {
    for raw in ["ubuntu-latest", "ubuntu-24.04", "windows-latest", "macos-latest", "macos-15-intel"] {
      let label = classify_runner_label(raw);
      assert!(is_hosted_runner_label(label), "{raw} should be hosted");
      assert_eq!(runner_allowlist_verdict(JobRunnerShape::Literal(label)), RunnerAllowlistVerdict::Allowed);
    }
    for raw in ["fraktor-pr", "fraktor-mq", "self-hosted", "linux", "fraktor", "ubuntu-22.04", ""] {
      let label = classify_runner_label(raw);
      assert!(!is_hosted_runner_label(label), "{raw} should not be hosted");
      assert_eq!(runner_allowlist_verdict(JobRunnerShape::Literal(label)), RunnerAllowlistVerdict::Rejected);
    }
  }

  #[test]
  fn matrix_requires_non_empty_all_hosted_labels() {
    assert_eq!(runner_allowlist_verdict(evaluate_matrix_labels(&[])), RunnerAllowlistVerdict::Rejected);
    assert_eq!(
      runner_allowlist_verdict(evaluate_matrix_labels(&[
        HostedRunnerLabel::UbuntuLatest,
        HostedRunnerLabel::MacosLatest,
      ])),
      RunnerAllowlistVerdict::Allowed
    );
    assert_eq!(
      runner_allowlist_verdict(evaluate_matrix_labels(&[HostedRunnerLabel::UbuntuLatest, HostedRunnerLabel::Other])),
      RunnerAllowlistVerdict::Rejected
    );
  }

  #[test]
  fn unresolved_is_rejected_and_reusable_workflow_is_allowed() {
    assert_eq!(runner_allowlist_verdict(JobRunnerShape::Unresolved), RunnerAllowlistVerdict::Rejected);
    assert_eq!(runner_allowlist_verdict(JobRunnerShape::ReusableWorkflow), RunnerAllowlistVerdict::Allowed);
  }
}
