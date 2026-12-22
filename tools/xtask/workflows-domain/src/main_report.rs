// SPDX-License-Identifier: Apache-2.0
//! How a failed run of each workflow is noticed when no pull request shows it (#2235).
//!
//! Every file in `.github/workflows` has one row, and `xtask check-workflows` fails when one has
//! none. A run for a pull request is outside the table, because its own check shows the failure.
//! Modelled in `tools/xtask/specs/main_report.qnt` and proved in `tools/lean/MainReport.lean`.

/// How the rows of one workflow name disagree with the workflow files.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum RowFault {
  /// The workflow file has no row.
  NoRow,
  /// A row names a workflow file that does not exist.
  NoFile,
  /// The workflow file, or one of its jobs, has more than one row.
  Repeated,
}

/// Compares one workflow name with the table: whether its file exists, how many rows are about the
/// whole workflow, and the most rows that one of its jobs has.
pub fn row_fault(file_exists: bool, rows: usize, job_rows: usize) -> Option<RowFault> {
  match (file_exists, rows, job_rows) {
    | (true, 0, _) => Some(RowFault::NoRow),
    | (true, 1, 0 | 1) | (false, 0, 0) => None,
    | (true, ..) => Some(RowFault::Repeated),
    | (false, ..) => Some(RowFault::NoFile),
  }
}

/// Who notices a failed run that gets no report of its own.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum NoticedBy {
  /// `quint-net.yml` already opens an issue when such a run ends (#2219).
  QuintNet,
  /// `CI Success` waits for the workflow, also in a merge group. The pull request shows the red
  /// check, or leaves the merge queue.
  RequiredCheck,
  /// The workflow runs only for a pull request, which shows the red check. A merge group does not
  /// wait for it, so it must not run there.
  PullRequest,
  /// The workflow starts only by hand. GitHub notifies the person who started it.
  Starter,
  /// The workflow runs for a pull request or by hand, so one of the two reasons above holds.
  PullRequestOrStarter,
}

impl NoticedBy {
  /// The triggers that a workflow with this reason can have. A new trigger can start runs that
  /// nobody notices, so `xtask check-workflows` then asks for a new decision.
  pub const fn triggers(self) -> &'static [&'static str] {
    match self {
      // Quint Net reads the runs on `main` of a schedule, of a push and by hand, and those that Heavy
      // Dispatch starts.
      | Self::QuintNet => &["pull_request", "push", "schedule", "workflow_call", "workflow_dispatch"],
      | Self::RequiredCheck => &["merge_group", "pull_request"],
      | Self::PullRequest => &["pull_request", "pull_request_review", "pull_request_review_comment"],
      | Self::Starter => &["workflow_dispatch"],
      | Self::PullRequestOrStarter => {
        &["pull_request", "pull_request_review", "pull_request_review_comment", "workflow_dispatch"]
      },
    }
  }
}

/// What happens after a failed run.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum FailureReport {
  /// Every failed run is reported.
  Each,
  /// Reported once failures repeat: the next run does the same work again.
  Streak,
  /// Not reported, because someone notices it in another way.
  Not(NoticedBy),
}

/// The decision for one workflow, or for one job that differs from its workflow.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ReportRow {
  /// File name in `.github/workflows`.
  pub workflow: &'static str,
  /// The job this row is about, or `None` for the workflow.
  pub job:      Option<&'static str>,
  /// What happens after a failed run.
  pub report:   FailureReport,
}

const fn row(workflow: &'static str, report: FailureReport) -> ReportRow {
  ReportRow { workflow, job: None, report }
}

const fn job_row(workflow: &'static str, job: &'static str, report: FailureReport) -> ReportRow {
  ReportRow { workflow, job: Some(job), report }
}

/// The decision for every workflow, by file name.
pub const REPORT_ROWS: [ReportRow; 45] = [
  row("bench-actor-compare.yml", FailureReport::Each),
  // A merge group does not wait for it, so its failure there leaves no trace on the pull request.
  row("bug-pr-mbt.yml", FailureReport::Each),
  row("cargo-mutants.yml", FailureReport::Not(NoticedBy::Starter)),
  row("ci-success.yml", FailureReport::Streak),
  // Quint Net hears of a run that Heavy Dispatch starts only through the jobs `dispatch` and
  // `notify-ci`, so these have rows of their own.
  row("ci.yml", FailureReport::Not(NoticedBy::QuintNet)),
  row("claude-review.yml", FailureReport::Not(NoticedBy::PullRequest)),
  row("codeql.yml", FailureReport::Each),
  row("codspeed.yml", FailureReport::Each),
  row("docs-ci.yml", FailureReport::Each),
  row("docs-deploy.yml", FailureReport::Not(NoticedBy::QuintNet)),
  row("draft-ready.yml", FailureReport::Streak),
  row("fuzz.yml", FailureReport::Each),
  row("heavy-dispatch.yml", FailureReport::Streak),
  // The run that they start or announce does not come again, and its failure would go unnoticed.
  job_row("heavy-dispatch.yml", "dispatch", FailureReport::Each),
  job_row("heavy-dispatch.yml", "notify-ci", FailureReport::Each),
  job_row("heavy-dispatch.yml", "notify-quint", FailureReport::Each),
  row("ignored-tests.yml", FailureReport::Each),
  row("issue-labeler.yml", FailureReport::Streak),
  row("labeler.yml", FailureReport::Streak),
  row("lean-clean-check.yml", FailureReport::Each),
  row("lean-verify.yml", FailureReport::Each),
  row("ledger-domain-differential.yml", FailureReport::Not(NoticedBy::PullRequestOrStarter)),
  row("lib-bump-version.yml", FailureReport::Each),
  // A workflow pushes the release tag, so no person is sure to be notified.
  row("lib-release.yml", FailureReport::Each),
  row("line-count.yml", FailureReport::Each),
  row("linux-coverage.yml", FailureReport::Each),
  row("main-pr-ci.yml", FailureReport::Not(NoticedBy::RequiredCheck)),
  row("main-smoke.yml", FailureReport::Not(NoticedBy::QuintNet)),
  // It runs only for a merge group, which does not wait for it.
  row("merge-group-sweep.yml", FailureReport::Streak),
  row("merge-line.yml", FailureReport::Streak),
  row("mq-concurrency.yml", FailureReport::Streak),
  row("per-crate-check.yml", FailureReport::Each),
  row("pr-readiness-tests.yml", FailureReport::Each),
  row("pr-readiness.yml", FailureReport::Streak),
  row("pr-review-signal.yml", FailureReport::Not(NoticedBy::PullRequest)),
  row("quint-net.yml", FailureReport::Each),
  row("quint-result-record.yml", FailureReport::Streak),
  row("quint-verify-pr.yml", FailureReport::Not(NoticedBy::PullRequest)),
  // As for `ci.yml`, with the job `notify-quint`.
  row("quint-verify.yml", FailureReport::Not(NoticedBy::QuintNet)),
  row("requirements-trace-daily.yml", FailureReport::Each),
  // A merge group does not wait for it either.
  row("requirements-trace.yml", FailureReport::Each),
  row("scorecard.yml", FailureReport::Each),
  row("security.yml", FailureReport::Each),
  row("sonarqube-cloud.yml", FailureReport::Each),
  row("spec-port-gaps.yml", FailureReport::Each),
];
