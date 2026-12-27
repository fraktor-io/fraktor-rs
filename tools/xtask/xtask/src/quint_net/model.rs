// SPDX-License-Identifier: Apache-2.0
//! Domain types and constants for `xtask quint-net publish` (#1786, #2117).

use std::path::PathBuf;

use check_domain::merge_group_gate::RunOrder;

pub(super) const SWITCH_FILE: &str = "scripts/ci_quint_parts.py";
pub(super) const NET_PARTS: [&str; 8] = [
  "quint (specs)",
  "quint (fixtures)",
  "quint (mutants)",
  "quint (mbt)",
  "Quint Verify (hourly)",
  "Quint Verify (Full)",
  "Quint Full specs",
  "quint-parts",
];
/// The job of `docs-deploy.yml` that receives no credentials and does not contact Cloudflare.
pub(super) const DEPLOY_BUILD_JOB: &str = "Build and verify the site";
/// The jobs of `docs-deploy.yml` and the cause of a run without a failed job. `quint_net_test.rs`
/// compares them with the workflow, because an unknown name would get the text of a CI failure
/// (#2241).
pub(super) const DEPLOY_JOBS: [&str; 3] = [DEPLOY_BUILD_JOB, "Deploy to Cloudflare Pages", "Docs deploy workflow run"];
/// `check` in `ci.yml` fails whenever one of its `check-*` lanes does.
pub(super) const LANE_SUMMARY_JOB: &str = "check";
pub(super) const LANE_PREFIX: &str = "check-";
pub(super) const RUN_CAUSE_SUFFIX: &str = " workflow run";
pub(super) const SWITCHED_PARTS: [&str; 3] = ["quint (specs)", "quint (fixtures)", "quint (mutants)"];
pub(super) const LABELS: [&str; 3] = ["bug", "severity:major", "ci"];
pub(super) const MILESTONE: &str = "Foundation: Crate Architecture, CI, Verification & Docs";
pub(super) const ANNOTATION_TIMEOUT_SECONDS: u64 = 15;
pub(super) const GITHUB_ACTIONS_USER_ID: u64 = 41_898_282;

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub(super) enum Outcome {
  Failure,
  Timeout,
}

impl Outcome {
  pub(super) fn as_str(self) -> &'static str {
    match self {
      | Self::Failure => "failure",
      | Self::Timeout => "timeout",
    }
  }

  pub(super) fn parse(raw: &str) -> Option<Self> {
    match raw {
      | "failure" => Some(Self::Failure),
      | "timeout" => Some(Self::Timeout),
      | _ => None,
    }
  }
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub(super) struct JobResult {
  pub(super) name: String,
  pub(super) outcome: Outcome,
}

impl JobResult {
  pub(super) fn new(name: impl Into<String>, outcome: Outcome) -> Self {
    Self { name: name.into(), outcome }
  }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct WorkflowJob {
  pub(super) id: u64,
  pub(super) name: String,
  pub(super) conclusion: Option<String>,
  pub(super) runner_id: Option<u64>,
  pub(super) started_at: Option<String>,
  pub(super) completed_at: Option<String>,
}

/// One attempt of a run. The run list of GitHub shows the latest attempt, with the creation time of the
/// run. GitHub gives an attempt that is read by its number the creation time of that attempt instead.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct WorkflowRun {
  pub(super) order: RunOrder,
  pub(super) name: String,
  /// The file of the workflow, such as `.github/workflows/fuzz.yml`.
  pub(super) path: String,
  pub(super) conclusion: String,
  pub(super) url: String,
  pub(super) head_sha: String,
  /// Started by a push, a schedule or by hand on `main` of this repository. The branch of a pull
  /// request from a fork can be named `main`, too.
  pub(super) on_main: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct CheckAnnotation {
  pub(super) path: String,
  pub(super) annotation_level: String,
  pub(super) message: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct TrackedIssue {
  pub(super) number: u64,
  pub(super) state: String,
  pub(super) body: String,
  pub(super) comments_count: u64,
  pub(super) is_pull_request: bool,
  pub(super) author_id: Option<u64>,
}

impl TrackedIssue {
  pub(super) fn is_actions_authored(&self) -> bool {
    self.author_id == Some(GITHUB_ACTIONS_USER_ID)
  }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct IssueComment {
  pub(super) body: String,
  pub(super) author_id: Option<u64>,
}

impl IssueComment {
  pub(super) fn is_actions_authored(&self) -> bool {
    self.author_id == Some(GITHUB_ACTIONS_USER_ID)
  }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct PublishConfig {
  pub(super) repo: String,
  pub(super) run_id: u64,
  pub(super) attempt: u32,
  pub(super) run_url: String,
  pub(super) head_sha: String,
  pub(super) root: PathBuf,
  pub(super) step_summary_path: Option<PathBuf>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) enum SummaryStatus {
  Opened(String),
  Commented(String),
  AlreadyReported,
  Failed(String),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct SummaryEntry {
  pub(super) job: JobResult,
  pub(super) status: SummaryStatus,
}
