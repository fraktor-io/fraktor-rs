// SPDX-License-Identifier: Apache-2.0
use std::{fs, path::Path};

use tempfile::TempDir;
use workflows_domain::main_report::{FailureReport, NoticedBy, ReportRow, REPORT_ROWS};

use super::check_rows;

fn repo_workflows() -> std::path::PathBuf {
  Path::new(env!("CARGO_MANIFEST_DIR")).join("../../..").join(".github/workflows")
}

fn listed(workflow: &'static str) -> ReportRow {
  ReportRow { workflow, job: None, report: FailureReport::Each }
}

fn dir_with(files: &[&str]) -> TempDir {
  let dir = TempDir::new().unwrap();
  for file in files {
    fs::write(dir.path().join(file), "name: Probe\njobs: {a: {}, b: {}}\n").unwrap();
  }
  dir
}

fn error(dir: &Path, rows: &[ReportRow]) -> String {
  check_rows(dir, rows).unwrap_err().to_string()
}

#[test]
fn every_workflow_of_the_repository_has_one_row() {
  assert_eq!(check_rows(&repo_workflows(), &REPORT_ROWS).map_err(|error| error.to_string()), Ok(()));
}

#[test]
fn removing_any_row_fails_with_its_file_name() {
  for (index, removed) in REPORT_ROWS.iter().enumerate().filter(|(_, row)| row.job.is_none()) {
    let mut rows = REPORT_ROWS.to_vec();
    rows.remove(index);
    assert_eq!(
      error(&repo_workflows(), &rows),
      format!(
        "{}: the workflow has no row; add one that says how a failed run is noticed \
         (tools/xtask/workflows-domain/src/main_report.rs, #2235)",
        removed.workflow
      )
    );
  }
}

#[test]
fn a_new_workflow_without_a_row_fails_with_its_file_name() {
  for file in ["new.yml", "new.yaml"] {
    let dir = dir_with(&["listed.yml", file]);
    let message = error(dir.path(), &[listed("listed.yml")]);
    assert!(message.starts_with(&format!("{file}: the workflow has no row;")), "{message}");
  }
}

#[test]
fn every_fault_is_named_at_once() {
  let dir = dir_with(&["new.yml", "twice.yml", "README.md"]);
  let message = error(dir.path(), &[listed("gone.yml"), listed("twice.yml"), listed("twice.yml")]);
  let faults: Vec<&str> = message.lines().map(|line| line.split(';').next().unwrap()).collect();
  assert_eq!(faults, [
    "gone.yml: a row names this workflow, but the file does not exist",
    "new.yml: the workflow has no row",
    "twice.yml: the workflow has more than one row",
  ]);
}

fn job(workflow: &'static str, name: &'static str) -> ReportRow {
  ReportRow { job: Some(name), ..listed(workflow) }
}

#[test]
fn a_row_for_one_job_does_not_replace_the_row_of_its_workflow() {
  let dir = dir_with(&["net.yml"]);
  let message = error(dir.path(), &[job("net.yml", "a")]);
  assert!(message.starts_with("net.yml: the workflow has no row;"), "{message}");
  assert!(check_rows(dir.path(), &[listed("net.yml"), job("net.yml", "a"), job("net.yml", "b")]).is_ok());
}

#[test]
fn a_row_for_a_job_of_a_missing_workflow_fails_with_its_file_name() {
  let dir = dir_with(&["net.yml"]);
  let message = error(dir.path(), &[listed("net.yml"), job("old-net.yml", "a")]);
  assert!(message.starts_with("old-net.yml: a row names this workflow, but the file does not exist;"), "{message}");
}

#[test]
fn two_rows_for_the_same_job_fail_with_the_file_name() {
  let dir = dir_with(&["net.yml"]);
  let message = error(dir.path(), &[listed("net.yml"), job("net.yml", "a"), job("net.yml", "b"), job("net.yml", "a")]);
  assert!(message.starts_with("net.yml: the job `a` has more than one row;"), "{message}");
}

#[test]
fn a_row_for_a_job_that_the_workflow_does_not_have_fails_with_both_names() {
  let dir = dir_with(&["net.yml"]);
  let message = error(dir.path(), &[listed("net.yml"), job("net.yml", "a"), job("net.yml", "old")]);
  assert!(message.starts_with("net.yml: a row names the job `old`, but the workflow has no such job;"), "{message}");
}

/// The first fault of a workflow named `Probe` with these triggers, whose row gives `by` as reason.
fn trigger_fault(on: &str, by: NoticedBy) -> Option<String> {
  let dir = dir_with(&["quint-net.yml"]);
  fs::write(dir.path().join("quint-net.yml"), "on: {workflow_run: {workflows: [CI]}}\n").unwrap();
  fs::write(dir.path().join("probe.yml"), format!("name: Probe\non: {on}\n")).unwrap();
  let row = ReportRow { report: FailureReport::Not(by), ..listed("probe.yml") };
  let fault = check_rows(dir.path(), &[listed("quint-net.yml"), row]).err()?.to_string();
  Some(fault.strip_prefix("probe.yml: ").unwrap().split(['(', ';']).next().unwrap().trim_end().to_owned())
}

#[test]
fn a_new_trigger_asks_for_a_new_decision() {
  let uncovered =
    |by: &str, trigger: &str| Some(format!("the row says that {by} notices a failed run, which does not cover the trigger `{trigger}`"));
  for (on, by, fault) in [
    ("workflow_dispatch", NoticedBy::Starter, None),
    ("[workflow_dispatch, schedule]", NoticedBy::Starter, uncovered("Starter", "schedule")),
    ("{pull_request: {}, merge_group: {}}", NoticedBy::RequiredCheck, None),
    // No pull request shows the failure of a merge group that nothing waits for.
    ("{pull_request: {}, merge_group: {}}", NoticedBy::PullRequest, uncovered("PullRequest", "merge_group")),
    ("[pull_request, merge_group]", NoticedBy::PullRequestOrStarter, uncovered("PullRequestOrStarter", "merge_group")),
    ("{pull_request: {}, push: {branches: [main]}}", NoticedBy::PullRequest, uncovered("PullRequest", "push")),
    ("[pull_request, workflow_dispatch]", NoticedBy::PullRequestOrStarter, None),
    ("[pull_request, schedule]", NoticedBy::PullRequestOrStarter, uncovered("PullRequestOrStarter", "schedule")),
    ("[schedule, repository_dispatch]", NoticedBy::QuintNet, uncovered("QuintNet", "repository_dispatch")),
    (
      "[schedule]",
      NoticedBy::QuintNet,
      Some("the row names Quint Net, but `quint-net.yml` does not watch this workflow".into()),
    ),
    ("", NoticedBy::Starter, Some("the workflow has no trigger that the check can read".into())),
  ] {
    assert_eq!(trigger_fault(on, by), fault, "{on}");
  }
}
