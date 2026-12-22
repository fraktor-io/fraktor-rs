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
    fs::write(dir.path().join(file), "name: Probe\n").unwrap();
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

#[test]
fn a_row_for_one_job_does_not_replace_the_row_of_its_workflow() {
  let dir = dir_with(&["net.yml"]);
  let job = ReportRow {
    workflow: "net.yml",
    job:      Some("sweep"),
    report:   FailureReport::Not(NoticedBy::CronAuthor),
  };
  let message = error(dir.path(), &[job]);
  assert!(message.starts_with("net.yml: the workflow has no row;"), "{message}");
  assert!(check_rows(dir.path(), &[listed("net.yml"), job]).is_ok());
}
