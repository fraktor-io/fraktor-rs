// SPDX-License-Identifier: Apache-2.0
//! Every workflow file has one row in the failure report table (#2235).
//!
//! The check compares file names. For a workflow whose failures are not reported it also compares the
//! names of the triggers with the reason in the row. A row for a job must name a job of its
//! workflow. The check does not read the conditions of the jobs.

use std::{
  collections::{BTreeMap, BTreeSet},
  error::Error,
  fs,
  path::Path,
};

use serde_json::Value;
use workflows_domain::main_report::{row_fault, FailureReport, NoticedBy, ReportRow, RowFault, REPORT_ROWS};

use super::Check;

const TABLE: &str = "tools/xtask/workflows-domain/src/main_report.rs";

fn workflow_files(dir: &Path) -> Result<BTreeSet<String>, Box<dyn Error>> {
  let mut files = BTreeSet::new();
  for entry in fs::read_dir(dir).map_err(|error| format!("{}: {error}", dir.display()))? {
    let path = entry?.path();
    if path.is_file() && path.extension().is_some_and(|extension| extension == "yml" || extension == "yaml") {
      let name = path.file_name().and_then(|name| name.to_str());
      files.insert(name.ok_or_else(|| format!("{}: the file name is not UTF-8", path.display()))?.to_owned());
    }
  }
  Ok(files)
}

fn read(dir: &Path, workflow: &str) -> Result<Value, Box<dyn Error>> {
  let bytes = fs::read(dir.join(workflow)).map_err(|error| format!("{workflow}: {error}"))?;
  Ok(pr_signal_yaml::parse(&bytes).map_err(|error| format!("{workflow}: {error}"))?)
}

fn triggers(doc: &Value) -> Vec<&str> {
  match &doc["on"] {
    | Value::String(name) => vec![name],
    | Value::Array(names) => names.iter().filter_map(Value::as_str).collect(),
    | Value::Object(names) => names.keys().map(String::as_str).collect(),
    | _ => Vec::new(),
  }
}

/// Why a workflow can have failures that `by` does not notice.
fn unnoticed(dir: &Path, workflow: &str, by: NoticedBy) -> Result<Option<String>, Box<dyn Error>> {
  let doc = read(dir, workflow)?;
  let triggers = triggers(&doc);
  if triggers.is_empty() {
    return Ok(Some("the workflow has no trigger that the check can read".into()));
  }
  if let Some(trigger) = triggers.into_iter().find(|trigger| !by.triggers().contains(trigger)) {
    return Ok(Some(format!(
      "the row says that {by:?} notices a failed run, which does not cover the trigger `{trigger}`; decide again"
    )));
  }
  if by == NoticedBy::QuintNet {
    let net = read(dir, "quint-net.yml")?;
    let watched = net["on"]["workflow_run"]["workflows"].as_array();
    if !watched.is_some_and(|names| names.contains(&doc["name"])) {
      return Ok(Some("the row names Quint Net, but `quint-net.yml` does not watch this workflow".into()));
    }
  }
  Ok(None)
}

fn check_rows(dir: &Path, table: &[ReportRow]) -> Check {
  let files = workflow_files(dir)?;
  // The number of rows for each job of a workflow. `None` stands for the whole workflow.
  let mut rows: BTreeMap<&str, BTreeMap<Option<&str>, usize>> =
    files.iter().map(|file| (file.as_str(), BTreeMap::new())).collect();
  for row in table {
    *rows.entry(row.workflow).or_default().entry(row.job).or_default() += 1;
  }
  let mut faults = Vec::new();
  for (workflow, mut jobs) in rows {
    let whole = jobs.remove(&None).unwrap_or(0);
    let (job, most) = jobs.into_iter().max_by_key(|(_, count)| *count).unwrap_or((None, 0));
    let fault = match row_fault(files.contains(workflow), whole, most) {
      | Some(RowFault::NoRow) => "the workflow has no row; add one that says how a failed run is noticed".into(),
      | Some(RowFault::NoFile) => "a row names this workflow, but the file does not exist; remove the row".into(),
      | Some(RowFault::Repeated) => match job {
        | Some(job) if whole == 1 => format!("the job `{job}` has more than one row; keep one"),
        | _ => "the workflow has more than one row; keep one".into(),
      },
      | None => continue,
    };
    faults.push(format!("{workflow}: {fault} ({TABLE}, #2235)"));
  }
  for row in table.iter().filter(|row| files.contains(row.workflow)) {
    if let Some(job) = row.job {
      if read(dir, row.workflow)?["jobs"].get(job).is_none() {
        faults.push(format!(
          "{}: a row names the job `{job}`, but the workflow has no such job; correct the row ({TABLE}, #2235)",
          row.workflow
        ));
      }
    }
    if let FailureReport::Not(by) = row.report {
      let fault = unnoticed(dir, row.workflow, by)?;
      faults.extend(fault.map(|fault| format!("{}: {fault} ({TABLE}, #2235)", row.workflow)));
    }
  }
  if faults.is_empty() {
    Ok(())
  } else {
    Err(faults.join("\n").into())
  }
}

pub(super) fn check() -> Check {
  check_rows(Path::new(".github/workflows"), &REPORT_ROWS)
}

#[cfg(test)]
#[path = "main_report_test.rs"]
mod tests;
