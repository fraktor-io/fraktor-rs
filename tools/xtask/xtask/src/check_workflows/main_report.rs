// SPDX-License-Identifier: Apache-2.0
//! Every workflow file has one row in the failure report table (#2235).
//!
//! The check compares file names only. It does not read triggers, so a workflow that later gains a
//! trigger keeps its row until someone changes it.

use std::{
  collections::{BTreeMap, BTreeSet},
  error::Error,
  fs,
  path::Path,
};

use workflows_domain::main_report::{row_fault, ReportRow, RowFault, REPORT_ROWS};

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

fn check_rows(dir: &Path, table: &[ReportRow]) -> Check {
  let files = workflow_files(dir)?;
  // A row for a single job still needs its file, so it adds the name without counting.
  let mut rows: BTreeMap<&str, usize> = files.iter().map(|file| (file.as_str(), 0)).collect();
  for row in table {
    *rows.entry(row.workflow).or_default() += usize::from(row.job.is_none());
  }
  let faults: Vec<String> = rows
    .into_iter()
    .filter_map(|(workflow, count)| {
      let fault = match row_fault(files.contains(workflow), count)? {
        | RowFault::NoRow => "the workflow has no row; add one that says how a failed run is noticed",
        | RowFault::NoFile => "a row names this workflow, but the file does not exist; remove the row",
        | RowFault::Repeated => "the workflow has more than one row; keep one",
      };
      Some(format!("{workflow}: {fault} ({TABLE}, #2235)"))
    })
    .collect();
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
