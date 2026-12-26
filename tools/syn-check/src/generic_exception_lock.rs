// SPDX-License-Identifier: Apache-2.0
//! Caps the sites that `generic-exception-usage` found by `generic-exception.lock` (#3040).
//! The checker built at the base commit embeds the lock of that commit, so a change cannot enlarge the total.
use std::{
  collections::{BTreeMap, BTreeSet},
  fs, io,
  path::{Path, PathBuf},
};

use generic_exception_domain::{Verdict, judge, lock_grew};

use crate::{
  cohesion, paths, position::Position, remediation::Remediation, report::Report, rules::generic_exception_usage::ID,
  run_error::RunError, violation::Violation,
};

/// The id of the warning that the lock has no rows left.
pub(crate) const EMPTY_ID: &str = "empty-generic-exception-lock";
const LOCK: &str = "tools/syn-check/generic-exception.lock";
const EMBEDDED: &str = include_str!("../generic-exception.lock");

struct Row {
  cap: u32,
  line: usize,
}

type Rows = BTreeMap<PathBuf, Row>;

/// Compare the sites in `report` with the lock of the scanned checkout and add the violations to `report`.
///
/// A checkout without the lock has no rows, so a later change can delete the file together with the last row.
pub(crate) fn check(roots: &[PathBuf], files: &[PathBuf], report: &mut Report) -> Result<(), RunError> {
  let Some(root) = roots.first() else { return Ok(()) };
  let root = cohesion::canonical(root)?;
  let checkout = cohesion::checkout_root(&root);
  let lock = checkout.join(LOCK);
  let rows = match fs::read_to_string(&lock) {
    | Ok(text) => {
      let rows = parse(&lock, &text)?;
      check_total(&rows, report)?;
      Some(rows)
    },
    | Err(error) if error.kind() == io::ErrorKind::NotFound => None,
    | Err(error) => return Err(RunError::Io(lock, error)),
  };
  if rows.as_ref().is_some_and(BTreeMap::is_empty) {
    report.warnings.push(finding(
      EMPTY_ID,
      Path::new(LOCK),
      1,
      "the lock has no rows left; delete it and the warn-first path of `generic-exception-usage` (#3040)".to_string(),
      "Delete the lock and its ratchet, and make the rule an error as `tools/syn-check/notes/generic-exception-usage.md` describes.",
    ));
  }
  let rows = rows.unwrap_or_default();

  let relative = |path: &Path| -> Result<PathBuf, RunError> {
    let absolute = cohesion::canonical(path)?;
    Ok(absolute.strip_prefix(checkout).map(Path::to_path_buf).unwrap_or(absolute))
  };
  let mut counts = BTreeMap::<PathBuf, u32>::new();
  for warning in report.warnings.iter().filter(|warning| warning.rule == ID) {
    *counts.entry(relative(&warning.path)?).or_default() += 1;
  }
  let unparsed: BTreeSet<_> = report.parse_failures.iter().map(|failure| &failure.path).collect();
  let scanned = files
    .iter()
    .filter(|file| paths::is_crate_source(file) && !unparsed.contains(file))
    .map(|file| relative(file))
    .collect::<Result<BTreeSet<_>, _>>()?;
  // A run on part of the checkout says nothing about the rows of the other files.
  for path in rows.keys().filter(|path| scanned.contains(*path) || !checkout.join(path).is_file()) {
    counts.entry(path.clone()).or_default();
  }
  for (path, count) in counts {
    report.violations.extend(judge_file(&path, count, rows.get(&path)));
  }
  Ok(())
}

fn check_total(rows: &Rows, report: &mut Report) -> Result<(), RunError> {
  let (base, candidate) = (total(&parse(Path::new(LOCK), EMBEDDED)?), total(rows));
  if lock_grew(base, candidate) {
    report.violations.push(finding(
      ID,
      Path::new(LOCK),
      1,
      format!("the lock allows {candidate} sites, but the lock of the checker allows {base} (#3040)"),
      "Return typed domain errors instead of adding sites. A row may move to another file with its count, but the total only goes down.",
    ));
  }
  Ok(())
}

fn total(rows: &Rows) -> u64 {
  rows.values().map(|row| u64::from(row.cap)).sum()
}

fn judge_file(path: &Path, count: u32, row: Option<&Row>) -> Option<Violation> {
  let cap = row.map_or(0, |row| row.cap);
  let line = row.map_or(1, |row| row.line);
  let name = path.display();
  let (at, line, message, help) = match judge(count, row.map(|row| row.cap)) {
    | Verdict::Clean => return None,
    | Verdict::Unlocked => (
      path,
      1,
      format!("{count} generic exception sites, but the file has no row in `{LOCK}` (#3040)"),
      "Return typed domain errors instead. If the sites moved here from another file, move their count to a row for this file.".to_string(),
    ),
    | Verdict::Growth => (
      path,
      1,
      format!("{count} generic exception sites exceed the cap {cap} in `{LOCK}` (#3040)"),
      "Return typed domain errors instead of the added sites. The caps only go down.".to_string(),
    ),
    | Verdict::Tighten => (
      Path::new(LOCK),
      line,
      format!("`{name}` has only {count} generic exception sites left; lower its cap {cap} to {count} (#3040)"),
      format!("Set the row to `{name} {count}` in this change."),
    ),
    | Verdict::Stale => (
      Path::new(LOCK),
      line,
      format!("`{name}` has no generic exception site left; delete its row with the cap {cap} (#3040)"),
      "Delete the row in this change.".to_string(),
    ),
  };
  Some(finding(ID, at, line, message, &help))
}

fn finding(rule: &str, path: &Path, line: usize, message: String, help: &str) -> Violation {
  Violation {
    rule: rule.to_string(),
    path: path.to_path_buf(),
    position: Position { line, ..Position::START },
    message,
    help: Remediation::from_non_empty(help),
  }
}

/// Each row is `<path> <count>`. `#` starts a comment line. The paths are in ascending byte order without duplicates.
fn parse(lock: &Path, text: &str) -> Result<Rows, RunError> {
  let mut rows = Rows::new();
  let mut previous = "";
  for (index, content) in text.lines().enumerate() {
    if content.trim().is_empty() || content.starts_with('#') {
      continue;
    }
    let line = index + 1;
    let invalid = |why: &str| {
      let message = format!("line {line}: {why}");
      RunError::Io(lock.to_path_buf(), io::Error::new(io::ErrorKind::InvalidData, message))
    };
    let fields: Vec<_> = content.split_whitespace().collect();
    let [path, cap] = fields.as_slice() else { return Err(invalid("expected `<path> <count>`")) };
    let cap = cap.parse().map_err(|_| invalid("the count is not a number"))?;
    if *path <= previous {
      return Err(invalid("the paths must be sorted and unique"));
    }
    previous = path;
    rows.insert(PathBuf::from(path), Row { cap, line });
  }
  Ok(rows)
}
