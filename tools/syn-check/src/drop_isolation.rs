// SPDX-License-Identifier: Apache-2.0
//! The ratchet of the drop isolation rules: `drop-isolation.lock` lists what is left, and only shrinks.
use std::{
  collections::{BTreeMap, BTreeSet},
  fs,
  io::ErrorKind,
  path::{Path, PathBuf},
};

use cohesion_domain::{DirFacts, Verdict, judge};

use crate::{
  cohesion::{canonical, checkout_root, invalid_data},
  cohesion_lock::CohesionLock,
  position::Position,
  remediation::Remediation,
  report::Report,
  rules::{
    drop_isolated_field, drop_isolated_functions, drop_isolated_local, drop_isolated_unwind, testkit_assertion_drop,
  },
  run_error::RunError,
  violation::Violation,
};

pub(crate) const LOCK: &str = "tools/syn-check/drop-isolation.lock";
const EMBEDDED: &str = include_str!("../drop-isolation.lock");
const EMPTY_LOCK: &str = "empty-drop-isolation-lock";

/// The rules whose findings the lock may cover.
const RULES: [&str; 5] = [
  drop_isolated_field::ID,
  testkit_assertion_drop::ID,
  drop_isolated_local::ID,
  drop_isolated_functions::ID,
  drop_isolated_unwind::ID,
];

/// A rule and a file, relative to the checkout.
type Key = (String, PathBuf);
type Rows = BTreeMap<Key, Row>;

#[derive(Clone, Copy, Debug)]
pub(crate) struct Row {
  count: u32,
  pub(crate) issue: u32,
  line: usize,
}

/// What to do with a row of a rule that this binary does not know.
#[derive(Clone, Copy, PartialEq, Eq)]
enum UnknownRule {
  /// The lock belongs to this binary, so the row is a mistake.
  Reject,
  /// The lock may be newer than this binary, which then is the checker of the base commit.
  Skip,
}

/// The rows of the checkout's own lock. Every rule in it must be known.
pub(crate) fn read_rows(checkout: &Path) -> Result<Rows, RunError> {
  parse(&read(&checkout.join(LOCK))?.unwrap_or_default(), UnknownRule::Reject)
}

/// The text of a lock, or `None` for one that is gone, which has no rows.
fn read(path: &Path) -> Result<Option<String>, RunError> {
  match fs::read_to_string(path) {
    | Ok(text) => Ok(Some(text)),
    | Err(error) if matches!(error.kind(), ErrorKind::NotFound | ErrorKind::NotADirectory) => Ok(None),
    | Err(error) => Err(RunError::Io(path.into(), error)),
  }
}

fn row_lines(text: &str) -> impl Iterator<Item = (usize, &str)> {
  (1..).zip(text.lines()).filter(|(_, line)| !line.trim().is_empty() && !line.starts_with('#'))
}

fn parse(text: &str, unknown: UnknownRule) -> Result<Rows, RunError> {
  let mut rows = Rows::new();
  for (line, text) in row_lines(text) {
    let fields: Vec<_> = text.split_whitespace().collect();
    if unknown == UnknownRule::Skip && !RULES.contains(&fields[0]) {
      continue;
    }
    let is_new = parse_row(&fields, line).is_some_and(|(key, row)| rows.insert(key, row).is_none());
    if !is_new {
      let expected = "expected one row `<known rule> crates/<path> <count> #<issue>` for each rule and file";
      return Err(invalid_data(Path::new(LOCK), format!("line {line}: {expected}, got `{text}`")));
    }
  }
  Ok(rows)
}

fn parse_row(fields: &[&str], line: usize) -> Option<(Key, Row)> {
  let [rule, path, count, issue] = *fields else { return None };
  let positive = |number: &str| number.parse::<u32>().ok().filter(|number| *number > 0);
  let row = Row { count: positive(count)?, issue: positive(issue.strip_prefix('#')?)?, line };
  let is_plain = path.starts_with("crates/") && !path.split('/').any(|part| matches!(part, "" | "." | ".."));
  (RULES.contains(&rule) && is_plain).then(|| ((rule.into(), path.into()), row))
}

/// The rows a checkout is judged by. CI runs the checker of the base commit in the checkout of a candidate, so the
/// embedded rows bound those of the candidate.
fn base_rows(checkout: &Path, source: &CohesionLock) -> Result<Rows, RunError> {
  match source {
    | CohesionLock::Base(path) => {
      parse(&read(&path.with_file_name("drop-isolation.lock"))?.unwrap_or_default(), UnknownRule::Skip)
    },
    | _ if checkout.join("tools/syn-check").is_dir() => parse(EMBEDDED, UnknownRule::Reject),
    | _ => Ok(Rows::new()),
  }
}

/// Judges the findings of the ratcheted rules by the lock. What a row covers becomes a warning.
pub(crate) fn settle(roots: &[PathBuf], source: &CohesionLock, report: &mut Report) -> Result<(), RunError> {
  let rules: Vec<_> = RULES.into_iter().filter(|rule| report.rules.contains(rule)).collect();
  if rules.is_empty() {
    return Ok(());
  }
  let scopes = roots.iter().map(|root| canonical(root)).collect::<Result<BTreeSet<_>, _>>()?;
  let mut checkouts: BTreeMap<PathBuf, BTreeMap<Key, Vec<Violation>>> =
    scopes.iter().map(|scope| (checkout_root(scope).to_path_buf(), BTreeMap::new())).collect();
  let ratcheted: Vec<_> = report.violations.extract_if(.., |found| rules.contains(&found.rule.as_str())).collect();
  for finding in ratcheted {
    let file = canonical(&finding.path)?;
    let checkout = checkout_root(&file);
    let key = (finding.rule.clone(), file.strip_prefix(checkout).unwrap_or(&file).to_path_buf());
    checkouts.entry(checkout.to_path_buf()).or_default().entry(key).or_default().push(finding);
  }
  for (checkout, mut findings) in checkouts {
    let text = read(&checkout.join(LOCK))?;
    if text.as_deref().is_some_and(|text| row_lines(text).next().is_none()) {
      let help = "Delete the file and its ratchet (tools/syn-check/src/drop_isolation.rs). The rules stay as errors.";
      report.warnings.push(at_lock(EMPTY_LOCK, 1, "no row is left".to_string(), help));
    }
    let rows = parse(&text.unwrap_or_default(), UnknownRule::Skip)?;
    let base = base_rows(&checkout, source)?;
    // A scan of some crates says nothing about the files of the others, unless a file is gone.
    let is_judged = |file: &Path| scopes.iter().any(|scope| file.starts_with(scope)) || !file.is_file();
    for key in rows.keys().filter(|(rule, path)| rules.contains(&rule.as_str()) && is_judged(&checkout.join(path))) {
      findings.entry(key.clone()).or_default();
    }
    for (key, found) in findings {
      judge_file(&key, found, base.get(&key).map(|row| row.count), rows.get(&key), report);
    }
  }
  Ok(())
}

fn judge_file((rule, path): &Key, found: Vec<Violation>, base: Option<u32>, row: Option<&Row>, report: &mut Report) {
  let count = u32::try_from(found.len()).unwrap_or(u32::MAX);
  let verdict =
    judge(DirFacts { count, limit: 0, base_cap: base, cand_cap: row.map(|row| row.count), added_leaf: false });
  // `Overflow`: the findings have no row.
  let Some(&Row { count: locked, issue, line }) = row else { return report.violations.extend(found) };
  let (covered, note) = match verdict {
    | Verdict::Growth => (&mut report.violations, format!("{count} findings, the lock has {locked}")),
    | _ => (&mut report.warnings, format!("tracked in #{issue}")),
  };
  let with_note = |finding: Violation| Violation { message: format!("{} ({note})", finding.message), ..finding };
  covered.extend(found.into_iter().map(with_note));
  let (problem, help) = match verdict {
    | Verdict::Stale => ("has no finding left".to_string(), "Delete this row."),
    | Verdict::Tighten => (format!("has {count} findings left"), "Lower the count of this row to what is left."),
    | Verdict::NewRow => ("is absent from the base lock".to_string(), "Delete this row and isolate the drops instead."),
    | Verdict::RaisedRow => {
      let base = base.unwrap_or_default();
      (format!("is above the {base} of the base lock"), "Restore the base count and isolate the new drops instead.")
    },
    | _ => return,
  };
  report.violations.push(at_lock(rule, line, format!("row `{} {locked}` {problem}", path.display()), help));
}

fn at_lock(rule: &str, line: usize, message: String, help: &str) -> Violation {
  let help = Remediation::from_non_empty(help);
  Violation { rule: rule.to_string(), path: LOCK.into(), position: Position::new(line, 1), message, help }
}

/// One GitHub Actions annotation for each ratcheted rule with warnings. The log has the details.
pub(crate) fn annotations(warnings: &[Violation]) -> Vec<String> {
  let summary = |rule: &str| {
    let count = warnings.iter().filter(|warning| warning.rule == rule).count();
    let left =
      if rule == EMPTY_LOCK { "no row is left, delete it".into() } else { format!("{count} findings are left") };
    (count > 0).then(|| format!("::warning title={rule}::{LOCK}: {left}"))
  };
  RULES.into_iter().chain([EMPTY_LOCK]).filter_map(summary).collect()
}
