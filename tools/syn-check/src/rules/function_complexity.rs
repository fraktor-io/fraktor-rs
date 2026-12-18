// SPDX-License-Identifier: Apache-2.0
//! Function locks are relative to the repository so the base checker can scan another checkout.
use std::{
  collections::BTreeMap,
  fs, io,
  path::{Component, Path, PathBuf},
};

use complexity_domain::{FuncFacts, Measurement, Metric, Verdict, judge, judge_raised, limit, measurement};

use crate::{
  cohesion::{canonical, checkout_root, covers},
  metrics::{self, Scope},
  position::Position,
  remediation::Remediation,
  run_error::RunError,
  violation::Violation,
  workspace::Workspace,
};

pub(crate) const ID: &str = "function-complexity";
pub(crate) const HELP: &str = "Split the function into smaller named functions or a typed state model until its cyclomatic and cognitive complexity are each at most 15, then tighten or delete its row in `tools/syn-check/complexity.lock`.";
const LOCK: &str = "tools/syn-check/complexity.lock";
const METRICS: [Metric; 2] = [Metric::Cyclomatic, Metric::Cognitive];

/// A repository-relative file, a function name as `metrics` reports it, and the metric's index in `METRICS`.
type Key = (PathBuf, String, usize);

#[derive(Clone, Copy)]
struct Row {
  cap: u32,
  issue: Option<u32>,
}

type Rows = BTreeMap<Key, Row>;

/// A parsed lock: its measurement version (1 without a header) and its rows.
#[derive(Clone)]
struct Lock {
  version: u32,
  rows: Rows,
}

/// What one key measured: the highest score, where it was found, and the line of every definition.
#[derive(Default)]
struct Measured {
  score: u32,
  position: Option<Position>,
  lines: Vec<usize>,
}

type Scores = BTreeMap<Key, Measured>;

fn name(metric: usize) -> &'static str {
  ["cyclomatic", "cognitive"][metric]
}

fn read_rows(path: &Path) -> Result<Lock, RunError> {
  let text = fs::read_to_string(path).map_err(|error| RunError::Io(path.into(), error))?;
  parse(&text)
}

// CI runs the base binary in the candidate checkout. Its embedded rows bound the candidate's rows.
fn ratchet(checkout: &Path, custom: Option<&Path>) -> Result<(Lock, Lock), RunError> {
  if let Some(path) = custom {
    let lock = checkout.join(LOCK);
    if lock.is_file() {
      let message =
        "--complexity-baseline is refused inside a checkout that has its own lock; the embedded base lock judges it";
      return Err(RunError::Io(lock, io::Error::new(io::ErrorKind::InvalidInput, message)));
    }
    let rows = read_rows(path)?;
    return Ok((rows.clone(), rows));
  }
  if !checkout.join("tools/syn-check").is_dir() {
    let empty = Lock { version: 1, rows: Rows::new() };
    return Ok((empty.clone(), empty));
  }
  Ok((parse(include_str!("../../complexity.lock"))?, read_rows(&checkout.join(LOCK))?))
}

fn valid_file(file: &str) -> bool {
  file.starts_with("crates/")
    && file.ends_with(".rs")
    && !file.contains('\\')
    && Path::new(file).components().all(|part| matches!(part, Component::Normal(_)))
    && !file.split('/').any(str::is_empty)
}

fn lock_error(message: String) -> RunError {
  RunError::Io(PathBuf::from("complexity.lock"), io::Error::new(io::ErrorKind::InvalidData, message))
}

// An optional first line `measurement <N>` names the version of the measuring code the rows were
// written with. A lock without it is version 1.
fn header(index: usize, fields: &[&str]) -> Result<u32, RunError> {
  if index > 0 {
    return Err(lock_error(format!("the measurement header must be the first line, found on line {}", index + 1)));
  }
  match fields {
    | [_, number] => number.parse::<u32>().ok().filter(|version| *version > 0),
    | _ => None,
  }
  .ok_or_else(|| lock_error("invalid measurement header on line 1: expected `measurement <N>` with N >= 1".into()))
}

fn parse(text: &str) -> Result<Lock, RunError> {
  let mut rows = Rows::new();
  let mut version = 1;
  for (index, line) in text.lines().enumerate() {
    let invalid = || lock_error(format!("invalid or duplicate lock on line {}", index + 1));
    let fields = line.split_whitespace().collect::<Vec<_>>();
    if fields.first() == Some(&"measurement") {
      version = header(index, &fields)?;
      continue;
    }
    let (file, function, metric, number, issue) = match fields.as_slice() {
      | [file, function, metric, number] => (*file, *function, *metric, *number, None),
      | [file, function, metric, number, issue] => {
        let id = issue.strip_prefix('#').and_then(|id| id.parse::<u32>().ok()).filter(|id| *id > 0);
        (*file, *function, *metric, *number, Some(id.ok_or_else(invalid)?))
      },
      | _ => return Err(invalid()),
    };
    let metric = (0..METRICS.len()).find(|index| name(*index) == metric).ok_or_else(invalid)?;
    let cap = number.parse::<u32>().map_err(|_| invalid())?;
    if !valid_file(file)
      || function.is_empty()
      || !function.chars().all(|c| c.is_alphanumeric() || c == '_' || c == ':')
      || cap <= limit(METRICS[metric])
      || rows.insert((PathBuf::from(file), function.to_string(), metric), Row { cap, issue }).is_some()
    {
      return Err(invalid());
    }
  }
  Ok(Lock { version, rows })
}

// Classify on the repository-relative path, so a checkout below `tests` still counts.
// Functions that share a name in one file, such as two trait impls, count as their highest score,
// and a locked name must keep a single definition so a second one cannot hide under its row.
fn measure(checkout: &Path, files: &[(PathBuf, PathBuf)], workspace: &Workspace) -> Scores {
  let mut scores = Scores::new();
  for (path, absolute) in files {
    let Some(source) = workspace.source(path) else { continue };
    let Some(syntax) = source.ast() else { continue };
    let relative = absolute.strip_prefix(checkout).unwrap_or(absolute);
    for function in metrics::analyze_parsed(relative, source.text(), syntax) {
      if function.scope != Scope::Prod {
        continue;
      }
      for (metric, score) in [function.cyclomatic, function.cognitive].into_iter().enumerate() {
        let score = u32::try_from(score).unwrap_or(u32::MAX);
        let entry = scores.entry((relative.to_path_buf(), function.function.clone(), metric)).or_default();
        entry.lines.push(function.line);
        if entry.position.is_none() || score > entry.score {
          entry.score = score;
          entry.position = Some(Position::new(function.line, 1));
        }
      }
    }
  }
  scores
}

// Rows are keyed by paths relative to the checkout, so a `tools/syn-check` inside another
// checkout would let its own lock repeat rows of the real one under a mirrored path. A
// directory taken as a checkout only because it holds `crates` belongs to the outer checkout,
// which must be unique in turn.
fn unique_checkout(checkout: PathBuf) -> Result<PathBuf, RunError> {
  let Some(outer) = checkout.ancestors().skip(1).find(|dir| dir.join("tools/syn-check").is_dir()) else {
    return Ok(checkout);
  };
  if !checkout.join("tools/syn-check").is_dir() {
    return unique_checkout(outer.to_path_buf());
  }
  let message = format!(
    "{} has its own tools/syn-check inside the checkout {}; a checkout holds one complexity lock, so delete the nested tools/syn-check",
    checkout.display(),
    outer.display()
  );
  Err(RunError::Io(checkout.join("tools/syn-check"), io::Error::new(io::ErrorKind::InvalidInput, message)))
}

pub(crate) fn check(
  roots: &[PathBuf],
  files: &[PathBuf],
  custom: Option<&Path>,
  workspace: &Workspace,
) -> Result<Vec<Violation>, RunError> {
  let mut checkouts = BTreeMap::<PathBuf, Vec<PathBuf>>::new();
  for root in roots.iter().filter(|p| p.exists()) {
    let absolute = canonical(root)?;
    let checkout = unique_checkout(checkout_root(&absolute).to_path_buf())?;
    checkouts.entry(checkout).or_default().push(root.clone());
  }
  let lock_label = custom.map_or_else(|| LOCK.to_string(), |path| path.display().to_string());
  let mut findings = Vec::new();
  for (checkout, scopes) in checkouts {
    let (base, cand) = ratchet(&checkout, custom)?;
    let covered = files
      .iter()
      .filter(|p| scopes.iter().any(|r| p.starts_with(r)))
      .map(|p| Ok((p.clone(), canonical(p)?)))
      .collect::<Result<Vec<_>, RunError>>()?;
    let mut scores = measure(&checkout, &covered, workspace);
    let scopes = scopes.iter().map(|p| canonical(p)).collect::<Result<Vec<_>, _>>()?;
    for key in cand.rows.keys() {
      if scopes.iter().any(|root| covers(&checkout, root, &key.0)) {
        scores.entry(key.clone()).or_default();
      }
    }
    let versions = Versions { base: base.version, cand: cand.version };
    if measurement(base.version, cand.version) == Measurement::Lowered {
      findings.push(lowered(versions, &lock_label));
    }
    findings.extend(report(scores, &base.rows, &cand.rows, versions, &lock_label));
  }
  Ok(findings)
}

/// The measurement versions of the checker's own lock and of the scanned lock.
#[derive(Clone, Copy)]
struct Versions {
  base: u32,
  cand: u32,
}

fn lowered(versions: Versions, lock: &str) -> Violation {
  Violation {
    rule: ID.into(),
    path: PathBuf::from(LOCK),
    position: Position::START,
    message: format!("measurement {} is below the base measurement {}", versions.cand, versions.base),
    help: Remediation::from_non_empty(format!(
      "Restore the `measurement {}` header of `{lock}`; a lock cannot return to an older measurement.",
      versions.base
    )),
  }
}

fn report(scores: Scores, base: &Rows, cand: &Rows, versions: Versions, lock: &str) -> Vec<Violation> {
  let raised = measurement(versions.base, versions.cand) == Measurement::Raised;
  let mut findings = Vec::new();
  for (key, measured) in scores {
    let row = cand.get(&key).copied();
    let score = measured.score;
    let base_cap = base.get(&key).map(|row| row.cap);
    let facts = FuncFacts {
      score,
      limit: limit(METRICS[key.2]),
      base_cap,
      // Under a newer measurement the scanned rows cannot be checked, so the base row is the reference.
      cand_cap: if raised { base_cap } else { row.map(|row| row.cap) },
      shared: measured.lines.len() > 1,
    };
    let verdict = if raised { judge_raised(facts) } else { judge(facts) };
    if verdict == Verdict::Clean {
      continue;
    }
    let tracked = row.and_then(|row| row.issue).map(|issue| format!(" (tracked in #{issue})")).unwrap_or_default();
    let (action, help) = explain(verdict, &facts, &measured.lines, lock);
    let judged = if raised {
      format!(" (judged against the base lock: measurement {} is newer than {})", versions.cand, versions.base)
    } else {
      String::new()
    };
    findings.push(Violation {
      rule: ID.into(),
      message: format!("{} {}: {score}, {action}{tracked}{judged}", key.1, name(key.2)),
      path: key.0,
      position: measured.position.unwrap_or(Position::START),
      help: Remediation::from_non_empty(help),
    });
  }
  findings
}

// `lock` is the lock the finding is judged against: the checkout's own, or `--complexity-baseline`.
fn explain(verdict: Verdict, facts: &FuncFacts, lines: &[usize], lock: &str) -> (String, String) {
  let cap = facts.cand_cap.unwrap_or_default();
  match verdict {
    | Verdict::Clean | Verdict::Overflow | Verdict::Growth => {
      let action =
        if verdict == Verdict::Growth { format!("exceeds lock {cap}") } else { format!("limit {}", facts.limit) };
      (action, HELP.replace(LOCK, lock))
    },
    | Verdict::Stale => (
      format!("remove stale lock {cap}"),
      format!("Delete this obsolete row from `{lock}` because the function is gone or within the default limit."),
    ),
    | Verdict::Tighten => (
      format!("lower lock {cap}"),
      format!("Lower this row's cap to {} in `{lock}` so the complexity ratchet stays tight.", facts.score),
    ),
    | Verdict::NewRow => (
      format!("new lock {cap} absent from the base lock"),
      format!("Delete this row from `{lock}` and split the function instead; a change can only shrink or remove rows."),
    ),
    | Verdict::RaisedRow => (
      format!("raised lock {cap} above the base lock {}", facts.base_cap.unwrap_or_default()),
      format!("Restore this row in `{lock}` to at most its base cap and split the function instead."),
    ),
    | Verdict::SharedRow => (
      format!(
        "locked function defined {} times at lines {}",
        lines.len(),
        lines.iter().map(usize::to_string).collect::<Vec<_>>().join(", ")
      ),
      format!(
        "A locked function keeps a single definition: rename the new same-named function, or bring the locked function within the limit and delete its rows from `{lock}`."
      ),
    ),
  }
}
