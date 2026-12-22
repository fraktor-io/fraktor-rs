// SPDX-License-Identifier: Apache-2.0
//! Keeps every Quint spec within 600 lines. A spec with a row in
//! `quint-verify/oversized-specs.lock` may only shrink (Refs #2222).
//!
//! `quint-spec-bounds [--root <dir>] [--base <rev>]` compares the working tree with a base commit:
//! - `pull_request`: `HEAD^1`. The checkout must be the merge commit GitHub makes, the default of
//!   `actions/checkout`. On the head commit of the branch, `HEAD^1` would be an earlier commit of
//!   it
//! - `merge_group`: `MBT_BASE_SHA`, the state left by the changes ahead in the queue
//! - any other GitHub Actions event: none, so nothing excuses a spec that exceeds its limit
//! - outside GitHub Actions: the merge base with `origin/main`
//!
//! Exits 1 on a spec that exceeds its limit, a listed spec that grew or a wrong row. Every row is a
//! warning on every run.

use std::{
  collections::BTreeMap,
  env,
  fs::OpenOptions,
  io::Write,
  path::{Path, PathBuf},
  process::ExitCode,
};

use quint_spec_bounds_domain::{limit, passes, verdict, Base, Verdict, CEILING, STEP};
use workflow_verify::quint_spec_bounds::{merge_base, observe, overflow_history, resolve, Bounds, Spec, LIST};

const USAGE: &str = "usage: quint-spec-bounds [--root <dir>] [--base <rev>]";
const SPLIT: &str = "split it into specs that keep its runs, depth and negative tests";

fn main() -> ExitCode {
  let args: Vec<String> = env::args().skip(1).collect();
  let (mut root, mut base) = (PathBuf::from("."), None);
  for pair in args.chunks(2) {
    match pair {
      | [flag, value] if flag == "--root" => root = PathBuf::from(value),
      | [flag, value] if flag == "--base" => base = Some(value.clone()),
      | _ => {
        eprintln!("quint-spec-bounds: {USAGE}");
        return ExitCode::from(2);
      },
    }
  }
  match base_commit(&root, base).and_then(|base| check(&root, base.as_deref())) {
    | Ok(true) => ExitCode::SUCCESS,
    | Ok(false) => ExitCode::from(1),
    | Err(reason) => {
      eprintln!("quint-spec-bounds: {reason}");
      ExitCode::from(1)
    },
  }
}

fn base_commit(root: &Path, requested: Option<String>) -> Result<Option<String>, String> {
  if let Some(rev) = requested {
    return resolve(root, &rev).map(Some);
  }
  match env::var("GITHUB_EVENT_NAME").as_deref() {
    | Ok("pull_request") => resolve(root, "HEAD^1").map(Some),
    | Ok("merge_group") => {
      let base = env::var("MBT_BASE_SHA").unwrap_or_default();
      resolve(root, &base).map(Some).map_err(|reason| format!("MBT_BASE_SHA names no commit: {reason}"))
    },
    | Ok(_) => Ok(None),
    | Err(_) => merge_base(root).map(Some),
  }
}

fn check(root: &Path, base: Option<&str>) -> Result<bool, String> {
  let in_actions = env::var("GITHUB_ACTIONS").as_deref() == Ok("true");
  let bounds = observe(root, base)?;
  let mut errors = list_errors(&bounds);
  let mut warnings = Vec::new();
  let mut by_rule: BTreeMap<&str, usize> = BTreeMap::new();
  for spec in &bounds.specs {
    let verdict = verdict(spec.size);
    let Some((rule, reason)) = explain(spec, verdict) else { continue };
    let line = format!("[{rule}]: {}: {reason}", spec.path);
    if passes(verdict) {
      *by_rule.entry(rule).or_default() += 1;
      warnings.push(line);
      continue;
    }
    errors.push(line);
    if verdict == Verdict::TooLong && base.is_none() {
      let history = overflow_history(root, spec, in_actions);
      errors.push(format!("[too-long]: {}: {}", spec.path, history.unwrap_or_else(|reason| reason)));
    }
  }
  warnings.iter().for_each(|line| eprintln!("warning{line}"));
  if !by_rule.is_empty() {
    let counts: Vec<String> = by_rule.iter().map(|(rule, count)| format!("{rule}={count}")).collect();
    eprintln!("warnings by rule: {}", counts.join(", "));
  }
  errors.iter().for_each(|line| eprintln!("error{line}"));
  if in_actions && !warnings.is_empty() {
    println!(
      "::warning file={LIST},title=Oversized Quint specs::{} Quint spec(s) exceed {CEILING} lines. The step summary \
       and the log name each of them. Split them until {LIST} can be deleted.",
      warnings.len()
    );
  }
  write_summary(&warnings, &errors)?;
  println!("quint-spec-bounds: {} specs, {} warnings, {} errors", bounds.specs.len(), warnings.len(), errors.len());
  Ok(errors.is_empty())
}

fn list_errors(bounds: &Bounds) -> Vec<String> {
  let mut errors: Vec<String> = bounds
    .orphans
    .iter()
    .map(|name| {
      format!("[orphan-row]: {LIST}: no spec is named {name}: delete the row. A renamed spec counts as a new one")
    })
    .collect();
  if bounds.empty_list {
    errors.push(format!("[empty-list]: {LIST}: no spec is left: delete the file"));
  }
  if bounds.has_unchecked_split() {
    errors.push(format!(
      "[unchecked-split]: {}: became shorter while {} was added. No check compares the parts of a split with the \
       original yet (#2222). Add an unrelated spec in a separate change, and keep a split until that check exists",
      bounds.shrunk.join(", "),
      bounds.added.join(", ")
    ));
  }
  errors
}

/// The rule and the reason to print. A spec within the ceiling prints nothing.
fn explain(spec: &Spec, verdict: Verdict) -> Option<(&'static str, String)> {
  let (lines, limit) = (spec.size.lines, limit(spec.size.cap));
  let before = match spec.size.base {
    | Base::Present { lines, .. } => format!(" (the base has {lines})"),
    | Base::Unknown | Base::Absent => String::new(),
  };
  let result = match verdict {
    | Verdict::Within => return None,
    | Verdict::Listed => ("oversized-quint-spec", format!("{lines} lines (cap {limit}, ceiling {CEILING}); {SPLIT}")),
    | Verdict::Inherited => (
      "inherited-overflow",
      format!("{lines} lines, {} over the limit of {limit}, not more than in the base; {SPLIT}", lines - limit),
    ),
    | Verdict::TooLong => {
      ("too-long", format!("{lines} lines{before}, {} over the limit of {limit}; {SPLIT}", lines - limit))
    },
    | Verdict::Grown => ("grown-spec", format!("{lines} lines{before}: a listed spec may only shrink; {SPLIT}")),
    | Verdict::MalformedRow => ("malformed-row", format!("the cap {limit} is no multiple of {STEP} above {CEILING}")),
    | Verdict::NeedlessRow => ("needless-row", format!("{lines} lines fit the ceiling {CEILING}: delete the row")),
    | Verdict::NewRow => ("new-row", format!("{lines} lines: rows are never added; {SPLIT}")),
    | Verdict::RaisedRow => ("raised-row", format!("the cap {limit} is above that of the base: caps are never raised")),
    | Verdict::LooseRow => {
      ("loose-row", format!("{lines} lines: lower the cap from {limit} to {}", lines.div_ceil(STEP) * STEP))
    },
  };
  Some(result)
}

/// GitHub shows only some of the annotations of a run, so the step summary has every line.
fn write_summary(warnings: &[String], errors: &[String]) -> Result<(), String> {
  let Some(path) = env::var_os("GITHUB_STEP_SUMMARY").filter(|_| !(warnings.is_empty() && errors.is_empty())) else {
    return Ok(());
  };
  let mut text =
    format!("### Quint specs over the line limit\n\n{} warnings, {} errors\n\n", warnings.len(), errors.len());
  errors.iter().for_each(|line| text.push_str(&format!("- error{line}\n")));
  warnings.iter().for_each(|line| text.push_str(&format!("- warning{line}\n")));
  let file = OpenOptions::new().create(true).append(true).open(&path);
  file
    .and_then(|mut file| file.write_all(text.as_bytes()))
    .map_err(|err| format!("cannot write the step summary: {err}"))
}
