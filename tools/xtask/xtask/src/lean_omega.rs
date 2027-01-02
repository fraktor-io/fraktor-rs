// SPDX-License-Identifier: Apache-2.0
//! Forbids new `omega` tactic calls in Lean 4 proof files (#199, #2164).
//!
//! `scripts/lean-omega-baseline.json` caps the occurrences that a file already has.

use std::{
  collections::{BTreeMap, BTreeSet},
  fs,
  path::{Path, PathBuf},
  process::ExitCode,
};

use check_domain::lean_omega::{limit_verdict, LimitVerdict};
use serde_json::Value;

use crate::public_api_coverage::lean_scan::lines_of_name;

#[cfg(test)]
#[path = "lean_omega_test.rs"]
mod tests;

const USAGE: &str = "usage: xtask lean-omega [--root DIR] [--baseline FILE] [PATH...]";
const DEFAULT_BASELINE: &str = "scripts/lean-omega-baseline.json";
const LEAN_DIR: &str = "tools/lean";
const SKIPPED_DIRS: [&str; 2] = [".lake", ".aeneas"];
const FIX_HINT: &str = "Do not use `omega`; use `scalar_tac` or `agrind` first, or explicit structural/decidable \
                        tactics (`decide`, `simp`, `Nat.lt_of_lt_of_le`, `Int.le_trans`). See \
                        docs/guides/lean-aeneas.md.";

#[derive(Debug, PartialEq, Eq)]
struct Violation {
  path:    String,
  line:    usize,
  count:   usize,
  allowed: usize,
}

impl Violation {
  fn format(&self) -> String {
    format!(
      "{}:{}: [lean-omega] `omega` count {} exceeds baseline {}\n  fix: {FIX_HINT}",
      self.path, self.line, self.count, self.allowed
    )
  }
}

#[derive(Debug, PartialEq, Eq)]
struct Report {
  checked:    usize,
  violations: Vec<Violation>,
}

/// Reports the occurrences that the verdict on the file does not allow.
fn check_source(path: &str, text: &str, limit: Option<usize>) -> Vec<Violation> {
  let lines = lines_of_name(text, "omega");
  let count = lines.len();
  match limit_verdict(count, limit) {
    | LimitVerdict::Within => Vec::new(),
    | LimitVerdict::Exceeded { allowed } => {
      lines.into_iter().skip(allowed).map(|line| Violation { path: path.to_owned(), line, count, allowed }).collect()
    },
  }
}

pub(crate) fn read_text(path: &Path) -> Result<String, String> {
  fs::read_to_string(path).map_err(|err| format!("failed to read {}: {err}", path.display()))
}

fn load_baseline(path: &Path) -> Result<BTreeMap<String, usize>, String> {
  if !path.is_file() {
    return Ok(BTreeMap::new());
  }
  let invalid = |reason: String| format!("invalid baseline {}: {reason}", path.display());
  let root: Value = serde_json::from_str(&read_text(path)?).map_err(|err| invalid(err.to_string()))?;
  let Some(files) = root.get("files") else { return Ok(BTreeMap::new()) };
  let files = files.as_object().ok_or_else(|| invalid("`files` must be an object".to_owned()))?;
  files
    .iter()
    .map(|(file, limit)| {
      let limit = limit.as_u64().and_then(|n| usize::try_from(n).ok());
      let limit = limit.ok_or_else(|| invalid(format!("the limit of {file} must be a non-negative integer")))?;
      Ok((file.clone(), limit))
    })
    .collect()
}

fn is_skipped_dir(name: &std::ffi::OsStr) -> bool {
  SKIPPED_DIRS.iter().any(|skipped| name == *skipped)
}

fn collect_lean_files(dir: &Path, out: &mut BTreeSet<PathBuf>) -> Result<(), String> {
  let failed = |err: std::io::Error| format!("failed to read {}: {err}", dir.display());
  for entry in fs::read_dir(dir).map_err(failed)? {
    let entry = entry.map_err(failed)?;
    let path = entry.path();
    if entry.file_type().map_err(failed)?.is_dir() {
      if !is_skipped_dir(&entry.file_name()) {
        collect_lean_files(&path, out)?;
      }
    } else if entry.file_name().to_string_lossy().ends_with(".lean") && path.is_file() {
      out.insert(path);
    }
  }
  Ok(())
}

pub(crate) fn discover_lean_files(root: &Path, paths: &[String]) -> Result<BTreeSet<PathBuf>, String> {
  let bases: Vec<PathBuf> = if paths.is_empty() {
    Some(root.join(LEAN_DIR)).filter(|dir| dir.is_dir()).into_iter().collect()
  } else {
    paths.iter().map(|path| root.join(path)).collect()
  };
  let missing: Vec<String> =
    bases.iter().filter(|base| !base.exists()).map(|base| base.display().to_string()).collect();
  if !missing.is_empty() {
    return Err(format!("no such file or directory: {}", missing.join(", ")));
  }
  let mut files = BTreeSet::new();
  for base in bases {
    if base.is_file() {
      if base.extension().is_some_and(|ext| ext == "lean") {
        files.insert(base);
      }
    } else if !base.iter().any(is_skipped_dir) {
      collect_lean_files(&base, &mut files)?;
    }
  }
  Ok(files)
}

pub(crate) fn relative_name(root: &Path, file: &Path) -> Result<String, String> {
  let rel = file.strip_prefix(root).map_err(|_| format!("{} is outside {}", file.display(), root.display()))?;
  Ok(rel.iter().map(|part| part.to_string_lossy()).collect::<Vec<_>>().join("/"))
}

fn inspect(root: &Path, baseline: Option<&Path>, paths: &[String]) -> Result<Report, String> {
  let root = fs::canonicalize(root).unwrap_or_else(|_| root.to_owned());
  let limits = load_baseline(&baseline.map_or_else(|| root.join(DEFAULT_BASELINE), Path::to_owned))?;
  let files = discover_lean_files(&root, paths)?;
  let mut violations = Vec::new();
  for file in &files {
    let name = relative_name(&root, file)?;
    // A lone `\r` ends a line too, and so a `--` comment.
    let text = read_text(file)?.replace("\r\n", "\n").replace('\r', "\n");
    violations.extend(check_source(&name, &text, limits.get(&name).copied()));
  }
  Ok(Report { checked: files.len(), violations })
}

/// Checks `paths`, or all of `tools/lean` without any, and prints the report. Returns whether every
/// file stays within its limit.
pub(crate) fn check(root: &Path, baseline: Option<&Path>, paths: &[String]) -> Result<bool, String> {
  let report = inspect(root, baseline, paths)?;
  for violation in &report.violations {
    eprintln!("{}", violation.format());
  }
  println!("lean omega check: checked {} file(s), {} violation(s)", report.checked, report.violations.len());
  Ok(report.violations.is_empty())
}

#[derive(Debug, Default, PartialEq, Eq)]
struct Options {
  root:     Option<PathBuf>,
  baseline: Option<PathBuf>,
  paths:    Vec<String>,
}

fn parse_args(args: &[String]) -> Result<Options, String> {
  let mut options = Options::default();
  let mut args = args.iter();
  while let Some(arg) = args.next() {
    let mut value = || args.next().map(PathBuf::from).ok_or_else(|| format!("{arg} requires a value\n{USAGE}"));
    match arg.as_str() {
      | "--root" => options.root = Some(value()?),
      | "--baseline" => options.baseline = Some(value()?),
      | flag if flag.starts_with('-') => return Err(format!("unknown option `{flag}`\n{USAGE}")),
      | path => options.paths.push(path.to_owned()),
    }
  }
  Ok(options)
}

fn run(args: &[String]) -> Result<bool, String> {
  let options = parse_args(args)?;
  let root = match options.root {
    | Some(root) => root,
    // Without this, a run from another directory would check 0 files and pass.
    | None if !Path::new(LEAN_DIR).is_dir() => {
      return Err(format!("no {LEAN_DIR} here; run from the repository root or pass --root\n{USAGE}"));
    },
    | None => PathBuf::from("."),
  };
  check(&root, options.baseline.as_deref(), &options.paths)
}

/// Exits 0 when every file stays within its limit, 1 when one exceeds it, and 2 on an error.
pub(crate) fn execute(args: &[String]) -> ExitCode {
  match run(args) {
    | Ok(true) => ExitCode::SUCCESS,
    | Ok(false) => ExitCode::from(1),
    | Err(err) => {
      eprintln!("error: {err}");
      ExitCode::from(2)
    },
  }
}
