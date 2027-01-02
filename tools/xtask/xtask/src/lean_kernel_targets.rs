// SPDX-License-Identifier: Apache-2.0
//! `xtask lean-kernel-targets`: keeps new Lean targets out of `crates/*/kernel` (#3844, #2164).
//! The decisions are `check_domain::lean_kernel_targets`.
//!
//! `scripts/lean-kernel-targets-baseline.json` lists the kernel sources that targets may name.

use std::{
  collections::{BTreeMap, BTreeSet},
  env, fs, io,
  path::{Path, PathBuf},
  process::ExitCode,
};

use check_domain::lean_kernel_targets::{
  extracted_kernel_crates, is_issue, is_kernel_path, is_sorted_and_distinct, renames, row_change, row_fault,
  source_fault, AtBase, BaselineList, Entry, History, ListedPath, Row as RowFacts, RowChange, RowFault, SourceFault,
};
use serde_json::{Map, Value};

use crate::{
  crate_moves::{detect_crate_moves, git_blob_mode, git_show_bytes, rewrite_path},
  domain_primitives::lean_targets::glob_matches,
  lean_omega::{read_text, relative_name},
  lean_targets::{load_targets, quoted, target_file, Target, TARGETS_DIR},
  mbt_replay_policy::git_diff::{git_show, resolve_base},
};

#[cfg(test)]
#[path = "lean_kernel_targets_test.rs"]
mod tests;

const USAGE: &str = "usage: xtask lean-kernel-targets [--root DIR] [--base REF | --no-base]";
const BASELINE: &str = "scripts/lean-kernel-targets-baseline.json";

/// A target and one of its kernel sources.
type Source = (String, String);

#[derive(Debug)]
struct Row {
  target:  String,
  sources: Vec<String>,
  issue:   String,
  reason:  String,
}

#[derive(Debug)]
struct Baseline {
  exceptions:     Vec<Row>,
  migration_debt: Vec<Row>,
  listed:         BTreeMap<Source, BaselineList>,
}

impl Baseline {
  fn sources(&self, list: BaselineList) -> BTreeSet<&Source> {
    self.listed.iter().filter(|(_, other)| **other == list).map(|(source, _)| source).collect()
  }
}

struct Base {
  commit:   String,
  baseline: Baseline,
}

#[derive(Debug, PartialEq, Eq)]
struct Warning {
  rule: &'static str,
  file: String,
  text: String,
}

#[derive(Debug, Default)]
struct Report {
  faults:   Vec<String>,
  warnings: Vec<Warning>,
}

#[derive(Debug, PartialEq, Eq)]
enum BaseChoice {
  Detect,
  Skip,
  Commit(String),
}

fn list_name(list: BaselineList) -> &'static str {
  match list {
    | BaselineList::Exceptions => "exceptions",
    | BaselineList::MigrationDebt => "migration_debt",
  }
}

fn describe(fault: RowFault) -> &'static str {
  match fault {
    | RowFault::Keys => "expected the keys ['issue', 'reason', 'sources', 'target']",
    | RowFault::Target => "target must be a non-empty string",
    | RowFault::Reason => "reason must be a non-empty string",
    | RowFault::Issue => "issue must be \"#<number>\"",
    | RowFault::Sources => "sources must be a sorted list of one or more distinct paths",
  }
}

fn text_list(value: &Value) -> Option<Vec<String>> {
  value.as_array()?.iter().map(|item| item.as_str().map(str::to_owned)).collect()
}

fn parse_row(value: &Value) -> Result<Row, &'static str> {
  let text = |key: &str| value[key].as_str().unwrap_or_default().to_owned();
  let row = Row {
    target:  text("target"),
    sources: text_list(&value["sources"]).unwrap_or_default(),
    issue:   text("issue"),
    reason:  text("reason"),
  };
  let keys = value.as_object().map(|object| object.keys().map(String::as_str).collect::<BTreeSet<_>>());
  let fault = row_fault(RowFacts {
    exact_keys:       keys == Some(BTreeSet::from(["issue", "reason", "sources", "target"])),
    names_target:     !row.target.trim().is_empty(),
    states_reason:    !row.reason.trim().is_empty(),
    names_issue:      is_issue(&row.issue),
    readable_sources: !row.sources.is_empty() && is_sorted_and_distinct(&row.sources),
  });
  fault.map_or(Ok(row), |fault| Err(describe(fault)))
}

fn parse_rows(lists: &Map<String, Value>, list: BaselineList) -> Result<Vec<Row>, String> {
  let name = list_name(list);
  let entries = lists[name].as_array().ok_or_else(|| format!("{name} must be a list"))?;
  let rows = entries
    .iter()
    .enumerate()
    .map(|(index, entry)| parse_row(entry).map_err(|err| format!("{name}[{index}]: {err}")))
    .collect::<Result<Vec<_>, _>>()?;
  let targets: Vec<&str> = rows.iter().map(|row| row.target.as_str()).collect();
  if !is_sorted_and_distinct(&targets) {
    return Err(format!("{name} targets must be sorted and distinct"));
  }
  Ok(rows)
}

fn parse_baseline(text: &str) -> Result<Baseline, String> {
  let document: Value = serde_json::from_str(text).map_err(|err| err.to_string())?;
  let lists = document
    .as_object()
    .filter(|lists| lists.len() == 2 && lists.contains_key("exceptions") && lists.contains_key("migration_debt"))
    .ok_or("expected a JSON object with the keys exceptions and migration_debt")?;
  let exceptions = parse_rows(lists, BaselineList::Exceptions)?;
  let migration_debt = parse_rows(lists, BaselineList::MigrationDebt)?;
  let mut listed = BTreeMap::new();
  for (list, rows) in [(BaselineList::Exceptions, &exceptions), (BaselineList::MigrationDebt, &migration_debt)] {
    for row in rows {
      for source in &row.sources {
        if listed.insert((row.target.clone(), source.clone()), list).is_some() {
          return Err(format!("{} lists {source} in exceptions and in migration_debt", row.target));
        }
      }
    }
  }
  Ok(Baseline { exceptions, migration_debt, listed })
}

/// The baseline of the base commit, or `None` without a base commit and when it has no baseline
/// yet.
fn load_base(root: &Path, choice: &BaseChoice) -> Result<Option<Base>, String> {
  let unreadable = |base: &str, err: &str| format!("cannot read git base {}: {err}", quoted(base));
  let commit = match choice {
    | BaseChoice::Commit(base) => resolve_base(root, Some(base), false).map_err(|err| unreadable(base, &err))?,
    | BaseChoice::Skip => None,
    | BaseChoice::Detect => resolve_base(root, None, false)?,
  };
  let Some(commit) = commit else {
    // Without this, a run in CI that lacks its base commit would pass without the comparison.
    let named = env::var("MBT_BASE_SHA").unwrap_or_default();
    if *choice == BaseChoice::Detect && !named.is_empty() {
      return Err(unreadable(&named, "no such commit here, and no merge base with main"));
    }
    return Ok(None);
  };
  let Some(text) = git_show(root, &commit, BASELINE)? else { return Ok(None) };
  Ok(Some(Base { commit, baseline: parse_baseline(&text)? }))
}

fn collect_rust_files(root: &Path, dir: &Path, files: &mut Vec<String>) -> Result<(), String> {
  let failed = |err: io::Error| format!("failed to read {}: {err}", dir.display());
  for entry in fs::read_dir(dir).map_err(failed)? {
    let entry = entry.map_err(failed)?;
    let path = entry.path();
    if entry.file_name().to_string_lossy().ends_with(".rs") {
      files.push(relative_name(root, &path)?);
    }
    if entry.file_type().map_err(failed)?.is_dir() {
      collect_rust_files(root, &path, files)?;
    }
  }
  Ok(())
}

fn kernel_files(root: &Path) -> Result<Vec<String>, String> {
  let mut files = Vec::new();
  let Ok(groups) = fs::read_dir(root.join("crates")) else { return Ok(files) };
  for group in groups {
    let kernel = group.map_err(|err| format!("failed to read crates: {err}"))?.path().join("kernel");
    if kernel.is_dir() {
      collect_rust_files(root, &kernel, &mut files)?;
    }
  }
  Ok(files)
}

/// The sources of one target that are in a kernel crate, as the target file writes them.
fn kernel_sources(target: &Target, files: &[String]) -> Result<BTreeSet<String>, String> {
  let is_kernel_glob = |path: &str| path.contains(['*', '?', '[']) && files.iter().any(|file| glob_matches(path, file));
  let (crate_dir, cargo_args) = match &target.extract {
    | None | Some(Value::Null) => (String::new(), Vec::new()),
    | Some(extract) => read_extract(extract).ok_or_else(|| {
      let file = target_file(&target.name);
      format!("{file}: extract must be an object with a string as crate_dir and a list of strings as cargo_args")
    })?,
  };
  let mut sources = extracted_kernel_crates(&crate_dir, &cargo_args);
  sources.extend(target.rust_paths.iter().filter(|path| is_kernel_path(path) || is_kernel_glob(path)).cloned());
  Ok(sources)
}

fn read_extract(extract: &Value) -> Option<(String, Vec<String>)> {
  let extract = extract.as_object()?;
  let value = |key: &str| extract.get(key).filter(|value| !value.is_null());
  Some((
    value("crate_dir").map_or(Some(""), Value::as_str)?.to_owned(),
    value("cargo_args").map_or(Some(Vec::new()), text_list)?,
  ))
}

fn named_sources(root: &Path) -> Result<BTreeSet<Source>, String> {
  let files = kernel_files(root)?;
  let mut named = BTreeSet::new();
  for target in load_targets(root)? {
    named.extend(kernel_sources(&target, &files)?.into_iter().map(|source| (target.name.clone(), source)));
  }
  Ok(named)
}

/// Compares what the targets name with the two lists.
fn source_faults(named: &BTreeSet<Source>, baseline: &Baseline) -> Vec<String> {
  let sources: BTreeSet<&Source> = named.iter().chain(baseline.listed.keys()).collect();
  let mut faults: Vec<(SourceFault, &Source)> = sources
    .into_iter()
    .filter_map(|source| {
      source_fault(named.contains(source), baseline.listed.get(source).copied()).map(|fault| (fault, source))
    })
    .collect();
  faults.sort_unstable();
  let describe = |(fault, (target, source)): (SourceFault, &Source)| match fault {
    | SourceFault::Unapproved => format!(
      "{}: unapproved kernel source {source}\n  fix: move the pure type or decision to crates/<group>/domain and \
       prove it there (#3844); if it depends\n  on a runtime concern, list it under exceptions in {BASELINE} with the \
       reason",
      target_file(target)
    ),
    | SourceFault::Stale(list) => format!(
      "{BASELINE}: {} row {target} lists {source}, which the target no longer names\n  fix: remove it from the row, \
       and the row with its last source",
      list_name(list)
    ),
  };
  faults.into_iter().map(describe).collect()
}

fn at_base(base: Option<&Base>, list: BaselineList, source: &Source) -> AtBase {
  match base {
    | None => AtBase::NoBaseline,
    | Some(base) if base.baseline.listed.get(source) == Some(&list) => AtBase::Listed,
    | Some(_) => AtBase::Unlisted,
  }
}

fn entry_at_base(root: &Path, commit: &str, path: &str) -> Result<(Entry, Vec<u8>), String> {
  let Some(content) = git_show_bytes(root, commit, path)? else { return Ok((Entry::Absent, Vec::new())) };
  Ok(match git_blob_mode(root, commit, path)? {
    | Some(_) => (Entry::File, content),
    | None => (Entry::Other, Vec::new()),
  })
}

fn entry_in_tree(file: &Path) -> Result<(Entry, Vec<u8>), String> {
  if file.is_file() {
    let content = fs::read(file).map_err(|err| format!("failed to read {}: {err}", file.display()))?;
    Ok((Entry::File, content))
  } else {
    let entry = if file.symlink_metadata().is_ok() { Entry::Other } else { Entry::Absent };
    Ok((entry, Vec::new()))
  }
}

/// Maps the old path of each renamed file to its new one.
fn find_renames(
  root: &Path,
  commit: &str,
  left: &BTreeSet<&Source>,
  came: &BTreeSet<&Source>,
) -> Result<BTreeMap<String, String>, String> {
  let crate_moves = detect_crate_moves(root, commit)?;
  let listed_paths = |sources: &BTreeSet<&Source>, is_old: bool| {
    let paths: BTreeSet<&String> = sources.iter().map(|(_, path)| path).collect();
    let read = |path: &String| {
      let (base, old_content) = entry_at_base(root, commit, path)?;
      let (tree, new_content) = entry_in_tree(&root.join(path))?;
      Ok(ListedPath {
        path:     path.clone(),
        history:  History { base, tree },
        content:  if is_old { old_content } else { new_content },
        moved_to: Some(rewrite_path(path, &crate_moves)).filter(|moved| is_old && moved != path),
      })
    };
    paths.into_iter().map(read).collect::<Result<Vec<_>, String>>()
  };
  let (left, came) = (listed_paths(left, true)?, listed_paths(came, false)?);
  Ok(renames(&left, &came).into_iter().map(|(old, new)| (old.to_owned(), new.to_owned())).collect())
}

fn debt_growth(root: &Path, base: &Base, baseline: &Baseline) -> Result<Vec<String>, String> {
  let list = BaselineList::MigrationDebt;
  let (debt, base_debt) = (baseline.sources(list), base.baseline.sources(list));
  let came: BTreeSet<&Source> = debt.difference(&base_debt).copied().collect();
  let left: BTreeSet<&Source> = base_debt.difference(&debt).copied().collect();
  if came.is_empty() {
    return Ok(Vec::new());
  }
  let renames = find_renames(root, &base.commit, &left, &came)?;
  let grows = |source: &&Source| {
    let renamed = left.iter().any(|(target, old)| *target == source.0 && renames.get(old) == Some(&source.1));
    row_change(list, at_base(Some(base), list, source), renamed) == RowChange::DebtGrowth
  };
  let describe = |(target, source): &Source| {
    format!(
      "{BASELINE}: added migration_debt source {source} of {target}; the list is strictly non-increasing\n  fix: move \
       the pure type or decision to crates/<group>/domain in this change"
    )
  };
  Ok(debt.into_iter().filter(grows).map(describe).collect())
}

fn warnings(baseline: &Baseline, base: Option<&Base>) -> Vec<Warning> {
  let mut warnings: Vec<Warning> = baseline
    .migration_debt
    .iter()
    .map(|row| Warning {
      rule: "lean-kernel-target",
      file: target_file(&row.target),
      text: format!("{}: {} Move to crates/<group>/domain ({})", row.sources.join(", "), row.reason, row.issue),
    })
    .collect();
  if baseline.migration_debt.is_empty() {
    warnings.push(Warning {
      rule: "empty-lean-kernel-debt",
      file: BASELINE.to_owned(),
      text: "no migration_debt row is left; delete the list and its rules".to_owned(),
    });
  }
  let list = BaselineList::Exceptions;
  for row in &baseline.exceptions {
    let is_new = |source: &&String| {
      let at_base = at_base(base, list, &(row.target.clone(), source.to_string()));
      row_change(list, at_base, false) == RowChange::NeedsReview
    };
    let new: Vec<&str> = row.sources.iter().filter(is_new).map(String::as_str).collect();
    if !new.is_empty() {
      warnings.push(Warning {
        rule: "new-lean-kernel-exception",
        file: target_file(&row.target),
        text: format!("{}: new exception, review its reason: {} ({})", new.join(", "), row.reason, row.issue),
      });
    }
  }
  warnings
}

fn inspect(root: &Path, choice: &BaseChoice) -> Result<Report, String> {
  let named = named_sources(root).map_err(|err| format!("{TARGETS_DIR}: cannot read targets: {err}"))?;
  let unreadable = |err: String| format!("{BASELINE}: cannot read the list: {err}");
  let baseline = read_text(&root.join(BASELINE)).and_then(|text| parse_baseline(&text)).map_err(unreadable)?;
  let base = load_base(root, choice).map_err(unreadable)?;
  let mut faults = source_faults(&named, &baseline);
  if let Some(base) = &base {
    let growth = debt_growth(root, base, &baseline);
    faults.extend(growth.map_err(|err| format!("{BASELINE}: cannot compare with {}: {err}", base.commit))?);
  }
  Ok(Report { faults, warnings: warnings(&baseline, base.as_ref()) })
}

/// Prints the report. Returns whether there is no fault.
fn check(root: &Path, choice: &BaseChoice) -> bool {
  let root = fs::canonicalize(root).unwrap_or_else(|_| root.to_owned());
  let Report { faults, warnings } =
    inspect(&root, choice).unwrap_or_else(|fault| Report { faults: vec![fault], ..Report::default() });
  let annotates = env::var("GITHUB_ACTIONS").as_deref() == Ok("true");
  for Warning { rule, file, text } in &warnings {
    eprintln!("warning[{rule}]: {file}: {text}");
    if annotates {
      println!("::warning file={file},title={rule}::{text}");
    }
  }
  for fault in &faults {
    eprintln!("{fault}");
  }
  println!("lean kernel target check: {} violations, {} warnings", faults.len(), warnings.len());
  faults.is_empty()
}

fn parse_args(args: &[String]) -> Option<(PathBuf, BaseChoice)> {
  let (mut root, mut base, mut skips_base) = (PathBuf::from("."), None, false);
  let mut args = args.iter().map(String::as_str);
  while let Some(arg) = args.next() {
    if arg == "--no-base" {
      skips_base = true;
      continue;
    }
    let (flag, value) = match arg.split_once('=') {
      | Some((flag, value)) => (flag, value),
      | None => (arg, args.next().filter(|value| !value.starts_with('-'))?),
    };
    match flag {
      | "--root" => root = PathBuf::from(value),
      | "--base" => base = Some(value.to_owned()),
      | _ => return None,
    }
  }
  match (base, skips_base) {
    | (Some(_), true) => None,
    | (Some(base), false) => Some((root, BaseChoice::Commit(base))),
    | (None, true) => Some((root, BaseChoice::Skip)),
    | (None, false) => Some((root, BaseChoice::Detect)),
  }
}

/// Exits 0 without a fault, 1 with one, and 2 when the arguments are wrong.
pub(crate) fn execute(args: &[String]) -> ExitCode {
  let Some((root, base)) = parse_args(args) else {
    eprintln!("{USAGE}");
    return ExitCode::from(2);
  };
  if check(&root, &base) {
    ExitCode::SUCCESS
  } else {
    ExitCode::FAILURE
  }
}
