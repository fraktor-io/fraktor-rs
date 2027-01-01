// SPDX-License-Identifier: Apache-2.0
//! Directory locks are relative to the repository so the base checker can scan another checkout.
use std::{
  collections::{BTreeMap, BTreeSet},
  fmt, fs, io,
  path::{Component, Path, PathBuf},
};

use cohesion_domain::{
  DirFacts, FLAT_LIMIT, LockSource, Metric, PREFIX_LIMIT, Verdict, contributions, head_joins, is_leaf, judge,
  lock_source,
};

use crate::{
  base_files, cargo_targets::CargoTargets, cohesion_lock::CohesionLock, paths, position::Position,
  remediation::Remediation, run_error::RunError, violation::Violation,
};

pub(crate) const ID: &str = "package-cohesion";
pub(crate) const HELP: &str = "Group related files into a cohesive `<name>/` submodule with a `<name>.rs` entry point, migrate all callers directly with zero backward-compatibility re-export shims, and tighten or remove the corresponding row in `tools/syn-check/cohesion.lock`.";
pub(crate) const LOCK: &str = "tools/syn-check/cohesion.lock";

#[cfg(test)]
#[path = "cohesion_test.rs"]
mod tests;

struct EmbeddedBase<'a> {
  rows: &'a str,
  files: &'a [(&'a str, &'a str)],
}

const EMBEDDED: EmbeddedBase<'static> =
  EmbeddedBase { rows: include_str!("../cohesion.lock"), files: include!(concat!(env!("OUT_DIR"), "/base_files.rs")) };

/// The metric a count or a lock row is about. A lock row writes `Flat` as `-`.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) enum Group {
  Flat,
  Prefix(String),
}

impl From<Metric<'_>> for Group {
  fn from(metric: Metric<'_>) -> Self {
    match metric {
      | Metric::Flat => Group::Flat,
      | Metric::Prefix(prefix) => Group::Prefix(prefix.to_string()),
    }
  }
}

impl fmt::Display for Group {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    match self {
      | Group::Flat => f.write_str("-"),
      | Group::Prefix(prefix) => f.write_str(prefix),
    }
  }
}

type Key = (PathBuf, Group);

#[derive(Clone, Copy)]
pub(crate) struct Row {
  cap: u32,
  pub(crate) issue: Option<u32>,
}

pub(crate) type Rows = BTreeMap<Key, Row>;

/// The rows a scan is judged against, and the files the base had in each locked directory.
struct Ratchet {
  base: Rows,
  cand: Rows,
  base_files: Option<BTreeMap<PathBuf, BTreeSet<String>>>,
}

/// What one scan of a checkout found: files per metric and leaf file names per directory.
#[derive(Default)]
struct Measure {
  counts: BTreeMap<Key, u32>,
  leaves: BTreeMap<PathBuf, BTreeSet<String>>,
  /// Prefix groups a head file joined.
  heads: BTreeSet<Key>,
}

pub(crate) fn read_rows(path: &Path) -> Result<Rows, RunError> {
  let text = fs::read_to_string(path).map_err(|error| RunError::Io(path.into(), error))?;
  parse(&text)
}

pub(crate) fn invalid_data(path: &Path, message: String) -> RunError {
  RunError::Io(path.into(), io::Error::new(io::ErrorKind::InvalidData, message))
}

// CI runs the base binary in the candidate checkout. The embedded rows and files bound
// that checkout's rows and locked directories while allowing a refactor to shrink them.
fn ratchet(checkout: &Path, source: &CohesionLock, embedded: &EmbeddedBase<'_>) -> Result<Ratchet, RunError> {
  if let CohesionLock::External(path) = source {
    let rows = exempt_removed(checkout, read_rows(path)?);
    return Ok(Ratchet { base: rows.clone(), cand: rows, base_files: None });
  }
  if matches!(source, CohesionLock::Embedded) && !checkout.join("tools/syn-check").is_dir() {
    return Ok(Ratchet { base: Rows::new(), cand: Rows::new(), base_files: None });
  }
  let cand = exempt_removed(checkout, read_rows(&checkout.join(LOCK))?);
  let mut files = BTreeMap::<PathBuf, BTreeSet<String>>::new();
  let rows = if let CohesionLock::Base(path) = source {
    let path = canonical(path)?;
    let Some(root) = path.ancestors().find(|dir| dir.join(LOCK) == path) else {
      return Err(invalid_data(&path, "expected <base>/tools/syn-check/cohesion.lock".into()));
    };
    if root == checkout {
      return Err(invalid_data(&path, "expected a separate base checkout".into()));
    }
    let rows = read_rows(&path)?;
    for (dir, _) in rows.keys() {
      files.entry(dir.clone()).or_insert_with(|| base_files::rust_files(&root.join(dir)));
    }
    rows
  } else {
    for (dir, name) in embedded.files {
      files.entry(PathBuf::from(dir)).or_default().insert(name.to_string());
    }
    parse(embedded.rows)?
  };
  let base = exempt_removed(checkout, rows);
  Ok(Ratchet { base, cand, base_files: Some(files) })
}

// Rows for Cargo target roots are ignored, so they can be deleted after this checker lands.
fn exempt_removed(checkout: &Path, rows: Rows) -> Rows {
  rows.into_iter().filter(|((dir, _), _)| !is_target_root(checkout, dir)).collect()
}

fn parse(text: &str) -> Result<Rows, RunError> {
  let mut rows = Rows::new();
  for (index, line) in text.lines().enumerate() {
    let invalid =
      || invalid_data(Path::new("cohesion.lock"), format!("invalid or duplicate lock on line {}", index + 1));
    let fields = line.split_whitespace().collect::<Vec<_>>();
    let (dir, group, number, issue) = match fields.as_slice() {
      | [dir, group, number] => (*dir, *group, *number, None),
      | [dir, group, number, issue] => {
        let id = issue.strip_prefix('#').and_then(|id| id.parse::<u32>().ok()).filter(|id| *id > 0);
        (*dir, *group, *number, Some(id.ok_or_else(invalid)?))
      },
      | _ => return Err(invalid()),
    };
    let cap = number.parse::<u32>().map_err(|_| invalid())?;
    if !(dir.starts_with("crates/") || dir.starts_with("examples/"))
      || dir.contains('\\')
      || dir.split('/').any(|part| matches!(part, "" | "." | ".."))
      || (group != "-" && !group.chars().all(|c| c.is_alphanumeric() || c == '_'))
    {
      return Err(invalid());
    }
    let group = if group == "-" { Group::Flat } else { Group::Prefix(group.to_string()) };
    if cap <= limit(&group) || rows.insert((PathBuf::from(dir), group), Row { cap, issue }).is_some() {
      return Err(invalid());
    }
  }
  Ok(rows)
}

fn limit(group: &Group) -> u32 {
  match group {
    | Group::Flat => FLAT_LIMIT,
    | Group::Prefix(_) => PREFIX_LIMIT,
  }
}

pub(crate) fn checkout_root(path: &Path) -> &Path {
  for dir in path.ancestors() {
    if dir.join("tools/syn-check").is_dir() {
      return dir;
    }
    if dir.ends_with("crates") {
      return dir.parent().unwrap_or(dir);
    }
    if dir.ends_with("examples") {
      let parent = dir.parent().unwrap_or(dir);
      if !parent.ends_with("examples") || parent.join("tools/syn-check").is_dir() {
        return parent;
      }
    }
    if dir.join("crates").is_dir() {
      return dir;
    }
  }
  path
}

pub(crate) fn canonical(path: &Path) -> Result<PathBuf, RunError> {
  fs::canonicalize(path).map_err(|err| RunError::Io(path.into(), err))
}

/// The first `relative` file above a canonical scanned path, in root then file order.
pub(crate) fn checkout_file(roots: &[PathBuf], files: &[PathBuf], relative: &str) -> Result<Option<PathBuf>, RunError> {
  let mut first_error = None;
  for path in roots.iter().chain(files) {
    let absolute = match canonical(path) {
      | Ok(path) => path,
      | Err(error) => {
        if first_error.is_none() {
          first_error = Some(error);
        }
        continue;
      },
    };
    if let Some(found) = absolute.ancestors().map(|dir| dir.join(relative)).find(|file| file.is_file()) {
      return Ok(Some(found));
    }
  }
  match first_error {
    | Some(error) => Err(error),
    | None => Ok(None),
  }
}

fn is_package(dir: &Path) -> bool {
  fs::read_to_string(dir.join("Cargo.toml")).is_ok_and(|text| text.lines().any(|line| line.trim() == "[package]"))
}

/// Whether a repository-relative directory is, or lies under, `<package>/tests`,
/// `<package>/examples`, `<package>/benches`, or `<package>/src/bin`. Cargo discovers those files as targets.
fn is_target_root(checkout: &Path, dir: &Path) -> bool {
  let parts: Vec<_> =
    dir.components().filter_map(|part| if let Component::Normal(name) = part { Some(name) } else { None }).collect();
  (0..parts.len()).any(|index| {
    let package =
      |depth: usize| is_package(&parts[..depth].iter().fold(checkout.to_path_buf(), |path, part| path.join(part)));
    match parts[index].to_str() {
      | Some("tests" | "examples" | "benches") => package(index),
      | Some("bin") => index > 0 && parts[index - 1] == "src" && package(index - 1),
      | _ => false,
    }
  })
}

/// Whether `name` in `dir` is a file Cargo compiles as a crate root: `src/lib.rs` or
/// `src/main.rs` of a package, or the package's `build.rs`.
fn is_crate_root(dir: &Path, name: &str) -> bool {
  match name {
    | "lib.rs" | "main.rs" => dir.ends_with("src") && dir.parent().is_some_and(is_package),
    | "build.rs" => is_package(dir),
    | _ => false,
  }
}

// Classify on the repository-relative path, so a checkout below `tests` or `target` still counts.
fn measure(checkout: &Path, files: BTreeSet<PathBuf>) -> Measure {
  let mut found = Measure::default();
  let mut heads = Vec::new();
  for file in files {
    let (Some(parent), Some(stem), Some(name)) = (file.parent(), file.file_stem(), file.file_name()) else { continue };
    let relative = file.strip_prefix(checkout).unwrap_or(&file);
    let stem = stem.to_string_lossy();
    let test_or_output = paths::is_test_or_build_output(relative);
    let target_root = relative.parent().is_some_and(|dir| is_target_root(checkout, dir));
    let crate_root = is_crate_root(parent, &name.to_string_lossy());
    let mod_file = stem == "mod";
    let leaf = is_leaf(test_or_output, target_root, crate_root, file.with_extension("").is_dir(), mod_file);
    heads.push((
      parent.to_path_buf(),
      stem.to_string(),
      is_leaf(test_or_output, target_root, crate_root, false, mod_file),
    ));
    if leaf {
      let dir = parent.strip_prefix(checkout).unwrap_or(parent).to_path_buf();
      found.leaves.entry(dir).or_default().insert(name.to_string_lossy().into_owned());
    }
    for group in contributions(&stem, leaf) {
      *found.counts.entry((parent.to_path_buf(), group.into())).or_default() += 1;
    }
  }
  // A head joins the group its members formed, so every member is counted before any head.
  for (dir, stem, candidate) in heads {
    let key = (dir, Group::Prefix(stem));
    let members = found.counts.get(&key).copied().unwrap_or(0);
    if head_joins(candidate, members) {
      found.counts.insert(key.clone(), members + 1);
      found.heads.insert(key);
    }
  }
  found
}

fn covers(checkout: &Path, root: &Path, key: &Path, targets: Option<&CargoTargets>) -> bool {
  if root == checkout {
    return key.iter().next().is_some_and(|tree| root.join(tree).is_dir());
  }
  if checkout.join(key).starts_with(root) {
    return true;
  }
  // The per-crate CI loop never visits a deleted crate. Check missing siblings here
  // regardless of crate directory depth under `crates/`.
  let crates_dir = checkout.join("crates");
  if !root.starts_with(&crates_dir) || root == crates_dir || !key.starts_with("crates") {
    return false;
  }
  let target = checkout.join(key);
  if let Some(targets) = targets {
    return !targets.package_dirs.iter().any(|pkg| target.starts_with(pkg));
  }
  !target.is_dir()
    && !target
      .ancestors()
      .skip(1)
      .take_while(|ancestor| *ancestor != crates_dir)
      .any(|ancestor| ancestor.join("Cargo.toml").is_file() || ancestor.join("src").is_dir())
}

pub(crate) fn refuse_external_lock(
  roots: &[PathBuf],
  files: &[PathBuf],
  source: &CohesionLock,
) -> Result<(), RunError> {
  if let CohesionLock::External(_) = source {
    let lock = checkout_file(roots, files, LOCK)?;
    if lock_source(true, lock.is_some()) == LockSource::Refused
      && let Some(lock) = lock
    {
      return Err(RunError::Io(
        lock,
        io::Error::new(
          io::ErrorKind::InvalidInput,
          "--cohesion-baseline is refused inside a checkout that has its own lock; the embedded base lock judges it",
        ),
      ));
    }
  }
  Ok(())
}

pub(crate) fn check(roots: &[PathBuf], files: &[PathBuf], source: &CohesionLock) -> Result<Vec<Violation>, RunError> {
  refuse_external_lock(roots, files, source)?;
  // Keep identical repository-relative keys in different checkouts independent.
  let mut workspaces = BTreeMap::<PathBuf, Vec<&PathBuf>>::new();
  for root in roots.iter().filter(|p| p.is_dir()) {
    let absolute = canonical(root)?;
    let checkout = checkout_root(&absolute).to_path_buf();
    workspaces.entry(checkout).or_default().push(root);
  }
  let lock_label = match source {
    | CohesionLock::External(path) => path.display().to_string(),
    | _ => LOCK.to_string(),
  };
  let mut findings = Vec::new();
  for (checkout, dirs) in workspaces {
    let ratchet = ratchet(&checkout, source, &EMBEDDED)?;
    let covered =
      files.iter().filter(|p| dirs.iter().any(|r| p.starts_with(r))).map(|p| canonical(p)).collect::<Result<_, _>>()?;
    let mut found = measure(&checkout, covered);
    let scopes = dirs.iter().map(|p| canonical(p)).collect::<Result<Vec<_>, _>>()?;
    let manifest = checkout.join("Cargo.toml");
    let targets = if manifest.is_file() {
      Some(CargoTargets::read(&checkout).map_err(|message| invalid_data(&manifest, message))?)
    } else {
      None
    };
    for key in ratchet.cand.keys() {
      if scopes.iter().any(|root| covers(&checkout, root, &key.0, targets.as_ref())) {
        found.counts.entry((checkout.join(&key.0), key.1.clone())).or_default();
      }
    }
    findings.extend(report(&checkout, found, &ratchet, &lock_label));
  }
  Ok(findings)
}

/// Leaf file names of `dir` absent from the base checkout's copy of that directory.
fn added_leaves(found: &Measure, ratchet: &Ratchet, dir: &Path) -> Vec<String> {
  let (Some(files), Some(leaves)) = (&ratchet.base_files, found.leaves.get(dir)) else { return Vec::new() };
  let base = files.get(dir);
  leaves.iter().filter(|name| base.is_none_or(|base| !base.contains(*name))).cloned().collect()
}

fn report(checkout: &Path, found: Measure, ratchet: &Ratchet, lock_label: &str) -> Vec<Violation> {
  let mut findings = Vec::new();
  for ((dir, group), count) in &found.counts {
    let path = dir.strip_prefix(checkout).unwrap_or(dir).to_path_buf();
    let key = (path.clone(), group.clone());
    let cand = ratchet.cand.get(&key).copied();
    let base = ratchet.base.get(&key).copied();
    let added = added_leaves(&found, ratchet, &path);
    let facts = DirFacts {
      count: *count,
      limit: limit(group),
      base_cap: base.map(|row| row.cap),
      cand_cap: cand.map(|row| row.cap),
      added_leaf: !added.is_empty(),
    };
    let verdict = judge(facts);
    if verdict == Verdict::Clean {
      continue;
    }
    let kind = match group {
      | Group::Flat => "flat".to_string(),
      | Group::Prefix(prefix) => format!("prefix {prefix}_"),
    };
    let size = match group {
      | Group::Prefix(prefix) if found.heads.contains(&(dir.clone(), group.clone())) => {
        format!("{count} files ({} leaves and the head {prefix}.rs)", count - 1)
      },
      | _ => format!("{count} leaves"),
    };
    let tracked = cand.and_then(|row| row.issue).map(|issue| format!(" (tracked in #{issue})")).unwrap_or_default();
    let (action, help) = explain(verdict, &facts, &added, lock_label);
    findings.push(Violation {
      rule: ID.into(),
      path,
      position: Position::START,
      message: format!("{kind}: {size}, {action}{tracked}"),
      help: Remediation::from_non_empty(help),
    });
  }
  findings
}

fn explain(verdict: Verdict, facts: &DirFacts, added: &[String], lock_label: &str) -> (String, String) {
  let extract = format!(
    "Group related files into a cohesive `<name>/` submodule with a `<name>.rs` entry point, migrate all callers directly with zero backward-compatibility re-export shims, and keep `{lock_label}` caps strictly non-increasing."
  );
  let cap = facts.cand_cap.unwrap_or_default();
  match verdict {
    | Verdict::Clean | Verdict::Overflow => (format!("limit {}, extract a submodule", facts.limit), extract),
    | Verdict::Stale => (
      format!("remove stale lock {cap}"),
      format!("Delete this obsolete row from `{lock_label}` because the directory is now within the default cohesion limit."),
    ),
    | Verdict::Tighten => (
      format!("lower lock {cap}"),
      format!("Lower this row's cap to {} in `{lock_label}` so the directory ratchet stays tight.", facts.count),
    ),
    | Verdict::Growth => (format!("exceeds lock {cap}"), extract),
    | Verdict::NewRow => (
      format!("new lock {cap} absent from the base lock"),
      format!("Delete this row from `{lock_label}` and extract a submodule instead; a change can only shrink or remove rows."),
    ),
    | Verdict::RaisedRow => (
      format!("raised lock {cap} above the base lock {}", facts.base_cap.unwrap_or_default()),
      format!("Restore this row in `{lock_label}` to at most its base cap and extract a submodule instead."),
    ),
    | Verdict::ClosedDirAddition => (
      format!("adds {} to a locked directory", added.join(", ")),
      "A locked directory is closed: place the new files in a cohesive `<name>/` submodule, or move files out until the row can be deleted.".to_string(),
    ),
  }
}
