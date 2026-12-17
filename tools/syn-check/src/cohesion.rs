// SPDX-License-Identifier: Apache-2.0
//! Directory locks are relative to the repository so the base checker can scan another checkout.
use std::{
  collections::{BTreeMap, BTreeSet},
  fs, io,
  path::{Path, PathBuf},
};

use cohesion_domain::{FLAT_LIMIT, PREFIX_LIMIT, contributions, rejects};

use crate::{paths, position::Position, run_error::RunError, violation::Violation};

pub(crate) const ID: &str = "package-cohesion";
type Counts = BTreeMap<(PathBuf, String), u32>;

fn read_locks(path: &Path) -> Result<Counts, RunError> {
  let text = fs::read_to_string(path).map_err(|error| RunError::Io(path.into(), error))?;
  parse(&text)
}

// CI runs the base binary in the candidate checkout. The embedded caps bound
// that checkout's locks while allowing a refactor to tighten or remove them.
fn baseline() -> Result<Counts, RunError> {
  let original = parse(include_str!("../cohesion.lock"))?;
  let path = Path::new("tools/syn-check/cohesion.lock");
  if !Path::new("tools/syn-check").is_dir() {
    return Ok(original);
  }
  let candidate = read_locks(path)?;
  for (key, cap) in &candidate {
    if original.get(key).is_none_or(|prior| cap > prior) {
      return Err(RunError::Io(
        path.into(),
        io::Error::new(io::ErrorKind::InvalidData, format!("new or raised lock for {} {}", key.0.display(), key.1)),
      ));
    }
  }
  Ok(candidate)
}

fn parse(text: &str) -> Result<Counts, RunError> {
  let mut locks = Counts::new();
  for (index, line) in text.lines().enumerate() {
    let invalid = || {
      RunError::Io(
        "cohesion.lock".into(),
        io::Error::new(io::ErrorKind::InvalidData, format!("invalid or duplicate lock on line {}", index + 1)),
      )
    };
    let fields = line.split_whitespace().collect::<Vec<_>>();
    let [dir, group, number] = fields.as_slice() else { return Err(invalid()) };
    let cap = number.parse::<u32>().map_err(|_| invalid())?;
    if !(dir.starts_with("crates/") || dir.starts_with("examples/"))
      || dir.contains('\\')
      || dir.split('/').any(|part| matches!(part, "" | "." | ".."))
      || (*group != "-" && !group.chars().all(|c| c.is_alphanumeric() || c == '_'))
      || cap <= limit(group)
      || locks.insert((PathBuf::from(dir), group.to_string()), cap).is_some()
    {
      return Err(invalid());
    }
  }
  Ok(locks)
}

fn limit(group: &str) -> u32 {
  if group == "-" { FLAT_LIMIT } else { PREFIX_LIMIT }
}

fn relative(path: &Path) -> PathBuf {
  let anchor = path
    .ancestors()
    .find(|p| p.ends_with("crates"))
    .or_else(|| path.ancestors().filter(|p| p.ends_with("examples")).last());
  anchor.and_then(Path::parent).and_then(|p| path.strip_prefix(p).ok()).unwrap_or(path).into()
}

fn canonical(path: &Path) -> Result<PathBuf, RunError> {
  fs::canonicalize(path).map_err(|err| RunError::Io(path.into(), err))
}

fn measure(files: BTreeSet<PathBuf>) -> Counts {
  let mut counts = Counts::new();
  for file in files {
    let (Some(parent), Some(name)) = (file.parent(), file.file_stem()) else { continue };
    let dir = relative(parent);
    for group in
      contributions(&name.to_string_lossy(), paths::is_test_or_build_output(&file), file.with_extension("").is_dir())
    {
      *counts.entry((dir.clone(), group.into())).or_default() += 1;
    }
  }
  counts
}

fn covers(root: &Path, key: &Path) -> bool {
  let scope = relative(root);
  if key.starts_with(&scope) {
    return true;
  }
  if scope.is_absolute() {
    return key.iter().next().is_some_and(|tree| root.join(tree).is_dir());
  }
  // The per-crate CI loop never visits a deleted crate. Check missing siblings here.
  if let Some(parent) = root.parent().filter(|p| p.ends_with("crates"))
    && let Some(name) = key.strip_prefix("crates").ok().and_then(|p| p.iter().next())
  {
    return !parent.join(name).is_dir();
  }
  false
}

pub(crate) fn check(roots: &[PathBuf], files: &[PathBuf], custom: Option<&Path>) -> Result<Vec<Violation>, RunError> {
  let locks = custom.map_or_else(baseline, read_locks)?;
  let dirs = roots.iter().filter(|p| p.is_dir()).collect::<Vec<_>>();
  let covered =
    files.iter().filter(|p| dirs.iter().any(|r| p.starts_with(r))).map(|p| canonical(p)).collect::<Result<_, _>>()?;
  let mut counts = measure(covered);
  let scopes = dirs.iter().map(|p| canonical(p)).collect::<Result<Vec<_>, _>>()?;
  for key in locks.keys() {
    if scopes.iter().any(|root| covers(root, &key.0)) {
      counts.entry(key.clone()).or_default();
    }
  }
  let mut findings = Vec::new();
  for (key, count) in counts {
    let locked = locks.get(&key).copied();
    let (path, group) = key;
    let max = limit(&group);
    if rejects(count, max, locked) {
      let kind = if group == "-" { "flat".into() } else { format!("prefix {group}_") };
      let action = match locked {
        | None => format!("limit {max}, extract a submodule"),
        | Some(cap) if count <= max => format!("remove stale lock {cap}"),
        | Some(cap) if count < cap => format!("lower lock {cap}"),
        | Some(cap) => format!("exceeds lock {cap}"),
      };
      findings.push(Violation {
        rule: ID.into(),
        path,
        position: Position::START,
        message: format!("{kind}: {count} leaves, {action}"),
      });
    }
  }
  Ok(findings)
}
