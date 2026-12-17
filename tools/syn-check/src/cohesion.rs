// SPDX-License-Identifier: Apache-2.0
//! Directory locks are relative to the repository so the base checker can scan another checkout.
use std::{
  collections::{BTreeMap, BTreeSet},
  fs, io,
  path::{Path, PathBuf},
};

use cohesion_domain::{FLAT_LIMIT, PREFIX_LIMIT, contributions, rejects};

use crate::{paths, position::Position, remediation::Remediation, run_error::RunError, violation::Violation};

pub(crate) const ID: &str = "package-cohesion";
pub(crate) const HELP: &str = "Group related files into a cohesive `<name>/` submodule with a `<name>.rs` entry point, migrate all callers directly with zero backward-compatibility re-export shims, and tighten or remove the corresponding row in `tools/syn-check/cohesion.lock`.";
type Counts = BTreeMap<(PathBuf, String), u32>;

fn read_locks(path: &Path) -> Result<Counts, RunError> {
  let text = fs::read_to_string(path).map_err(|error| RunError::Io(path.into(), error))?;
  parse(&text)
}

// CI runs the base binary in the candidate checkout. The embedded caps bound
// that checkout's locks while allowing a refactor to tighten or remove them.
fn baseline(checkout: &Path) -> Result<Counts, RunError> {
  let checker = checkout.join("tools/syn-check");
  if !checker.is_dir() {
    return Ok(Counts::new());
  }
  let original = parse(include_str!("../cohesion.lock"))?;
  let path = checker.join("cohesion.lock");
  let candidate = read_locks(&path)?;
  for (key, cap) in &candidate {
    if original.get(key).is_none_or(|prior| cap > prior) {
      return Err(RunError::Io(
        path,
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

fn checkout_root(path: &Path) -> &Path {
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

fn canonical(path: &Path) -> Result<PathBuf, RunError> {
  fs::canonicalize(path).map_err(|err| RunError::Io(path.into(), err))
}

fn measure(files: BTreeSet<PathBuf>) -> Counts {
  let mut counts = Counts::new();
  for file in files {
    let (Some(parent), Some(name)) = (file.parent(), file.file_stem()) else { continue };
    let dir = parent.to_path_buf();
    for group in
      contributions(&name.to_string_lossy(), paths::is_test_or_build_output(&file), file.with_extension("").is_dir())
    {
      *counts.entry((dir.clone(), group.into())).or_default() += 1;
    }
  }
  counts
}

fn covers(checkout: &Path, root: &Path, key: &Path) -> bool {
  if root == checkout {
    return key.iter().next().is_some_and(|tree| root.join(tree).is_dir());
  }
  if checkout.join(key).starts_with(root) {
    return true;
  }
  // The per-crate CI loop never visits a deleted crate. Check missing siblings here.
  let Some(parent) = root.parent().filter(|p| p.ends_with("crates")) else { return false };
  let Some(name) = key.strip_prefix("crates").ok().and_then(|p| p.iter().next()) else { return false };
  !parent.join(name).is_dir()
}

pub(crate) fn check(roots: &[PathBuf], files: &[PathBuf], custom: Option<&Path>) -> Result<Vec<Violation>, RunError> {
  // Keep identical repository-relative keys in different checkouts independent.
  let mut workspaces = BTreeMap::<PathBuf, Vec<&PathBuf>>::new();
  for root in roots.iter().filter(|p| p.is_dir()) {
    let absolute = canonical(root)?;
    let checkout = checkout_root(&absolute).to_path_buf();
    workspaces.entry(checkout).or_default().push(root);
  }
  let lock_label =
    custom.map(|p| p.display().to_string()).unwrap_or_else(|| "tools/syn-check/cohesion.lock".to_string());
  let mut findings = Vec::new();
  for (checkout, dirs) in workspaces {
    let locks = custom.map_or_else(|| baseline(&checkout), read_locks)?;
    let covered =
      files.iter().filter(|p| dirs.iter().any(|r| p.starts_with(r))).map(|p| canonical(p)).collect::<Result<_, _>>()?;
    let mut counts = measure(covered);
    let scopes = dirs.iter().map(|p| canonical(p)).collect::<Result<Vec<_>, _>>()?;
    for key in locks.keys() {
      if scopes.iter().any(|root| covers(&checkout, root, &key.0)) {
        counts.entry((checkout.join(&key.0), key.1.clone())).or_default();
      }
    }
    findings.extend(judge(&checkout, counts, &locks, &lock_label));
  }
  Ok(findings)
}

fn judge(checkout: &Path, counts: Counts, locks: &Counts, lock_label: &str) -> Vec<Violation> {
  let mut findings = Vec::new();
  for ((dir, group), count) in counts {
    let path = dir.strip_prefix(checkout).unwrap_or(&dir).to_path_buf();
    let locked = locks.get(&(path.clone(), group.clone())).copied();
    let max = limit(&group);
    if rejects(count, max, locked) {
      let kind = if group == "-" { "flat".into() } else { format!("prefix {group}_") };
      let (action, help) = match locked {
        | None => (
          format!("limit {max}, extract a submodule"),
          Remediation::from_non_empty(format!(
            "Group related files into a cohesive `<name>/` submodule with a `<name>.rs` entry point, migrate all callers directly with zero backward-compatibility re-export shims, and keep `{lock_label}` caps strictly non-increasing."
          )),
        ),
        | Some(cap) if count <= max => (
          format!("remove stale lock {cap}"),
          Remediation::from_non_empty(format!(
            "Delete this obsolete row from `{lock_label}` because the directory is now within the default cohesion limit."
          )),
        ),
        | Some(cap) if count < cap => (
          format!("lower lock {cap}"),
          Remediation::from_non_empty(format!(
            "Lower this row's cap to {count} in `{lock_label}` so the directory ratchet stays tight."
          )),
        ),
        | Some(cap) => (
          format!("exceeds lock {cap}"),
          Remediation::from_non_empty(format!(
            "Group related files into a cohesive `<name>/` submodule with a `<name>.rs` entry point, migrate all callers directly with zero backward-compatibility re-export shims, and keep `{lock_label}` caps strictly non-increasing."
          )),
        ),
      };
      findings.push(Violation {
        rule: ID.into(),
        path,
        position: Position::START,
        message: format!("{kind}: {count} leaves, {action}"),
        help,
      });
    }
  }
  findings
}
