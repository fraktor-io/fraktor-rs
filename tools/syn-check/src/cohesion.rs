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
  if !path.parent().unwrap().is_dir() {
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
    if !dir.starts_with("crates/")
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
  for ancestor in path.ancestors() {
    if ancestor.ends_with("crates") {
      return Path::new("crates").join(path.strip_prefix(ancestor).unwrap());
    }
  }
  path.to_owned()
}

fn measure<'a>(files: impl Iterator<Item = &'a PathBuf>) -> Counts {
  let mut counts = Counts::new();
  for file in files {
    let dir = relative(file.parent().unwrap());
    let stem = file.file_stem().unwrap().to_string_lossy();
    for group in contributions(&stem, paths::is_test_or_build_output(file), file.with_extension("").is_dir()) {
      *counts.entry((dir.clone(), group.into())).or_default() += 1;
    }
  }
  counts
}

pub(crate) fn check(roots: &[PathBuf], files: &[PathBuf], custom: Option<&Path>) -> Result<Vec<Violation>, RunError> {
  let locks = custom.map_or_else(baseline, read_locks)?;
  // A single-file invocation has no complete directory to judge.
  let dirs = roots.iter().filter(|root| root.is_dir()).collect::<Vec<_>>();
  let covered = files.iter().filter(|file| dirs.iter().any(|root| file.starts_with(root)));
  let mut counts = measure(covered);
  let scopes = dirs.iter().map(|root| relative(root)).collect::<BTreeSet<_>>();
  for key in locks.keys() {
    if scopes.iter().any(|root| key.0.starts_with(root) || (root == Path::new(".") && Path::new("crates").is_dir())) {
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
