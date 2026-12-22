// SPDX-License-Identifier: Apache-2.0
//! Shard ownership filtering matching `scripts/mbt_test_sharding.py` (#1982).
use std::{collections::BTreeMap, fs, path::Path};

use serde_json::Value;

use super::replay_entry::ReplayEntry;

/// A 1-based shard selector `current/total` (`1 <= current <= total`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct ShardSpec {
  pub(super) current: usize,
  pub(super) total:   usize,
}

impl ShardSpec {
  pub(super) fn parse(raw: &str) -> Result<Self, String> {
    let Some((left, right)) = raw.split_once('/') else {
      return Err(format!("invalid --shard `{raw}`; expected K/N with 1 <= K <= N"));
    };
    let current = left.parse::<usize>().map_err(|_| format!("invalid --shard `{raw}`; expected K/N"))?;
    let total = right.parse::<usize>().map_err(|_| format!("invalid --shard `{raw}`; expected K/N"))?;
    if total == 0 || current == 0 || current > total {
      return Err(format!("invalid --shard `{raw}`; expected K/N with 1 <= K <= N"));
    }
    Ok(Self { current, total })
  }
}

/// Parses a `UNIT=SHARD` ownership override.
pub(super) fn parse_unit_owner(raw: &str) -> Result<(String, usize), String> {
  let Some((unit, shard_text)) = raw.split_once('=') else {
    return Err(format!("invalid --unit-owner `{raw}`; expected UNIT=SHARD"));
  };
  let shard = shard_text
    .parse::<usize>()
    .ok()
    .filter(|&n| n >= 1)
    .ok_or_else(|| format!("invalid --unit-owner `{raw}`; expected UNIT=SHARD with SHARD >= 1"))?;
  if unit.is_empty() {
    return Err(format!("invalid --unit-owner `{raw}`; unit name must not be empty"));
  }
  Ok((unit.to_owned(), shard))
}

/// Filters `entries` to those owned by `shard`.
///
/// When `lists_dir` is provided, reads the `mbt_test_selection.py` JSON list
/// files for `job` and applies the exact `owned_by_shard` rule (using recorded
/// `shard_pool` and `unit_owners`). Without `lists_dir`, assigns entries named
/// in `cli_owners` to their owner shard and round-robins the rest by sorted
/// test name.
pub(super) fn filter_by_shard(
  entries: Vec<ReplayEntry>,
  shard: ShardSpec,
  lists_dir: Option<&Path>,
  job: Option<&str>,
  cli_owners: &BTreeMap<String, usize>,
) -> Result<Vec<ReplayEntry>, String> {
  if let Some(dir) = lists_dir {
    let lists = load_lists(dir, job)?;
    let mut owners = extract_unit_owners(&lists);
    for (unit, owner) in cli_owners {
      owners.insert(unit.clone(), *owner);
    }
    return Ok(entries.into_iter().filter(|entry| owned_by_shard(entry, &lists, shard, &owners)).collect());
  }
  let mut unowned = Vec::new();
  let mut kept = Vec::new();
  for entry in entries {
    if let Some(&owner) = cli_owners.get(entry.unit_key()) {
      if owner == shard.current {
        kept.push(entry);
      }
    } else {
      unowned.push(entry);
    }
  }
  unowned.sort_by(|a, b| (&a.step, a.unit_key(), &a.target, &a.test).cmp(&(&b.step, b.unit_key(), &b.target, &b.test)));
  for (index, entry) in unowned.into_iter().enumerate() {
    if (index % shard.total) + 1 == shard.current {
      kept.push(entry);
    }
  }
  Ok(kept)
}

fn load_lists(dir: &Path, job: Option<&str>) -> Result<Vec<Value>, String> {
  let read_dir = fs::read_dir(dir).map_err(|err| format!("read selection lists {}: {err}", dir.display()))?;
  let mut paths = Vec::new();
  for entry in read_dir {
    let path = entry.map_err(|err| format!("read selection lists {}: {err}", dir.display()))?.path();
    if path.extension().is_some_and(|ext| ext == "json") {
      paths.push(path);
    }
  }
  paths.sort();
  let mut records = Vec::new();
  for path in paths {
    let text = fs::read_to_string(&path).map_err(|err| format!("read {}: {err}", path.display()))?;
    let value: Value = serde_json::from_str(&text).map_err(|err| format!("parse {}: {err}", path.display()))?;
    if job.is_none_or(|expected| value["job"].as_str() == Some(expected)) {
      records.push(value);
    }
  }
  if records.is_empty() {
    return Err(format!("no selection list files found in {} for job {:?}", dir.display(), job.unwrap_or("<any>")));
  }
  Ok(records)
}

fn extract_unit_owners(lists: &[Value]) -> BTreeMap<String, usize> {
  let mut owners = BTreeMap::new();
  for record in lists {
    if let Some(map) = record["unit_owners"].as_object() {
      for (unit, value) in map {
        if let Some(shard) = value.as_u64().and_then(|n| usize::try_from(n).ok()) {
          owners.insert(unit.clone(), shard);
        }
      }
    }
  }
  owners
}

fn owned_by_shard(entry: &ReplayEntry, lists: &[Value], shard: ShardSpec, owners: &BTreeMap<String, usize>) -> bool {
  for record in lists {
    if record["step"].as_str() != Some(entry.step.as_str()) {
      continue;
    }
    for binary in record["binaries"].as_array().into_iter().flatten() {
      if builds_entry(entry, binary) {
        if let Some(pool) = binary["shard_pool"].as_array() {
          let position = pool.iter().position(|item| item.as_str() == Some(entry.test.as_str()));
          return match position {
            // Fail closed: an unlisted test is kept so missing evidence is caught.
            | None => true,
            | Some(index) => (index % shard.total) + 1 == shard.current,
          };
        }
      }
    }
  }
  owners.get(entry.unit_key()).copied().unwrap_or(1) == shard.current
}

fn builds_entry(entry: &ReplayEntry, binary: &Value) -> bool {
  if binary["target"].as_str() != Some(entry.target.as_str()) {
    return false;
  }
  match (&entry.package, &entry.manifest) {
    | (Some(package), _) => binary["package"].as_str() == Some(package.as_str()),
    | (None, Some(manifest)) => binary["manifest"].as_str() == Some(manifest.as_str()),
    | (None, None) => false,
  }
}
