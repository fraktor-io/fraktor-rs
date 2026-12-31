// SPDX-License-Identifier: Apache-2.0
//! The shard of each suite. The table of the suites gives the shard of `quint`, and the weights of
//! the crate groups give the shard of `itf-mbt`.
use std::{
  collections::BTreeMap,
  fs,
  path::{Path, PathBuf},
};

use check_domain::{
  matrix_plan::{assign, Item, MatrixSize},
  replay_shards::{Group, Shard, Shards},
};
use serde_json::Value;

use super::{
  suites::{Suite, SUITES},
  JOB,
};

/// What a group takes on a runner of the `fraktor-pr` pool.
struct Cost {
  /// Seconds to build and list the suites.
  build:  u64,
  /// Hundredths of a second for each registered replay, with two to four at once.
  replay: u64,
}

/// The medians of eight pull request runs of `itf-mbt` of 2026-12-31.
const fn cost(group: Group) -> Cost {
  match group {
    | Group::Actor => Cost { build: 248, replay: 45 },
    | Group::ActorAdaptor => Cost { build: 45, replay: 89 },
    | Group::ActorTyped => Cost { build: 106, replay: 114 },
    | Group::Edge => Cost { build: 60, replay: 71 },
    | Group::KernelSource => Cost { build: 59, replay: 66 },
    | Group::Persistence => Cost { build: 94, replay: 74 },
    | Group::Remote => Cost { build: 122, replay: 197 },
    | Group::Stream => Cost { build: 130, replay: 42 },
    | Group::Tools => Cost { build: 45, replay: 13 },
  }
}

/// The groups in the order of `Group::ALL`, each with its weight in seconds.
pub(crate) fn items(root: &Path) -> Result<Vec<Item>, String> {
  let replays = registered(root)?;
  let weight = |group: Group| {
    let Cost { build, replay } = cost(group);
    build + (replays.get(&group).copied().unwrap_or(0) * replay).div_ceil(100)
  };
  Ok(Group::ALL.map(|group| Item { weight: weight(group), shard: 0 }).to_vec())
}

/// How many replays of the job `quint` each group has in `mbt-replays/`.
fn registered(root: &Path) -> Result<BTreeMap<Group, u64>, String> {
  let mut count = BTreeMap::new();
  for (path, row) in registered_rows(root, JOB)? {
    let unit = row["package"].as_str().or(row["manifest"].as_str()).unwrap_or_default();
    let suite = SUITES.iter().find(|suite| suite.unit() == unit);
    let suite = suite.ok_or_else(|| format!("{}: no suite of replay-pool tests `{unit}`", path.display()))?;
    *count.entry(suite.group).or_default() += 1;
  }
  Ok(count)
}

/// The registrations in `mbt-replays/` of the replays that `job` runs, each with its file.
pub(crate) fn registered_rows(root: &Path, job: &str) -> Result<Vec<(PathBuf, Value)>, String> {
  let directory = root.join("mbt-replays");
  let mut rows = Vec::new();
  for file in fs::read_dir(&directory).map_err(|error| format!("read {}: {error}", directory.display()))? {
    let path = file.map_err(|error| format!("read {}: {error}", directory.display()))?.path();
    if path.extension().is_none_or(|extension| extension != "json") {
      continue;
    }
    let text = fs::read(&path).map_err(|error| format!("read {}: {error}", path.display()))?;
    let row: Value = serde_json::from_slice(&text).map_err(|error| format!("parse {}: {error}", path.display()))?;
    if row["job"] == job {
      rows.push((path, row));
    }
  }
  Ok(rows)
}

/// One shard, with what decides which suites it runs.
pub(super) struct Plan {
  pub(super) shard: Shard,
  /// The shard of each group of `Group::ALL`. The job `quint` has none.
  groups:           Option<Vec<usize>>,
}

impl Plan {
  /// A shard of the job `quint`.
  pub(super) const fn live(shard: Shard) -> Self {
    Self { shard, groups: None }
  }

  /// A shard of the job `itf-mbt` with `size` shards.
  pub(super) fn cached(number: usize, size: MatrixSize, root: &Path) -> Result<Self, String> {
    let mut items = items(root)?;
    assign(&mut items, size);
    let groups = items.iter().map(|item| item.shard as usize).collect();
    Ok(Self { shard: Shard { number, shards: size.number() as usize }, groups: Some(groups) })
  }

  pub(super) const fn is_cached(&self) -> bool {
    self.groups.is_some()
  }

  pub(super) fn shards(&self, suite: &Suite) -> Shards {
    let position = || Group::ALL.iter().position(|group| *group == suite.group).expect("ALL has each group");
    self.groups.as_ref().map_or(suite.shards, |groups| Shards::One(groups[position()]))
  }

  pub(super) fn runs(&self, suite: &Suite) -> bool {
    self.shard.runs(self.shards(suite))
  }

  pub(super) fn part_of(&self, suite: &Suite) -> Option<usize> {
    self.shard.part_of(self.shards(suite))
  }

  /// The crate of each suite whose tests all run on one shard of this job, with that shard.
  pub(super) fn unit_owners(&self) -> impl Iterator<Item = (&'static str, usize)> + '_ {
    SUITES.iter().filter_map(|suite| Some((suite.unit(), self.shards(suite).owner()?)))
  }

  /// `K/N`, as the checks of the replays take it.
  pub(super) fn label(&self) -> String {
    format!("{}/{}", self.shard.number, self.shard.shards)
  }
}
