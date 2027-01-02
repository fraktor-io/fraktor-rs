// SPDX-License-Identifier: Apache-2.0
//! The shard of each suite. The table of the suites gives the shard of `quint`, and the weights of
//! the crate groups give the shard of `itf-mbt`.
use std::{
  collections::BTreeMap,
  fs,
  path::{Path, PathBuf},
};

use check_domain::{
  matrix_plan::{assign, weight, Cost, Item, MatrixSize},
  replay_shards::{Group, Shard, Shards},
};
use serde_json::Value;

use super::{
  suites::{all_suites, Suite},
  JOB,
};

/// The medians of seven pull request runs of 2027-01-01 with three tests at once. In those runs the
/// actor, the typed actor and the stream crates were the first that their shard built, and the
/// kernel sources and the tools have workspaces of their own. Each other group found crates that an
/// earlier one had built. Its base has 25 seconds more for them, the median until the first shared
/// crates were ready, because it may now have a shard of its own.
const fn cost(group: Group) -> Cost {
  match group {
    | Group::Actor => Cost { base: 263, longest: 40, test: 44 },
    | Group::ActorAdaptor => Cost { base: 75, longest: 33, test: 80 },
    | Group::ActorTyped => Cost { base: 156, longest: 60, test: 135 },
    | Group::Edge => Cost { base: 88, longest: 25, test: 72 },
    // `unstarted_queue_mbt_rejects_each_mutant` is the longest: 402 seconds since 992d9aabc4, which
    // holds a lock through each send, and 2 seconds before it.
    | Group::KernelSource => Cost { base: 71, longest: 402, test: 146 },
    | Group::Persistence => Cost { base: 97, longest: 51, test: 95 },
    | Group::Remote => Cost { base: 182, longest: 146, test: 191 },
    | Group::Stream => Cost { base: 124, longest: 138, test: 32 },
    | Group::StreamUsers => Cost { base: 192, longest: 36, test: 247 },
    | Group::Tools => Cost { base: 43, longest: 11, test: 14 },
  }
}

/// The groups in the order of `Group::ALL`, each with its weight in seconds.
pub(crate) fn items(root: &Path) -> Result<Vec<Item>, String> {
  let replays = registered(root)?;
  let item = |group| Item { weight: weight(cost(group), replays.get(&group).copied().unwrap_or(0)), shard: 0 };
  Ok(Group::ALL.map(item).to_vec())
}

/// How many replays of the job `quint` each group has in `mbt-replays/`.
fn registered(root: &Path) -> Result<BTreeMap<Group, u64>, String> {
  let mut count = BTreeMap::new();
  for (path, row) in registered_rows(root, JOB)? {
    let unit = row["package"].as_str().or(row["manifest"].as_str()).unwrap_or_default();
    let suite = all_suites().find(|suite| suite.unit() == unit);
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
    all_suites().filter_map(|suite| Some((suite.unit(), self.shards(suite).owner()?)))
  }

  /// `K/N`, as the checks of the replays take it.
  pub(super) fn label(&self) -> String {
    format!("{}/{}", self.shard.number, self.shard.shards)
  }
}
