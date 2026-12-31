// SPDX-License-Identifier: Apache-2.0
//! The weights of the steps of `check-tools`. A step is one part: it runs on one shard as a whole.
use std::path::Path;

use check_domain::matrix_plan::Item;
use workflows_domain::contract::TOOLS_STEPS;

use crate::replay_pool::registered_rows;

/// What a step takes on a runner of the `fraktor-pr` pool.
struct Cost {
  /// Seconds for all but the registered replays: the builds, Clippy and the other tests.
  base:     u64,
  /// The manifest of its registered replays.
  manifest: &'static str,
  /// Hundredths of a second for each of them.
  replay:   u64,
}

/// Measured in a run of both shards on 2026-12-30, in the order of `TOOLS_STEPS`.
const COSTS: [Cost; TOOLS_STEPS.len()] = [
  Cost { base: 12, manifest: "tools/xtask/draft-ready/Cargo.toml", replay: 0 },
  Cost { base: 51, manifest: "tools/xtask/Cargo.toml", replay: 158 },
  Cost { base: 118, manifest: "tools/xtask/xtask/Cargo.toml", replay: 364 },
  Cost { base: 2, manifest: "tools/lean/correspondence/Cargo.toml", replay: 0 },
  Cost { base: 8, manifest: "tools/quint-shards-domain/Cargo.toml", replay: 0 },
  Cost { base: 11, manifest: "tools/syn-check/Cargo.toml", replay: 33 },
];

/// The steps in the order of `TOOLS_STEPS`, each with its weight in seconds.
pub(super) fn items(root: &Path) -> Result<Vec<Item>, String> {
  let rows = registered_rows(root, "check")?;
  let weight = |Cost { base, manifest, replay }: &Cost| {
    let replays = rows.iter().filter(|(_, row)| row["manifest"] == *manifest).count() as u64;
    base + (replays * replay).div_ceil(100)
  };
  Ok(COSTS.iter().map(|cost| Item { weight: weight(cost), shard: 0 }).collect())
}
