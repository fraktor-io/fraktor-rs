// SPDX-License-Identifier: Apache-2.0
//! The weights of the parts of `check-tools`. A part runs on one shard as a whole: a step of
//! `TOOLS_STEPS`, or one test target of the root package of `tools/xtask`.
use std::path::Path;

use check_domain::matrix_plan::{weight, Cost, Item};
use workflows_domain::contract::TOOLS_STEPS;

use super::Work;
use crate::{replay_pool::registered_rows, tool_replays};

/// A step, as it runs on a runner of the `fraktor-pr` pool.
struct Step {
  /// What the step takes, and each of its registered replays. None of them is long.
  cost:    Cost,
  /// The registered replays of the step: their manifest, and their targets unless all count.
  replays: (&'static str, &'static [&'static str]),
}

impl Step {
  const fn new(base: u64, replays: (&'static str, &'static [&'static str]), test: u64) -> Self {
    Self { cost: Cost { base, longest: 0, test }, replays }
  }
}

const XTASK: &str = "tools/xtask/xtask/Cargo.toml";

/// The medians of the pull request runs of 2026-12-31, in the order of `TOOLS_STEPS`.
const STEPS: [Step; TOOLS_STEPS.len()] = [
  Step::new(12, ("tools/xtask/draft-ready/Cargo.toml", &[]), 0),
  Step::new(20, (XTASK, &["pr_readiness"]), 369),
  Step::new(190, (XTASK, &["release", "coverage_mbt"]), 44),
  Step::new(2, ("tools/lean/correspondence/Cargo.toml", &[]), 0),
  Step::new(8, ("tools/quint-shards-domain/Cargo.toml", &[]), 0),
  Step::new(11, ("tools/syn-check/Cargo.toml", &[]), 33),
];

/// Seconds to run a target that `TARGETS` does not name. Those took 0.5 seconds on average.
const OTHER_TARGET: u64 = 1;

/// Seconds to run each target that took 2 seconds or more: the medians of four pull request runs of
/// 2026-12-31. A new target needs no row. One that takes long without a row makes its shard later
/// than planned, and no test is lost. `heavy_dispatch_mbt` was measured on a workstation.
pub(super) const TARGETS: [(&str, u64); 32] = [
  ("matrix_plan_mbt", 119),
  ("claude_review_contract", 72),
  ("makers_mbt", 53),
  ("merge_group_gate_mbt", 50),
  ("check_tools_receipts_mbt", 43),
  ("workflows_policy_mbt", 37),
  ("draft_ready_queued_runs_mbt", 29),
  ("lean_lock", 26),
  ("heavy_dispatch_mbt", 26),
  ("quint_fixture_simulation_mbt", 24),
  ("ledger_scala_cases_read_mbt", 23),
  ("quint_fixtures_mbt", 21),
  ("workflow_runner_allowlist_mbt", 19),
  ("ci_speed_mbt", 18),
  ("spec_separation_mbt", 17),
  ("shard_inventory_mbt", 17),
  ("mq_concurrency_mbt", 16),
  ("workflow_routing_mbt", 15),
  ("fast_gates_execution", 13),
  ("wasm32_check_mbt", 11),
  ("negative_assertions", 11),
  ("merge_group_shards_mbt", 11),
  ("crate_boundary_mbt", 8),
  ("public_api_coverage", 8),
  ("merge_group_split_mbt", 7),
  ("quint_pr_specs_mbt", 6),
  ("merge_line_mbt", 6),
  ("workspace_shard_cli", 4),
  ("bench_report_mbt", 3),
  ("lean_lint", 2),
  ("replay_policy", 2),
  ("week_cadence_mbt", 2),
];

/// The steps in the order of `TOOLS_STEPS`, and then the parts of `tools/xtask` in the order of
/// Cargo, each with its weight in seconds.
pub(super) fn work(root: &Path) -> Result<Work, String> {
  let rows = registered_rows(root, "check")?;
  let step = |Step { cost, replays: (manifest, targets) }: &Step| {
    let counts = |target: &str| targets.is_empty() || targets.contains(&target);
    let own = rows.iter().filter(|(_, row)| row["manifest"] == *manifest && row["target"].as_str().is_some_and(counts));
    weight(*cost, own.count() as u64)
  };
  let target = |part: &String| {
    let known = TARGETS.iter().find(|(name, _)| part.strip_prefix("--test ") == Some(*name));
    known.map_or(OTHER_TARGET, |(_, seconds)| *seconds)
  };
  let parts = tool_replays::parts(root)?;
  let weights = STEPS.iter().map(step).chain(parts.iter().map(target));
  let items = weights.map(|weight| Item { weight, shard: 0 }).collect();
  Ok(Work { items, names: TOOLS_STEPS.into_iter().map(str::to_owned).chain(parts).collect() })
}
