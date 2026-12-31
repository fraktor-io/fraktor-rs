// SPDX-License-Identifier: Apache-2.0
//! The setup of `check-tests`. Every pull request waits for this job after the last test shard, and
//! it only joins what the shards uploaded, so it installs nothing that none of its steps uses.
use serde_json::Value;

use super::check_tools::has_registry_cache;

/// Every action that a step of `check-tests` needs. Another one costs time on the critical path.
const ACTIONS: [&str; 5] = [
  "actions/checkout",
  "./.github/actions/workspace-rust",
  "Swatinem/rust-cache",
  "./.github/actions/cargo-build-jobs",
  "actions/download-artifact",
];

/// The words of a command that fetches or starts a tool for the test shards: `makers`, both
/// commands that provide nextest, and uv.
const TOOL_WORDS: [&str; 5] = ["makers", "--download", "install-nextest", "uv", "uvx"];

fn action(step: &Value) -> Option<&str> {
  step["uses"].as_str().map(|uses| uses.split('@').next().unwrap_or(uses))
}

/// `check-tests` uses only the reviewed actions, provides no tool of the test shards, and caches
/// the registry of the workspaces that it builds, which leaves out the root workspace.
pub(super) fn only_used_setup(steps: &[Value]) -> bool {
  if let Some(unused) = steps.iter().filter_map(action).find(|name| !ACTIONS.contains(name)) {
    eprintln!("check-tests uses {unused}, which none of its steps needs");
    return false;
  }
  let mut words = steps.iter().filter_map(|step| step["run"].as_str()).flat_map(str::split_whitespace);
  if let Some(tool) = words.find(|word| TOOL_WORDS.contains(word)) {
    eprintln!("check-tests runs {tool}, which only the test shards need");
    return false;
  }
  let jobs_at = steps.iter().position(|step| action(step) == Some("./.github/actions/cargo-build-jobs"));
  if !has_registry_cache("check-tests", "check-tests-xtask", steps, jobs_at) {
    eprintln!("expected check-tests to cache only the registry of tools/xtask, before cargo-build-jobs");
    return false;
  }
  true
}
