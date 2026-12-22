// SPDX-License-Identifier: Apache-2.0

use crate::PrRunnerCounts;

#[derive(Clone, Copy, Debug)]
pub struct Limits<'a> {
  pub raw_cap: &'a str,
  pub raw_boost_max_ready: &'a str,
  pub raw_target_mq_depth: &'a str,
  pub raw_hard_max_ready: &'a str,
  pub mq_depth: u32,
  pub raw_max_queued: &'a str,
  pub queued_heavy_runs: Option<u32>,
  pub raw_min_free_pr_runners: &'a str,
  pub pr_runners: Option<PrRunnerCounts>,
  pub raw_required_reviewers: &'a str,
}
