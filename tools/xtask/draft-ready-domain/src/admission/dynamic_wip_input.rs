// SPDX-License-Identifier: Apache-2.0

#[derive(Clone, Copy, Debug)]
pub struct DynamicWipInput<'a> {
  pub raw_cap: &'a str,
  pub raw_boost_max_ready: &'a str,
  pub raw_target_mq_depth: &'a str,
  pub mq_depth: u32,
  pub active: u32,
  pub raw_max_queued: &'a str,
  pub queued_heavy_runs: Option<u32>,
  pub raw_min_free_pr_runners: &'a str,
  pub free_pr_runners: Option<u32>,
}
