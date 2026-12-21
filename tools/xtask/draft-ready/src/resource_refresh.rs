// SPDX-License-Identifier: Apache-2.0

use crate::PrRunnerCounts;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ResourceRefresh {
  pub mq_depth: Option<u32>,
  pub queued_heavy_runs: Option<u32>,
  pub pr_runners: Option<PrRunnerCounts>,
}
