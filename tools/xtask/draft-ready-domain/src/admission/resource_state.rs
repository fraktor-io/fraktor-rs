// SPDX-License-Identifier: Apache-2.0

use super::{BackpressureLimit, RunnerHeadroomLimit};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ResourceState {
  pub backpressure: BackpressureLimit,
  pub queued_heavy_runs: u32,
  pub headroom: RunnerHeadroomLimit,
  pub free_pr_runners: u32,
}
