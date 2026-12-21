// SPDX-License-Identifier: Apache-2.0

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct RefreshNeed {
  pub mq_depth: bool,
  pub queued_heavy_runs: bool,
  pub pr_runners: bool,
}

impl RefreshNeed {
  pub fn any(self) -> bool {
    self.mq_depth || self.queued_heavy_runs || self.pr_runners
  }
}
