// SPDX-License-Identifier: Apache-2.0

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct PullBoostPolicy {
  pub base_cap: u32,
  pub boost_max_ready: u32,
  pub target_mq_depth: u32,
  pub hard_max_ready: u32,
}
