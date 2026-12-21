// SPDX-License-Identifier: Apache-2.0

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct PrRunnerCounts {
  pub online: u32,
  pub busy: u32,
}
