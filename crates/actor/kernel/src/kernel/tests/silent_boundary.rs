// SPDX-License-Identifier: Apache-2.0

//! A shard boundary that offers its system nothing.

use crate::kernel::executor::ShardBoundary;

/// No clock, no wake signal and no catcher, as on a target that has none.
pub(crate) struct SilentBoundary;

impl ShardBoundary for SilentBoundary {
  fn close(&self) {}
}
