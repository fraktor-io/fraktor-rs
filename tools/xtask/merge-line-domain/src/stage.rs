// SPDX-License-Identifier: Apache-2.0
//! Merge-line execution stage (`Stage::Serial` = 1, `Stage::Parallel` = 2).
use core::fmt;

/// Merge-line operating stage.
#[derive(Clone, Copy, PartialEq, Eq)]
pub enum Stage {
  /// Stage 1: arm at most one ready PR containing `main`, pause while anything is in the queue,
  /// and update up to two green branches behind `main`.
  Serial,
  /// Stage 2 (default): arm every ready PR regardless of queue occupancy or behind-main status,
  /// track ejected heads with `queue:ejected`, and comment once per conflicting head.
  Parallel,
}

impl fmt::Debug for Stage {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    match self {
      | Self::Serial => f.write_str("Serial"),
      | Self::Parallel => f.write_str("Parallel"),
    }
  }
}
