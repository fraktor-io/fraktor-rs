// SPDX-License-Identifier: Apache-2.0
//! What a control cycle does after a count of the runners.

use crate::Decision;

/// What a control cycle does after a count of the runners (#2494).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Cycle {
  /// The runners are too few for the current concurrency, but not yet for long enough. Wait
  /// `RECOUNT_INTERVAL_SECS` and count them again. Nothing is written.
  Recount,
  /// The cycle ends with this decision.
  Decided(Decision),
}
