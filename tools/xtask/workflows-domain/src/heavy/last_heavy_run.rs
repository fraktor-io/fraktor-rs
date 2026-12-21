// SPDX-License-Identifier: Apache-2.0
//! Observed state of one workflow's last hourly heavy run on `main` (#1349, #1558).

use super::LastOutcome;

/// The last hourly heavy run of one workflow observed on `main`.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct LastHeavyRun {
  /// The last run checked the commit main points at now.
  pub same_head:        bool,
  pub outcome:          LastOutcome,
  /// `HEAVY_INTERVAL_MINUTES` have passed since the last run started.
  pub interval_elapsed: bool,
}
