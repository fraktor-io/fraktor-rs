// SPDX-License-Identifier: Apache-2.0
//! Observed state of one workflow's last hourly heavy run on `main` (#1349, #1558).

use super::LastOutcome;

/// The last hourly heavy run of one workflow observed on `main` whose heavy jobs ran or may still
/// run. A cron run whose heavy jobs were deferred checked nothing, so it is not one.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct LastHeavyRun {
  /// The last run checked the commit main points at now.
  pub same_head: bool,
  pub outcome:   LastOutcome,
  /// Whole minutes since the last run started. `interval_elapsed` and `overdue` read it.
  pub minutes:   u64,
}
