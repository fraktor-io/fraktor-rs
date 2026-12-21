// SPDX-License-Identifier: Apache-2.0
//! Per-workflow last hourly runs on `main` and their independent dispatch decision (#1558).

use super::{heavy_run_due, HourlyVerdicts, LastHeavyRun};

/// The last hourly run on `main` observed for each hourly workflow (#1558).
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct HourlyRuns {
  pub ci:    Option<LastHeavyRun>,
  pub lean:  Option<LastHeavyRun>,
  pub quint: Option<LastHeavyRun>,
}

impl HourlyRuns {
  /// Decides each hourly workflow independently from its own last hourly run on `main` (#1558).
  pub fn due(self) -> HourlyVerdicts {
    HourlyVerdicts {
      ci:    heavy_run_due(self.ci),
      lean:  heavy_run_due(self.lean),
      quint: heavy_run_due(self.quint),
    }
  }
}
