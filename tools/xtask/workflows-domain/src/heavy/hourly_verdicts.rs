// SPDX-License-Identifier: Apache-2.0
//! Per-workflow dispatch verdicts for `heavy-dispatch.yml` (#1558).

/// Per-workflow dispatch verdict of one round. `HourlyRuns::due` sets at most one of them, because
/// the three workflows take the same self-hosted runners.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct HourlyVerdicts {
  pub ci:    bool,
  pub lean:  bool,
  pub quint: bool,
}
