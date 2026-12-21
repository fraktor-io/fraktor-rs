// SPDX-License-Identifier: Apache-2.0
//! Per-workflow dispatch verdicts for `heavy-dispatch.yml` (#1558).

/// Per-workflow dispatch verdict: each workflow is decided from its own run history alone (#1558).
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct HourlyVerdicts {
  pub ci:    bool,
  pub lean:  bool,
  pub quint: bool,
}
