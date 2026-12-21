// SPDX-License-Identifier: Apache-2.0

/// Overall pass/fail verdict of the public API coverage gate.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum GateOutcome {
  /// Zero violations across all ledger, profile, exclusion, and evidence checks.
  Pass,
  /// One or more violations were detected.
  Fail,
}
