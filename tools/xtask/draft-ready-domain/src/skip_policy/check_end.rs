// SPDX-License-Identifier: Apache-2.0

/// How the newest run of one check of a required workflow ended on a Draft head.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CheckEnd {
  Passed,
  Skipped,
  /// Absent, unfinished, failed, or a check of the same name from another workflow.
  Unsettled,
}
