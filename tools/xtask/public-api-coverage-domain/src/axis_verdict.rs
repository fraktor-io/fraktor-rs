// SPDX-License-Identifier: Apache-2.0

/// Verification verdict for a single evidence axis reference.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum AxisVerdict {
  /// The referenced evidence exists and satisfies all structural and trace-read checks.
  Passed,
  /// The referenced evidence is missing, invalid, or failed trace-read verification.
  BrokenEvidence,
}
