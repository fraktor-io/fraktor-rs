// SPDX-License-Identifier: Apache-2.0

/// Violation counters aggregated over a full public API coverage run.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct GateCounts {
  /// Count of `[UNREGISTERED_API]` violations.
  pub unregistered: u32,
  /// Count of `[STALE_API]` violations.
  pub stale: u32,
  /// Count of `[UNKNOWN_PROFILE]` violations.
  pub unknown_profile: u32,
  /// Count of `[INVALID_EXCLUSION]` violations.
  pub invalid_exclusion: u32,
  /// Count of `[INVALID_PROFILE]` violations.
  pub invalid_profile: u32,
  /// Count of `[UNUSED_PROFILE]` violations.
  pub unused_profile: u32,
  /// Count of `[BROKEN_EVIDENCE]` violations.
  pub broken_evidence: u32,
}
