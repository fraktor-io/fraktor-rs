// SPDX-License-Identifier: Apache-2.0

/// Allowed exclusion classifications in `docs/verification/public-api-evidence.json`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ExclusionKind {
  /// Legacy baseline gap pinned by `docs/verification/public-api-baseline.sha256`.
  BaselineGap,
  /// Pure value type, constant, or accessor.
  PureDtoAccessor,
  /// Public namespace or re-export declaration (`pub mod` / `pub use`).
  ReexportFacade,
  /// Helper API inside a testkit crate.
  TestHarness,
  /// Tracked follow-up issue (`pending-issue:#N`).
  PendingIssue,
}
