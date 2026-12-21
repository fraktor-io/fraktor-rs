// SPDX-License-Identifier: Apache-2.0
//! Completeness and consistency evidence for a single PR snapshot read from GitHub.

/// Completeness and consistency flags collected while reading a PR snapshot.
///
/// Any `false` flag or mismatched page count fails closed and prevents every write action.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct SnapshotEvidence {
  /// Required check names and GraphQL responses were readable without errors.
  pub readable: bool,
  /// The PR head SHA in the detail snapshot matches the open-PR listing head SHA.
  pub head_matches_list: bool,
  /// The commit OID inside `commits(last:1)` matches `headRefOid`.
  pub head_matches_commit: bool,
  /// Every subsequent pagination page reported the exact same `headRefOid` and commit OID.
  pub head_stable_across_pages: bool,
  /// Reported `statusCheckRollup.contexts.totalCount`.
  pub checks_total: u32,
  /// Total unique check context nodes collected across all pages.
  pub checks_received: u32,
  /// Final check page still reports `hasNextPage == true`.
  pub checks_has_next_page: bool,
  /// Every check context carried a non-empty unique node ID (and valid run IDs for required/review runs).
  pub checks_ids_unique: bool,
  /// Reported `reviewThreads.totalCount`.
  pub threads_total: u32,
  /// Total unique review thread nodes collected across all pages.
  pub threads_received: u32,
  /// Final review thread page still reports `hasNextPage == true`.
  pub threads_has_next_page: bool,
  /// Every review thread carried a non-empty unique node ID and boolean `isResolved`.
  pub threads_ids_unique: bool,
  /// Multi-page all-resolved thread scans passed their confirming traversal without drift.
  pub threads_confirmed: bool,
  /// `labels.totalCount == labels.nodes.len()`.
  pub labels_complete: bool,
}
