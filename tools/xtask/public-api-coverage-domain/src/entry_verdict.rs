// SPDX-License-Identifier: Apache-2.0

/// Verdict classifying one API signature against the ledger and profile table.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum EntryVerdict {
  /// Present in AST inventory but missing from the ledger.
  UnregisteredApi,
  /// Present in the ledger but no longer present in AST inventory.
  StaleApi,
  /// Present in both inventory and ledger, but references an unknown or invalid profile ID.
  UnknownProfile,
  /// Present in both inventory and ledger with an exclusion that does not apply to this API.
  InvalidExclusion,
  /// Present in both inventory and ledger with at least one evidence axis.
  Verified,
  /// Present in both inventory and ledger with a valid exclusion.
  Excluded,
}
