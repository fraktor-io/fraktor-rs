// SPDX-License-Identifier: Apache-2.0

/// Facts describing one public API signature across inventory, ledger, and profile resolution.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct EntryFact {
  /// Whether the API exists in the current Rust AST inventory.
  pub in_inventory: bool,
  /// Whether the API has a row in `docs/verification/public-api-coverage.tsv`.
  pub in_ledger: bool,
  /// Whether the ledger row's profile ID exists in `docs/verification/public-api-evidence.json`.
  pub profile_known: bool,
  /// Whether the resolved profile is an exclusion rather than an evidence profile.
  pub is_excluded: bool,
  /// Whether the exclusion is valid for this API signature.
  pub exclusion_valid: bool,
}
