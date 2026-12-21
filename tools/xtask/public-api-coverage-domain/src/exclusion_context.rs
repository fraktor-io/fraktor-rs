// SPDX-License-Identifier: Apache-2.0

/// API-level context used to validate an exclusion classification.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ExclusionContext {
  /// Whether the API signature's SHA-256 appears in `docs/verification/public-api-baseline.sha256`.
  pub in_legacy_baseline: bool,
  /// Whether the API signature starts with `pub mod ` or `pub use `.
  pub is_namespace_or_reexport: bool,
  /// Whether the API signature belongs to a testkit crate.
  pub is_testkit_api: bool,
}
