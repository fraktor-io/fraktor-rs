// SPDX-License-Identifier: Apache-2.0
/// What holds for a row `<new path>  # moved from <old path>`.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct LegacyMove {
  /// The base has a row for the old path.
  pub listed_in_base: bool,
  /// No spec is at the old path any more.
  pub is_gone:        bool,
  /// The spec has the bytes that the base has at the old path.
  pub is_unchanged:   bool,
  /// No other row names the same old path.
  pub is_only_claim:  bool,
}
