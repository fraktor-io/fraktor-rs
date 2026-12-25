// SPDX-License-Identifier: Apache-2.0
/// Observed filename suffix of a `.qnt` spec file.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum SpecSuffix {
  /// Ends with `_contract.qnt`.
  Contract,
  /// Ends with `_boundary.qnt`.
  Boundary,
  /// Ends with `_impl.qnt`.
  Impl,
  /// Any other `.qnt` filename suffix.
  Other,
}
