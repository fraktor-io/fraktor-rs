// SPDX-License-Identifier: Apache-2.0
/// Structural role of the crate directory containing a `.qnt` spec.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum CrateRole {
  /// `crates/<group>/bundle`
  Bundle,
  /// `crates/<group>/kernel`
  Kernel,
  /// Any other product crate under `crates/`.
  Other,
}
