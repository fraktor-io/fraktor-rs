// SPDX-License-Identifier: Apache-2.0
/// The facts the command reads about a package that declares the test-support role.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Support {
  /// `publish = false`.
  pub unpublished:           bool,
  /// Every package that depends on it does so as a dev-dependency only.
  pub dev_only:              bool,
  /// It depends on no library crate under `crates/`.
  pub no_product_dependency: bool,
}
