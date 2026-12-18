// SPDX-License-Identifier: Apache-2.0
/// What a declared dependency points at, seen from the config boundary.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum DependencyFamily {
  /// `fraktor-config-kernel` or `fraktor-config`, the two crates a facade may use.
  ConfigEntry,
  /// Any other crate of the config family.
  ConfigInner,
  /// A workspace crate outside the config family.
  Fraktor,
  /// A crate from outside the workspace.
  External,
}
