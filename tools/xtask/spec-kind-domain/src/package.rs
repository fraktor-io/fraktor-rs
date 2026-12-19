// SPDX-License-Identifier: Apache-2.0
/// A workspace package a replay names.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Package {
  /// A library crate under `crates/`.
  Library,
  /// A tool, the examples, or any package outside the root workspace.
  Other,
}
