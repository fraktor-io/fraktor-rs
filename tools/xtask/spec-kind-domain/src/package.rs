// SPDX-License-Identifier: Apache-2.0
/// A workspace package a replay names.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Package {
  /// A library crate under `crates/`.
  Library,
  /// A tool, the examples, or any package outside the root workspace.
  Other,
  /// A test-support crate whose declaration holds (`support_verdict`): helpers a replay uses to
  /// drive a library crate, not part of the replayed surface.
  TestSupport,
}
