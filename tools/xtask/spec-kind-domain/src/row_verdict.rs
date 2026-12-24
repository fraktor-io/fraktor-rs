// SPDX-License-Identifier: Apache-2.0
/// The decision on one spec and its row.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum RowVerdict {
  /// The spec has no row and needs none.
  Clear,
  /// The row stands for a finding. The spec passes with a warning.
  Listed,
  /// The spec has a finding that stops it.
  Stopped,
  /// The row stands for nothing: the spec is gone or has no finding left.
  RowUnused,
  /// The base has the spec without a row, and only a new spec may get one.
  RowAdded,
  /// The base has a row, and the spec still has a finding.
  RowRemoved,
  /// A new spec needs a reason, and a row keeps the one it has.
  ReasonMissing,
  /// The line is in no form the command knows.
  RowBroken,
}
