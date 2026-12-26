// SPDX-License-Identifier: Apache-2.0
/// Verdict on one row of `docs/verification/spec-version-legacy.lock`.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum LegacyRowVerdict {
  Kept,
  /// The row follows its spec, which moved without a change.
  Moved,
  /// The base has the ratchet without this row.
  Added,
  /// The row claims a move that is none, or that changes the spec.
  ImpureMove,
  /// No spec is at the path of the row.
  Missing,
}
