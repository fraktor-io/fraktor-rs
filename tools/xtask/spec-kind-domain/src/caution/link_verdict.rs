// SPDX-License-Identifier: Apache-2.0
/// Verdict on a lasting difference and an `interface` spec that belong together.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum LinkVerdict {
  /// The spec has the note.
  Noted,
  /// The note is missing, and the ratchet has a row for it.
  Legacy,
  /// The note is missing.
  Missing,
  /// The note is there, and so is the row.
  StaleRow,
}
