// SPDX-License-Identifier: Apache-2.0

//! Operand kinds of a HOCON value concatenation.

/// Kind of one value that takes part in a value concatenation.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ConcatKind {
  /// Any value that is neither a list nor an object: string, number, boolean, or `null`.
  Simple,
  /// A list value.
  List,
  /// An object without a key that is a list index.
  Object,
  /// An object with at least one key that is a list index, so that it converts to a list.
  IndexedObject,
}
