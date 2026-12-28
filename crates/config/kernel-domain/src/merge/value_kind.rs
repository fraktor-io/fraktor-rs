// SPDX-License-Identifier: Apache-2.0

//! Value kinds participating in a HOCON `with_fallback` merge (#1011).

/// Kind of a configuration value at a key during a `with_fallback` merge.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ValueKind {
  /// The key is absent from the object.
  Absent,
  /// A resolved scalar value (`null`, boolean, number, or string).
  Scalar,
  /// A resolved list value.
  List,
  /// A resolved object that may still merge with a fallback object.
  Object,
  /// A resolved object that has already hidden a non-object fallback and ignores further fallbacks.
  ClosedObject,
  /// An unresolved substitution, concatenation, or delayed merge awaiting resolution.
  Unresolved,
}
