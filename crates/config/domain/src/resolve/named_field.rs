// SPDX-License-Identifier: Apache-2.0

/// The field that a value names which a lookup of a field found.
///
/// A reference names its target, and a copy names the field that it is written in. With `b = {x = ${?a.x} [2]}` and
/// `b = ${b}`, a lookup of `b.x` goes through `${b}` and finds the append below it. That append is a copy that names
/// `b.x`, the field that was looked up. It is one definition of the field, and not the whole value of it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum NamedField {
  /// The value names no field.
  Nothing,
  /// The value stands for another field than the one that was looked up.
  Another,
  /// The value is a definition of the very field that was looked up.
  Itself,
}
