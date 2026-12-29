// SPDX-License-Identifier: Apache-2.0

/// The form in which a lookup hands on what it found behind a reference.
///
/// `a = ${c}` with `c = {z += 6}` copies the append `z = ${?c.z} [6]`, and the reference in it is a self-reference of
/// `c.z` alone (`HOCON.md:669-678,738-746`). At any other place it reads the final value of `c.z`, which has the
/// element already. So a value that depends on its field never leaves it without the name of the field.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CopyForm {
  /// The value itself.
  AsFound,
  /// A reference to the field.
  Reference,
  /// The value together with its field, in which it is evaluated.
  InItsField,
}

impl CopyForm {
  /// Whether a reference in a field means the same in every other field. It does not when it leads to the field itself or
  /// around it (`is_around`), or to something inside it (`is_inside`), since the field reads its own lower layers there.
  #[must_use]
  pub const fn is_free_reference(is_around: bool, is_inside: bool) -> bool {
    !is_around && !is_inside
  }

  /// Decides the form of a value. `is_free` tells whether it means the same in every field, as a value without
  /// references does. `names_field` tells whether it is a reference or a copy itself, and `holds_everywhere` whether
  /// the field has the same value for a reader at any other place.
  #[must_use]
  pub const fn decide(is_free: bool, names_field: bool, holds_everywhere: bool) -> Self {
    if is_free || (names_field && holds_everywhere) {
      Self::AsFound
    } else if holds_everywhere {
      Self::Reference
    } else {
      Self::InItsField
    }
  }
}
