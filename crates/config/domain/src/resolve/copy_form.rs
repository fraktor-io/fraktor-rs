// SPDX-License-Identifier: Apache-2.0

use crate::resolve::NamedField;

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

  /// Whether the reference in [`Self::Reference`] has to be an optional one. `link_is_optional` tells whether the lookup
  /// went through an optional reference, and `may_be_omitted` whether what it found may turn out to be no value, as
  /// `${?m}${?m}` does. The field that was looked up is left out then, and nothing fails (`HOCON.md:630-642`).
  #[must_use]
  pub const fn needs_optional_reference(link_is_optional: bool, may_be_omitted: bool) -> bool {
    link_is_optional || may_be_omitted
  }

  /// Decides the form of a value. `is_free` tells whether it means the same in every field, as a value without
  /// references does. `named` is the field that it names already, and `holds_everywhere` tells whether the field that was
  /// looked up has the same value for a reader at any other place.
  ///
  /// A value that names another field stands for the whole value of that field, and is handed on as it is. A definition
  /// of the looked up field itself does not: a reader who evaluates it beside the field evaluates the append in it twice
  /// (`HOCON.md:738-756`). So that reader gets a reference to the field.
  #[must_use]
  pub const fn decide(is_free: bool, named: NamedField, holds_everywhere: bool) -> Self {
    if is_free || (matches!(named, NamedField::Another) && holds_everywhere) {
      Self::AsFound
    } else if holds_everywhere {
      Self::Reference
    } else {
      Self::InItsField
    }
  }
}
