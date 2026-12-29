// SPDX-License-Identifier: Apache-2.0

use crate::literal::TextPlace;

/// The text of a value that a partial resolution copied from the field that it is written in.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CopyText {
  /// The text of the value, with the key once for each layer of a merge.
  Value,
  /// A reference to the field that the value was copied from.
  Reference,
}

impl CopyText {
  /// Decides the text of a copy at `place`.
  ///
  /// `refers_back` tells whether the text of the value refers to the field that it was copied from. Such a reference
  /// reads the lower layers in that field, and the final value anywhere else (`HOCON.md:738-746`). So the text of the
  /// value keeps its meaning only in the field itself (`is_own_field`).
  ///
  /// The layers of a merge (`is_merge`) need a key that can stand once for each of them. With something else below them
  /// there, a layer that is no object hides it, while the merged value may be an object that merges with it
  /// (`HOCON.md:197-205`). A reference keeps the merge apart, but in the field itself it would read only what stands
  /// below it there.
  #[must_use]
  pub const fn decide(place: TextPlace, is_merge: bool, is_own_field: bool, refers_back: bool) -> Self {
    let has_place = match place {
      | TextPlace::Lowest => true,
      | TextPlace::Above => is_own_field || !is_merge,
      | TextPlace::Operand => !is_merge,
    };
    if has_place && (is_own_field || !refers_back) {
      Self::Value
    } else {
      Self::Reference
    }
  }
}
