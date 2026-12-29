// SPDX-License-Identifier: Apache-2.0

/// The place of a value in rendered text, which decides whether the layers of a merge can stand there one by one.
///
/// The elements of a list are [`Self::Lowest`], and the parts of a concatenation are [`Self::Operand`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TextPlace {
  /// Nothing stands below the value under its key.
  Lowest,
  /// The value has a key, and another value may stand below it there.
  Above,
  /// The value stands between the parts of a concatenation and has no key.
  Operand,
}

impl TextPlace {
  /// The place of the entries of an object that stands here. An entry merges with the entry of the object below.
  #[must_use]
  pub const fn entry(self) -> Self {
    if matches!(self, Self::Operand) {
      Self::Above
    } else {
      self
    }
  }

  /// The place of a layer of a merge that stands here. Only the last layer has nothing of the merge below it.
  #[must_use]
  pub const fn layer(self, is_last: bool) -> Self {
    if is_last {
      self
    } else {
      Self::Above
    }
  }
}
