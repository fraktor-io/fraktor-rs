// SPDX-License-Identifier: Apache-2.0

//! How a copied value remembers the reference that read it (#3631, #3649).

/// The reference that a copy was read with. A partial resolution puts the copy in the place of the reference, so the
/// copy has to answer later as the reference would.
///
/// `${?path}` is left out when `path` has no value or refers to itself, and `${path}` fails then
/// (`HOCON.md:714-717,849-853`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CopiedReading {
  /// No reference has read the value itself. It is an entry of an object that was copied as a whole.
  Entry,
  /// `${path}` has read the value.
  Required,
  /// `${?path}` has read the value.
  Optional,
}

impl CopiedReading {
  /// The reading of a reference, `${?path}` when `is_optional` is true.
  #[must_use]
  pub const fn of_reference(is_optional: bool) -> Self {
    if is_optional {
      Self::Optional
    } else {
      Self::Required
    }
  }

  /// The reading of a copy that is copied once more. The last reference decides. A copy that comes along with its
  /// object keeps the reading that it has.
  #[must_use]
  pub const fn read_again(self, by: Self) -> Self {
    match by {
      | Self::Entry => self,
      | Self::Required | Self::Optional => by,
    }
  }

  /// Whether the copy is left out when its value closes a cycle. The copy stands for a reference only where it enters
  /// its field (`is_entered`). A cycle that does not run through the reader (`is_in_cycle` is false) is an error of
  /// another field.
  #[must_use]
  pub const fn ends_cycle(self, is_entered: bool, is_in_cycle: bool) -> bool {
    matches!(self, Self::Optional) && is_entered && is_in_cycle
  }

  /// Whether a copy without a value is an error.
  #[must_use]
  pub const fn needs_value(self, is_entered: bool) -> bool {
    matches!(self, Self::Required) && is_entered
  }

  /// Whether the text of the copy is `${?path}`. An entry has no reference of its own, so its value decides
  /// (`may_be_omitted`).
  #[must_use]
  pub const fn is_optional_in_text(self, may_be_omitted: bool) -> bool {
    match self {
      | Self::Entry => may_be_omitted,
      | Self::Required => false,
      | Self::Optional => true,
    }
  }
}
