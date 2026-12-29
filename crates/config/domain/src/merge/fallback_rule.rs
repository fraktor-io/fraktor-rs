// SPDX-License-Identifier: Apache-2.0

//! Whether an object merges with what stands below it, and how long that holds (#3631).

use crate::merge::ValueKind;

/// What an object does with the values below it.
///
/// An object that has replaced a value of another kind merges with nothing below (`HOCON.md:207-212,228-238`). That
/// belongs to the object, so its copies have it as well. A lookup of `a.x` may also end at an object because a value
/// below hides the rest of `a`. That says something about `a` only, and it is over when the lookup ends.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FallbackRule {
  /// The object merges with an object below it.
  Merge,
  /// Another field has hidden the rest from the current lookup.
  HiddenFromLookup,
  /// The object has replaced a value.
  Ignore,
}

impl FallbackRule {
  /// The rule of an object in a document. `has_replaced` tells whether it stands above a value of another kind.
  #[must_use]
  pub const fn of_definition(has_replaced: bool) -> Self {
    if has_replaced {
      Self::Ignore
    } else {
      Self::Merge
    }
  }

  /// The rule of an object that was merged with the object `below` it. What ends a merge below ends the merged one too.
  #[must_use]
  pub const fn merge(self, below: Self) -> Self {
    match (self, below) {
      | (Self::Ignore, _) | (_, Self::Ignore) => Self::Ignore,
      | (Self::HiddenFromLookup, _) | (_, Self::HiddenFromLookup) => Self::HiddenFromLookup,
      | (Self::Merge, Self::Merge) => Self::Merge,
    }
  }

  /// The rule of a found object when a field around it hides the rest from the lookup.
  #[must_use]
  pub const fn hide_from_lookup(self) -> Self {
    match self {
      | Self::Merge | Self::HiddenFromLookup => Self::HiddenFromLookup,
      | Self::Ignore => Self::Ignore,
    }
  }

  /// The rule of a found object after the lookup.
  #[must_use]
  pub const fn end_lookup(self) -> Self {
    match self {
      | Self::Merge | Self::HiddenFromLookup => Self::Merge,
      | Self::Ignore => Self::Ignore,
    }
  }

  /// The kind of the object in a merge.
  #[must_use]
  pub const fn value_kind(self) -> ValueKind {
    match self {
      | Self::Merge => ValueKind::Object,
      | Self::HiddenFromLookup | Self::Ignore => ValueKind::ClosedObject,
    }
  }
}
