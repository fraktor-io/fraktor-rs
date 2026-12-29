// SPDX-License-Identifier: Apache-2.0

//! What an entry of an object gives that another field copies while the entry is evaluated (#3632).

/// The end of an entry that is reached once more, through a copy of the object that has it.
///
/// `c = ${b}` copies the entry `b.x`. With `x = ${?c.x}` in it, `c.x` leads back to `b.x`, so the reference refers to
/// itself. Looking back comes first (`HOCON.md:669-678`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CopiedEntry {
  /// The entry has no value, and what stands below it is read next.
  Missing,
  /// The entry refers to itself, so the optional reference on the way to it is missing (`HOCON.md:714-717,849-853`).
  ClosesCycle,
}

impl CopiedEntry {
  /// Whether a lookup hands the entry on together with its field. A reference says nothing about the field that it was
  /// found in, so that field has to come with it while it is being evaluated (`is_visited`). A lookup that ends at the
  /// target of the reference (`is_inside` is false) has read a whole field, and one that looks back (`looks_back`) has
  /// left the field.
  #[must_use]
  pub const fn keeps_its_field(is_reference: bool, is_inside: bool, looks_back: bool, is_visited: bool) -> bool {
    is_reference && is_inside && !looks_back && is_visited
  }

  /// Decides the end of an entry without a value. `closes_cycle` tells whether a reference has led back to the entry,
  /// which is still being evaluated. `is_own_layer` tells whether the current merge layer belongs to the entry itself,
  /// and `has_below` whether something is left below that layer.
  #[must_use]
  pub const fn decide(closes_cycle: bool, is_own_layer: bool, has_below: bool) -> Self {
    if closes_cycle && !is_own_layer && !has_below {
      Self::ClosesCycle
    } else {
      Self::Missing
    }
  }
}
