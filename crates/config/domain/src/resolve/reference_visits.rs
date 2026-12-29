// SPDX-License-Identifier: Apache-2.0

//! Whether a field that is reached once more was reached through a reference (#3568).

/// The visits that began before the last reference was followed.
///
/// A cycle has a reference on it (`HOCON.md:669-694`). A partial resolve leaves copies behind inside a field, and a
/// copy of the object around a field has an entry with the path of that field. Both are visits of one path, and no
/// reference leads from the one to the other. The entry is only written inside the field then, and ends.
///
/// A place is the index of a visit in the visit stack.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ReferenceVisits {
  start: usize,
}

impl ReferenceVisits {
  /// No reference was followed yet.
  #[must_use]
  pub const fn new() -> Self {
    Self { start: 0 }
  }

  /// Follows a reference while `visits` fields are being evaluated.
  #[must_use]
  pub const fn follow(visits: usize) -> Self {
    Self { start: visits }
  }

  /// Whether the field that is visited at `place` closes a cycle when it is reached once more.
  #[must_use]
  pub const fn closes_cycle(self, place: usize) -> bool {
    place < self.start
  }
}

impl Default for ReferenceVisits {
  fn default() -> Self {
    Self::new()
  }
}
