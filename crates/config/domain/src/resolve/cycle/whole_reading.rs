// SPDX-License-Identifier: Apache-2.0

//! What a path finds that leads through a concatenation (#3668).

/// The reading of a merge stack on the way of a path, one layer after the other from the highest one down.
///
/// A concatenation has a value only as a whole, so a path that leads through `b = {y = 1} ${?a}` resolves all of `b`
/// before it goes on (`HOCON.md:331-346,684-694`). That holds for a concatenation below the layer that has the value
/// as well. When a concatenation is being resolved already, the path has met its own start. It goes on with the layers
/// below, as a self-reference does (`HOCON.md:669-678`), and closes a cycle when they have nothing for it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct WholeReading {
  met_start: bool,
  has_value: bool,
  is_complete: bool,
}

impl WholeReading {
  /// No layer was read yet.
  #[must_use]
  pub const fn new() -> Self {
    Self { met_start: false, has_value: false, is_complete: false }
  }

  /// Whether the path reads the next layer. Nothing merges below a complete value, so only a concatenation
  /// (`is_whole`) is read there.
  #[must_use]
  pub const fn reads(self, is_whole: bool) -> bool {
    is_whole || !self.is_complete
  }

  /// A layer has a value for the path. `is_complete` tells whether nothing below merges with what was found so far.
  #[must_use]
  pub const fn find(self, is_complete: bool) -> Self {
    Self { met_start: self.met_start, has_value: true, is_complete: self.is_complete || is_complete }
  }

  /// A layer is being resolved already. What stands above such a concatenation (`is_whole`) counts no more.
  #[must_use]
  pub const fn meet_start(self, is_whole: bool) -> Self {
    if is_whole {
      Self { met_start: true, has_value: false, is_complete: false }
    } else {
      Self { met_start: true, has_value: self.has_value, is_complete: self.is_complete }
    }
  }

  /// Whether a value was found that counts.
  #[must_use]
  pub const fn has_value(self) -> bool {
    self.has_value
  }

  /// Whether nothing below merges with that value.
  #[must_use]
  pub const fn is_complete(self) -> bool {
    self.is_complete
  }

  /// Whether the path closes a cycle once the last layer is read.
  #[must_use]
  pub const fn closes_cycle(self) -> bool {
    self.met_start && !self.has_value
  }
}

impl Default for WholeReading {
  fn default() -> Self {
    Self::new()
  }
}
