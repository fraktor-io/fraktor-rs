// SPDX-License-Identifier: Apache-2.0

//! The places in the stack of active merge layers from which a reference looks back (#3501).

/// The chain of references that led to the value being read.
///
/// A field looks back through the references that it follows, but a list or an object with a reference inside is not
/// self-referential (`HOCON.md:669-694`). An object starts a new chain wherever it stands. A list starts one when a
/// reference led to it. A list that is written in the concatenation of a field, as `a = ${?a} [b]`, belongs to the
/// value of that field and looks back with it (`HOCON.md:671-675,719-736`).
///
/// Every depth is a number of active layers. A place is the index of such a layer.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ReferenceChain {
  start: usize,
  value_start: usize,
  reentry_start: usize,
}

impl ReferenceChain {
  /// The chain at the root of a document, which may look back at every layer.
  #[must_use]
  pub const fn new() -> Self {
    Self { start: 0, value_start: 0, reentry_start: 0 }
  }

  /// Follows a reference that stands here, while `depth` layers are active.
  #[must_use]
  pub const fn follow(self, depth: usize) -> Self {
    Self { start: self.start, value_start: depth, reentry_start: self.start }
  }

  /// Enters an object, while `depth` layers are active.
  #[must_use]
  pub const fn enter_object(self, depth: usize) -> Self {
    Self { start: depth, value_start: depth, reentry_start: self.reentry_start }
  }

  /// Enters a list. The layers around the last reference stay out of sight, and those of the value that the
  /// reference led to do not.
  #[must_use]
  pub const fn enter_list(self) -> Self {
    Self { start: self.value_start, value_start: self.value_start, reentry_start: self.reentry_start }
  }

  /// The first place that a reference standing here may look back from.
  #[must_use]
  pub const fn start(self) -> usize {
    self.start
  }

  /// The first place that a field may look back from when the object around it, which the last reference reads, leads
  /// to the field once more.
  #[must_use]
  pub const fn reentry_start(self) -> usize {
    self.reentry_start
  }
}

impl Default for ReferenceChain {
  fn default() -> Self {
    Self::new()
  }
}
