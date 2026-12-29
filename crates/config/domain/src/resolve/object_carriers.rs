// SPDX-License-Identifier: Apache-2.0

//! The merge layers that an object is the value of (#3513).

/// The layers that were added since the list or object around the current one was entered.
///
/// `a = ${b}` makes the object `b` the value of the field `a`, and the layer of `a` carries that object. An entry
/// `b.l` is then the value of the field `a.l`, so a reference to `a.l` in it is a self-reference and reads what the
/// layers below have for `a.l` (`HOCON.md:669-678,745-761`). A list ends this, since its elements are no fields.
///
/// Every depth is a number of active layers. A place is the index of such a layer.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ObjectCarriers {
  start: usize,
  end: usize,
}

impl ObjectCarriers {
  /// The root of a document, which is the value of no field.
  #[must_use]
  pub const fn new() -> Self {
    Self { start: 0, end: 0 }
  }

  /// Enters a list or an object while `depth` layers are active.
  #[must_use]
  pub const fn enter(self, depth: usize) -> Self {
    Self { start: self.end, end: depth }
  }

  /// Whether the layer at `place` gives the field of an entry a lower value to look back at. Only a layer with a
  /// reference looks back, and only the innermost one of a field is the current one (`is_innermost`). A lookup that
  /// reads an entry of the field of the layer itself has the lower layers of the entry in its result already
  /// (`has_below`).
  #[must_use]
  pub const fn carries_entry(self, place: usize, looks_back: bool, is_innermost: bool, has_below: bool) -> bool {
    self.start <= place && place < self.end && looks_back && is_innermost && !has_below
  }
}

impl Default for ObjectCarriers {
  fn default() -> Self {
    Self::new()
  }
}
