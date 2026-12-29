// SPDX-License-Identifier: Apache-2.0

//! The merge layers that the lookup of a path leaves behind (#3512).

/// The walk along one path expression, from the root of the document or from the layers below a field.
///
/// Each merge stack on the way adds its current layer to the active ones. A layer belongs to the field that the walk
/// has reached, and a reference there looks back from it. Once the walk goes on into a child, it reads another field,
/// and an object with a substitution inside it is not self-referential (`HOCON.md:684-691,800-825`). So the walk leaves
/// its own layers behind. The layers that were active before it belong to the field that is being evaluated, and stay.
///
/// Every depth is a number of active layers. A place is the index of such a layer.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PathWalk {
  start: usize,
  left: usize,
}

impl PathWalk {
  /// Starts a walk while `depth` layers are active.
  #[must_use]
  pub const fn new(depth: usize) -> Self {
    Self { start: depth, left: depth }
  }

  /// Goes on into a child while `depth` layers are active.
  #[must_use]
  pub const fn enter_child(self, depth: usize) -> Self {
    Self { start: self.start, left: depth }
  }

  /// Whether the walk itself added the layer at `place`.
  #[must_use]
  pub const fn owns(self, place: usize) -> bool {
    self.start <= place
  }

  /// Whether the layer at `place` is one that this walk has left behind, so that no reference looks back from it.
  #[must_use]
  pub const fn has_left(self, place: usize) -> bool {
    self.start <= place && place < self.left
  }
}
