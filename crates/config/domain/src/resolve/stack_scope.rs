// SPDX-License-Identifier: Apache-2.0

use crate::resolve::AroundLayer;

/// The active layers that can still add something to the bottom of a merge stack.
///
/// An object around a field can have lower layers of its own, and they hold more of the merge stack of the field
/// (`HOCON.md:197-205,738-746`). Two readings have a share of them already. A value that was copied from its field
/// brings the whole stack along, so no layer from before adds to it. A lookup walks through the whole document, so a
/// layer from before the walk adds only when the walk has found nothing below the reference. When a layer adds its
/// share once more, an element is appended twice, or the same reference is read twice, which closes a cycle that the
/// document does not have.
///
/// Every depth is a number of active layers. A place is the index of such a layer.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct StackScope {
  copy_start: usize,
  walk_start: usize,
}

impl StackScope {
  /// The evaluation of a document, to which every layer belongs.
  #[must_use]
  pub const fn document() -> Self {
    Self { copy_start: 0, walk_start: 0 }
  }

  /// The evaluation of a copied value that starts while `depth` layers are active.
  #[must_use]
  pub const fn copied(depth: usize) -> Self {
    Self { copy_start: depth, walk_start: depth }
  }

  /// A lookup out of this scope that starts while `depth` layers are active.
  #[must_use]
  pub const fn walk(self, depth: usize) -> Self {
    Self { copy_start: self.copy_start, walk_start: depth }
  }

  /// The evaluation of a whole value that the current lookup has met. The lookup has walked through all of the merge
  /// stack that the value stands in, so no layer from before the walk adds to it.
  #[must_use]
  pub const fn whole(self) -> Self {
    Self { copy_start: self.walk_start, walk_start: self.walk_start }
  }

  /// What the layer at `place` adds below a stack of this scope. `is_around` tells whether the layer belongs to the
  /// field of the stack or to an object around it, and `has_below` whether something stands below the reference
  /// already.
  #[must_use]
  pub const fn around(self, place: usize, is_around: bool, looks_back: bool, has_below: bool) -> AroundLayer {
    if place < self.copy_start || !is_around || (place < self.walk_start && has_below) {
      AroundLayer::Skipped
    } else if looks_back {
      AroundLayer::Ends
    } else {
      AroundLayer::Adds
    }
  }
}
