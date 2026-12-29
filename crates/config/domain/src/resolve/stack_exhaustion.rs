// SPDX-License-Identifier: Apache-2.0

//! The merge stack that a lookup has read to its end (#3531, #3568).

use crate::resolve::PathWalk;

/// The merge stack that has nothing left to add to what a lookup has found.
///
/// The reference in `a = ${a}` stands in a layer of `a`, and a lookup that follows it reads every layer of `a` below
/// that one (`HOCON.md:669-678,744-756`). The stack of `a` is read to its end then. The lookup can go through other
/// fields on its way to that reference. Their merge stacks still have layers of their own, and so has a concatenation,
/// which is no merge stack at all. So the mark names the stack that it belongs to, and ends no other merge.
///
/// A place is the index of an active merge layer, and a stack is named by the place of its current layer.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct StackExhaustion {
  owner: usize,
}

impl StackExhaustion {
  /// A self-reference has read everything that stands below the layer at `place`.
  #[must_use]
  pub const fn below(place: usize) -> Self {
    Self { owner: place }
  }

  /// Whether a merge ends here. `stack` is the place of the current layer of a merge stack, and `None` stands for a
  /// concatenation. The mark goes on to the merge around one that it does not end.
  #[must_use]
  pub const fn ends(self, stack: Option<usize>) -> bool {
    match stack {
      | Some(place) => place == self.owner,
      | None => false,
    }
  }

  /// The place of the layer that the stack is named by.
  #[must_use]
  pub const fn place(self) -> usize {
    self.owner
  }

  /// Whether what the outermost lookup `walk` found is a whole value, to which no merge stack on its way adds anything.
  ///
  /// The stack of a field that was being evaluated before the lookup is read to its end, and `is_own_share` tells
  /// whether what was found belongs to that field. Its own share still merges with the layers below it. What another
  /// field took from the stack does not, since the stack has given all that it has (`HOCON.md:738-746`).
  #[must_use]
  pub const fn completes(self, walk: PathWalk, is_own_share: bool) -> bool {
    !walk.owns(self.owner) && !is_own_share
  }
}
