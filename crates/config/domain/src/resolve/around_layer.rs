// SPDX-License-Identifier: Apache-2.0

/// What a layer around a merge stack adds to the bottom of it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AroundLayer {
  /// Nothing. It belongs to another field, or its share stands in the stack already.
  Skipped,
  /// What stands below it for the field of the stack.
  Adds,
  /// Nothing, and neither do the layers further out. The reference in it has everything around the field already.
  Ends,
}
