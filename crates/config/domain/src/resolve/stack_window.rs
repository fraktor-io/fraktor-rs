// SPDX-License-Identifier: Apache-2.0

//! The part of a merge stack that a self-reference reads (#1015).

/// The layers of a merge stack that stand below the one being evaluated.
///
/// The first layer of a stack wins, so what was defined earlier has a higher index. A self-referential field
/// "looks back" at these layers alone (`HOCON.md` "Self-Referential Substitutions"), which keeps the field that is
/// being evaluated, and every later one, out of its own value.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct StackWindow {
  start: usize,
  end: usize,
}

impl StackWindow {
  /// The layers below index `current` of a stack of `len` layers. Nothing stands below the last layer, and an
  /// index past it has nothing below it either.
  #[must_use]
  pub const fn below(current: usize, len: usize) -> Self {
    if current < len {
      Self { start: current + 1, end: len }
    } else {
      Self { start: len, end: len }
    }
  }

  /// The index of the first layer inside, which is `end` when there is none.
  #[must_use]
  pub const fn start(self) -> usize {
    self.start
  }

  /// The index behind the last layer inside.
  #[must_use]
  pub const fn end(self) -> usize {
    self.end
  }
}
