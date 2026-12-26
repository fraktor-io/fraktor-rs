// SPDX-License-Identifier: Apache-2.0

//! Part of a merge stack that a self-referential definition can see (#1015).

/// Half-open range of merge-stack layers, where layer `0` is the latest definition of a field.
///
/// `HOCON.md` "Self-Referential Substitutions" removes the field that is being resolved, and every
/// definition that overrides it, from the lookup document.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct StackWindow {
  start: usize,
  end: usize,
}

impl StackWindow {
  /// Returns the layers strictly below `current` in a stack of `stack_len` layers.
  pub fn below(current: usize, stack_len: usize) -> Self {
    if current < stack_len {
      Self { start: current + 1, end: stack_len }
    } else {
      Self { start: stack_len, end: stack_len }
    }
  }

  /// Returns the index of the first visible layer.
  pub fn start(self) -> usize {
    self.start
  }

  /// Returns the index after the last visible layer.
  pub fn end(self) -> usize {
    self.end
  }

  /// Returns `true` when no earlier definition is visible.
  pub fn is_empty(self) -> bool {
    self.start >= self.end
  }
}
