// SPDX-License-Identifier: Apache-2.0

//! Merge-stack window selection for self-referential HOCON substitutions (#1015).

/// Half-open index range `[start, end)` selecting the merge-stack layers strictly below the
/// definition currently being resolved.
///
/// Layer index `0` is the winning (most recent) definition and larger indices are older fallback
/// definitions, so layers strictly below `current_index` occupy `[current_index + 1, stack_len)`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct StackWindow {
  start: usize,
  end: usize,
}

impl StackWindow {
  /// Selects the merge-stack slice strictly below `current_index` in a stack of length `stack_len`.
  ///
  /// Returns an empty window when `current_index` is at or beyond the bottom of the stack.
  pub fn below(stack_len: usize, current_index: usize) -> Self {
    if current_index < stack_len {
      let next = current_index + 1;
      if next < stack_len {
        Self { start: next, end: stack_len }
      } else {
        Self { start: stack_len, end: stack_len }
      }
    } else {
      Self { start: stack_len, end: stack_len }
    }
  }

  /// Returns the inclusive start index of the window.
  pub fn start(self) -> usize {
    self.start
  }

  /// Returns the exclusive end index of the window.
  pub fn end(self) -> usize {
    self.end
  }

  /// Returns the number of layers in the window.
  pub fn len(self) -> usize {
    self.end.saturating_sub(self.start)
  }

  /// Returns `true` when the window contains no prior layers.
  pub fn is_empty(self) -> bool {
    self.start >= self.end
  }

  /// Returns `true` when `index` lies inside `[start, end)`.
  pub fn contains(self, index: usize) -> bool {
    index >= self.start && index < self.end
  }
}
