// SPDX-License-Identifier: Apache-2.0

//! Fixed-capacity visit stack for substitution and include cycle detection (#1012).

use crate::resolve::VisitError;

/// Fixed-capacity stack of active node identifiers used to detect resolution and include cycles.
///
/// Pushing a node already on the stack always returns `Err(VisitError::Cycle)`. Pushing a fresh
/// node when at capacity returns `Err(VisitError::DepthExceeded)` without mutating the stack.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct VisitStack {
  entries: [u32; Self::MAX_CAPACITY],
  len: usize,
  capacity: usize,
}

impl VisitStack {
  /// Hard upper bound on stack capacity supported without allocation.
  pub const MAX_CAPACITY: usize = 64;

  /// Creates an empty visit stack bounded by `capacity` (clamped to [`Self::MAX_CAPACITY`]).
  pub fn new(capacity: usize) -> Self {
    let clamped = if capacity > Self::MAX_CAPACITY { Self::MAX_CAPACITY } else { capacity };
    Self { entries: [0; Self::MAX_CAPACITY], len: 0, capacity: clamped }
  }

  /// Creates the empty stack that takes over while the nodes of this one are suspended. The
  /// suspended nodes still count toward the depth, so it holds only the nodes that are left.
  pub fn restarted(&self) -> Self {
    Self::new(self.capacity.saturating_sub(self.len))
  }

  /// Returns the number of active nodes currently on the stack.
  pub fn len(&self) -> usize {
    self.len
  }

  /// Returns `true` when no nodes are active on the stack.
  pub fn is_empty(&self) -> bool {
    self.len == 0
  }

  /// Returns the configured maximum number of active nodes.
  pub fn capacity(&self) -> usize {
    self.capacity
  }

  /// Returns the active node identifiers in push order.
  pub fn as_slice(&self) -> &[u32] {
    let limit = if self.len <= Self::MAX_CAPACITY { self.len } else { Self::MAX_CAPACITY };
    &self.entries[..limit]
  }

  /// Returns `true` when `node` is already active on the stack.
  pub fn contains(&self, node: u32) -> bool {
    let limit = if self.len <= Self::MAX_CAPACITY { self.len } else { Self::MAX_CAPACITY };
    let mut i = 0;
    while i < limit {
      if self.entries[i] == node {
        return true;
      }
      i += 1;
    }
    false
  }

  /// Pushes `node` onto the stack.
  ///
  /// Returns `Err(VisitError::Cycle)` iff `node` is already active on the stack, and
  /// `Err(VisitError::DepthExceeded)` when the stack is already at its configured capacity.
  pub fn push(&mut self, node: u32) -> Result<(), VisitError> {
    if self.contains(node) {
      return Err(VisitError::Cycle);
    }
    if self.len >= self.capacity || self.len >= Self::MAX_CAPACITY {
      return Err(VisitError::DepthExceeded);
    }
    self.entries[self.len] = node;
    self.len += 1;
    Ok(())
  }

  /// Pops the most recently pushed node, returning `None` when the stack is empty.
  pub fn pop(&mut self) -> Option<u32> {
    if self.len == 0 || self.len > Self::MAX_CAPACITY {
      return None;
    }
    let next_len = self.len - 1;
    let node = self.entries[next_len];
    self.entries[next_len] = 0;
    self.len = next_len;
    Some(node)
  }
}
