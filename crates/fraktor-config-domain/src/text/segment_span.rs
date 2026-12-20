// SPDX-License-Identifier: Apache-2.0
//! Byte span of a single segment inside a HOCON path expression.

/// Half-open byte range `[start, end)` referencing one segment inside a path expression slice.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SegmentSpan {
  start: usize,
  end:   usize,
}

impl SegmentSpan {
  /// Creates a new segment span `[start, end)`.
  pub fn new(start: usize, end: usize) -> Self {
    Self { start, end }
  }

  /// Returns the inclusive starting byte offset of the segment.
  pub fn start(self) -> usize {
    self.start
  }

  /// Returns the exclusive ending byte offset of the segment.
  pub fn end(self) -> usize {
    self.end
  }

  /// Returns the byte length of the segment (`end.saturating_sub(start)`).
  pub fn len(self) -> usize {
    self.end.saturating_sub(self.start)
  }

  /// Returns `true` when the segment has zero byte length.
  pub fn is_empty(self) -> bool {
    self.start >= self.end
  }
}
