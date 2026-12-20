// SPDX-License-Identifier: Apache-2.0

//! Zero-allocation HOCON path expression scanner.

use crate::text::{PathError, SegmentSpan};

/// Zero-allocation scanner for dot-separated HOCON path expressions.
///
/// Quoted segments keep embedded `.` bytes intact and honor `\` escapes inside double quotes.
/// Unquoted empty segments (empty input, leading `.`, trailing `.`, or consecutive `..`) and
/// paths deeper than [`PathExpr::MAX_DEPTH`] are rejected.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PathExpr;

impl PathExpr {
  /// Hard upper bound on the number of segments a scanned path expression may contain.
  pub const MAX_DEPTH: usize = 64;

  /// Scans a single path segment starting at `start` up to the next unquoted `.` or end-of-input.
  pub fn next_segment(input: &[u8], start: usize) -> Result<SegmentSpan, PathError> {
    if start >= input.len() {
      return Err(PathError::EmptySegment);
    }

    let mut i = start;
    let mut mode: u8 = 0;

    while i < input.len() {
      let b = input[i];
      if mode == 2 {
        mode = 1;
        i += 1;
      } else if mode == 1 {
        mode = if b == b'\\' {
          2
        } else if b == b'"' {
          0
        } else {
          1
        };
        i += 1;
      } else if b == b'"' {
        mode = 1;
        i += 1;
      } else if b == b'.' {
        break;
      } else {
        mode = 0;
        i += 1;
      }
    }

    if mode != 0 {
      return Err(PathError::UnclosedQuote);
    }
    if i == start {
      return Err(PathError::EmptySegment);
    }
    Ok(SegmentSpan::new(start, i))
  }

  /// Scans `input` into `out`, returning the number of segment spans written.
  ///
  /// On `Ok(n)`:
  /// - `1 <= n <= Self::MAX_DEPTH` and `n <= out.len()`.
  /// - Every written span satisfies `start < end <= input.len()`.
  /// - Consecutive spans are strictly ordered and disjoint (`out[k].end() < out[k + 1].start()`).
  #[expect(clippy::len_zero, reason = "Aeneas extracts len() == 0 without core::slice::Slice::is_empty")]
  pub fn scan(input: &[u8], out: &mut [SegmentSpan]) -> Result<usize, PathError> {
    if input.len() == 0 {
      return Err(PathError::EmptySegment);
    }

    let limit = if out.len() < Self::MAX_DEPTH { out.len() } else { Self::MAX_DEPTH };

    let mut pos: usize = 0;
    let mut count: usize = 0;

    loop {
      let span = match Self::next_segment(input, pos) {
        | Ok(span) => span,
        | Err(err) => return Err(err),
      };
      if count >= limit {
        return Err(PathError::DepthExceeded);
      }
      out[count] = span;
      count += 1;
      let end = span.end();
      if end >= input.len() {
        return Ok(count);
      }
      pos = end + 1;
      if pos >= input.len() {
        return Err(PathError::EmptySegment);
      }
    }
  }
}
