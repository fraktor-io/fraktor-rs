// SPDX-License-Identifier: Apache-2.0

//! Zero-allocation HOCON path expression scanner.

use crate::text::{PathError, SegmentSpan};

/// Zero-allocation scanner for dot-separated HOCON path expressions.
///
/// Double-quoted segments (`"..."`) keep embedded `.` bytes intact and honor `\` escapes.
/// Triple-quoted segments (`"""..."""`) keep embedded `.` bytes, backslashes, and 1-2
/// consecutive quotes intact until a closing run of at least three quotes (`"""`).
/// Unquoted empty segments (empty input, leading `.`, trailing `.`, or consecutive `..`) and
/// paths deeper than [`PathExpr::MAX_DEPTH`] are rejected.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PathExpr;

impl PathExpr {
  /// Hard upper bound on the number of segments a scanned path expression may contain.
  pub const MAX_DEPTH: usize = 64;

  const MODE_UNQUOTED: u8 = 0;
  const MODE_DOUBLE: u8 = 1;
  const MODE_DOUBLE_ESCAPE: u8 = 2;
  const MODE_OPEN_ONE: u8 = 3;
  const MODE_OPEN_TWO: u8 = 4;
  const MODE_TRIPLE_ZERO: u8 = 5;
  const MODE_TRIPLE_ONE: u8 = 6;
  const MODE_TRIPLE_TWO: u8 = 7;
  const MODE_TRIPLE_CLOSING: u8 = 8;

  fn is_closed_mode(mode: u8) -> bool {
    mode == Self::MODE_UNQUOTED || mode == Self::MODE_OPEN_TWO || mode == Self::MODE_TRIPLE_CLOSING
  }

  fn step_quote(mode: u8) -> u8 {
    match mode {
      | Self::MODE_UNQUOTED => Self::MODE_OPEN_ONE,
      | Self::MODE_DOUBLE => Self::MODE_UNQUOTED,
      | Self::MODE_DOUBLE_ESCAPE => Self::MODE_DOUBLE,
      | Self::MODE_OPEN_ONE => Self::MODE_OPEN_TWO,
      | Self::MODE_OPEN_TWO => Self::MODE_TRIPLE_ZERO,
      | Self::MODE_TRIPLE_ZERO => Self::MODE_TRIPLE_ONE,
      | Self::MODE_TRIPLE_ONE => Self::MODE_TRIPLE_TWO,
      | Self::MODE_TRIPLE_TWO | Self::MODE_TRIPLE_CLOSING => Self::MODE_TRIPLE_CLOSING,
      | _ => Self::MODE_UNQUOTED,
    }
  }

  fn step_non_quote(mode: u8, b: u8) -> u8 {
    match mode {
      | Self::MODE_DOUBLE | Self::MODE_OPEN_ONE => {
        if b == b'\\' {
          Self::MODE_DOUBLE_ESCAPE
        } else {
          Self::MODE_DOUBLE
        }
      },
      | Self::MODE_DOUBLE_ESCAPE => Self::MODE_DOUBLE,
      | Self::MODE_TRIPLE_ZERO | Self::MODE_TRIPLE_ONE | Self::MODE_TRIPLE_TWO => Self::MODE_TRIPLE_ZERO,
      | _ => Self::MODE_UNQUOTED,
    }
  }

  fn step_mode(mode: u8, b: u8) -> u8 {
    if b == b'"' {
      Self::step_quote(mode)
    } else {
      Self::step_non_quote(mode, b)
    }
  }

  /// Scans a single path segment starting at `start` up to the next unquoted `.` or end-of-input.
  ///
  /// # Errors
  ///
  /// Returns [`PathError::EmptySegment`] when no byte of a segment stands at `start`, and
  /// [`PathError::UnclosedQuote`] when a quote is still open at the end of `input`.
  pub fn next_segment(input: &[u8], start: usize) -> Result<SegmentSpan, PathError> {
    if start >= input.len() {
      return Err(PathError::EmptySegment);
    }

    let mut i = start;
    let mut mode = Self::MODE_UNQUOTED;

    while i < input.len() {
      let b = input[i];
      if b == b'.' && Self::is_closed_mode(mode) {
        break;
      }
      mode = Self::step_mode(mode, b);
      i += 1;
    }

    if !Self::is_closed_mode(mode) {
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
  ///
  /// # Errors
  ///
  /// Returns [`PathError::EmptySegment`] for an empty `input` or segment,
  /// [`PathError::UnclosedQuote`] for an open quote, and [`PathError::DepthExceeded`] when the path has
  /// more than [`Self::MAX_DEPTH`] segments or more than `out` can hold.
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
