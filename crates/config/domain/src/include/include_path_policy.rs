// SPDX-License-Identifier: Apache-2.0

//! Which paths `include file()` may name, decided on the text alone.

use crate::include::{byte_scan::ByteScan, PathVerdict};

/// Keeps the targets of `include file()` below a base root unless the caller opts out of that.
///
/// The verdict holds on every platform. A backslash separates names on Windows and is part of a
/// name elsewhere, so a path has to stay below the root in both readings, and a drive such as `C:`
/// makes it absolute everywhere.
///
/// The text says nothing about symbolic links. Who opens the file still has to compare the
/// canonical path with the canonical root.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum IncludePathPolicy {
  /// Accepts only relative paths that stay below the base root.
  #[default]
  InsideRoot,
  /// Accepts every valid path, absolute ones and those above the base root as well.
  AllowOutsideRoot,
}

impl IncludePathPolicy {
  /// Judges a path that is relative to the base root.
  ///
  /// For an include in a document below the root, the path is the directory of that document, a
  /// separator, and the target. Judge such a target on its own first: only then does an absolute
  /// target show as [`PathVerdict::Absolute`].
  pub fn judge(self, path: &[u8]) -> PathVerdict {
    if path.is_empty() || ByteScan::find(path, 0, path.len(), 0) < path.len() {
      return PathVerdict::Invalid;
    }
    match self {
      | Self::AllowOutsideRoot => PathVerdict::Accepted,
      | Self::InsideRoot => Self::judge_inside(path),
    }
  }

  fn judge_inside(path: &[u8]) -> PathVerdict {
    if Self::is_absolute(path) {
      PathVerdict::Absolute
    } else if Self::climbs(path, b'/') || Self::climbs(path, b'\\') {
      PathVerdict::AboveRoot
    } else {
      PathVerdict::Accepted
    }
  }

  /// Whether a path that is not empty starts with a separator or a drive.
  #[expect(
    clippy::manual_is_ascii_check,
    reason = "Aeneas extracts plain byte range checks without core::num::u8::is_ascii_lowercase"
  )]
  fn is_absolute(path: &[u8]) -> bool {
    if path[0] == b'/' || path[0] == b'\\' {
      return true;
    }
    path.len() > 1 && path[1] == b':' && matches!(ByteScan::to_lower(path[0]), b'a'..=b'z')
  }

  /// Whether a `..` climbs above the directory that the path starts in. A slash and `separator` separate the
  /// segments.
  fn climbs(path: &[u8], separator: u8) -> bool {
    let mut depth = 0usize;
    let mut start = 0;
    let mut above = false;
    while !above && start < path.len() {
      let end = Self::segment_end(path, start, separator);
      if Self::is_parent(path, start, end) {
        if depth == 0 {
          above = true;
        } else {
          depth -= 1;
        }
      } else if start < end && !Self::is_current(path, start, end) {
        depth += 1;
      }
      start = if end < path.len() { end + 1 } else { end };
    }
    above
  }

  /// Index of the first separator from `start` on, or the length of the path.
  fn segment_end(path: &[u8], start: usize, separator: u8) -> usize {
    let mut idx = start;
    while idx < path.len() {
      if path[idx] == b'/' || path[idx] == separator {
        break;
      }
      idx += 1;
    }
    idx
  }

  /// Whether the segment `start..end` is `.`, which names the directory it is in.
  fn is_current(path: &[u8], start: usize, end: usize) -> bool {
    end - start == 1 && path[start] == b'.'
  }

  /// Whether the segment `start..end` is `..`, which names the directory above.
  fn is_parent(path: &[u8], start: usize, end: usize) -> bool {
    end - start == 2 && path[start] == b'.' && path[start + 1] == b'.'
  }
}
