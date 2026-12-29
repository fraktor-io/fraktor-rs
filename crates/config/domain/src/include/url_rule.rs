// SPDX-License-Identifier: Apache-2.0

//! URL rules for config includes and source origins.

use crate::include::{authority_rule::AuthorityRule, byte_scan::ByteScan, char_scan::CharScan, UrlVerdict};

/// Classifies URLs for includes and locates the filename of a file URL.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct UrlRule;

impl UrlRule {
  /// Judges a whole text. Blanks around it, one `url:` in front of it, and its fragment do not count.
  pub fn judge(input: &[u8]) -> UrlVerdict {
    let start = ByteScan::trim_start(input, 0, input.len());
    let end = ByteScan::trim_end(input, start, input.len());
    let protocol = Self::skip_url_prefix(input, start, end);
    let colon = ByteScan::find(input, protocol, end, b':');
    if colon == end {
      return UrlVerdict::Refused;
    }
    let rest = colon + 1;
    let fragment = ByteScan::find(input, rest, end, b'#');
    if !ByteScan::is_word(input, protocol, colon, b"jar") {
      Self::judge_known(input, protocol, colon, fragment)
    } else if protocol == 0 {
      Self::judge_archive(input, rest, fragment)
    } else if rest == fragment && fragment < end {
      UrlVerdict::Accepted
    } else {
      UrlVerdict::Refused
    }
  }

  fn skip_url_prefix(input: &[u8], start: usize, end: usize) -> usize {
    let colon = ByteScan::find(input, start, end, b':');
    if colon < end && ByteScan::is_word(input, start, colon, b"url") {
      colon + 1
    } else {
      start
    }
  }

  /// Judges the URL of the archive in `start..end`, which is no `jar:` URL itself.
  fn judge_archive(input: &[u8], start: usize, end: usize) -> UrlVerdict {
    let Some(archive_end) = Self::before_entry(input, start, end) else {
      return UrlVerdict::Refused;
    };
    let archive = ByteScan::trim_start(input, start, archive_end);
    let archive_end = ByteScan::trim_end(input, archive, archive_end);
    let protocol = Self::skip_url_prefix(input, archive, archive_end);
    let colon = ByteScan::find(input, protocol, archive_end, b':');
    if colon == archive_end {
      UrlVerdict::Refused
    } else {
      Self::judge_known(input, protocol, colon, archive_end)
    }
  }

  /// Index of the last `!/`.
  fn before_entry(input: &[u8], start: usize, end: usize) -> Option<usize> {
    let mut idx = end;
    while idx - start >= 2 {
      if input[idx - 2] == b'!' && input[idx - 1] == b'/' {
        break;
      }
      idx -= 1;
    }
    if idx - start >= 2 {
      Some(idx - 2)
    } else {
      None
    }
  }

  /// Judges a URL that names no archive. Its protocol ends at `colon`, and `end` leaves out its fragment.
  fn judge_known(input: &[u8], protocol: usize, colon: usize, end: usize) -> UrlVerdict {
    let rest = colon + 1;
    if ByteScan::is_word(input, protocol, colon, b"mailto") {
      return if CharScan::has_char_outside(input, rest, end, &CharScan::WHITE_SPACE) {
        UrlVerdict::Accepted
      } else {
        UrlVerdict::Refused
      };
    }
    if Self::has_authority(input, protocol, colon) {
      AuthorityRule::judge(input, rest, end)
    } else {
      UrlVerdict::Refused
    }
  }

  fn has_authority(input: &[u8], start: usize, end: usize) -> bool {
    ByteScan::is_word(input, start, end, b"http")
      || ByteScan::is_word(input, start, end, b"https")
      || ByteScan::is_word(input, start, end, b"ftp")
      || ByteScan::is_word(input, start, end, b"file")
      || ByteScan::is_word(input, start, end, b"jrt")
      || ByteScan::is_word(input, start, end, b"jmod")
  }

  /// Returns the byte offset of the path suffix in a `file:` origin.
  /// A bare `file:` has an empty path. An authority needs a following slash to name a file.
  pub fn file_path_start(input: &[u8]) -> Option<usize> {
    if !Self::has_file_scheme(input) {
      return None;
    }
    if input.len() < 7 || input[5] != b'/' || input[6] != b'/' {
      return Some(5);
    }
    let slash = ByteScan::find(input, 7, input.len(), b'/');
    if slash == input.len() {
      None
    } else {
      Some(slash)
    }
  }

  fn has_file_scheme(input: &[u8]) -> bool {
    input.len() >= 5 && input[0] == b'f' && input[1] == b'i' && input[2] == b'l' && input[3] == b'e' && input[4] == b':'
  }
}
