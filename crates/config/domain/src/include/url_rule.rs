// SPDX-License-Identifier: Apache-2.0

//! Which texts are a URL to config 1.4.9, which makes a `java.net.URL` before it asks the includer.

use crate::include::{authority_rule::AuthorityRule, byte_scan::ByteScan, UrlVerdict};

/// Takes a URL with a protocol that the JDK handles, and with a well-formed host and port.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct UrlRule;

impl UrlRule {
  /// Judges a whole text. Blanks around it and one `url:` in front of it do not count.
  pub fn judge(input: &[u8]) -> UrlVerdict {
    let mut start = ByteScan::trim_start(input, 0, input.len());
    let mut end = ByteScan::trim_end(input, start, input.len());
    while let Some((inner_start, inner_end)) = Self::archive_url(input, start, end) {
      start = inner_start;
      end = inner_end;
    }
    Self::judge_plain(input, start, end)
  }

  fn skip_url_prefix(input: &[u8], start: usize, end: usize) -> usize {
    let colon = ByteScan::find(input, start, end, b':');
    if colon < end && ByteScan::is_word(input, start, colon, b"url") {
      colon + 1
    } else {
      start
    }
  }

  /// The URL of the archive that a `jar:` URL names in front of its last `!/`.
  fn archive_url(input: &[u8], start: usize, end: usize) -> Option<(usize, usize)> {
    let protocol = Self::skip_url_prefix(input, start, end);
    let colon = ByteScan::find(input, protocol, end, b':');
    if colon == end || !ByteScan::is_word(input, protocol, colon, b"jar") {
      return None;
    }
    let archive = colon + 1;
    let mut idx = end;
    while idx - archive >= 2 {
      if input[idx - 2] == b'!' && input[idx - 1] == b'/' {
        break;
      }
      idx -= 1;
    }
    if idx - archive >= 2 {
      Some((archive, idx - 2))
    } else {
      None
    }
  }

  /// Judges a URL that names no archive, so a `jar:` URL without `!/` is refused here.
  fn judge_plain(input: &[u8], start: usize, end: usize) -> UrlVerdict {
    let protocol = Self::skip_url_prefix(input, start, end);
    let colon = ByteScan::find(input, protocol, end, b':');
    if colon == end {
      return UrlVerdict::Refused;
    }
    let rest = colon + 1;
    if ByteScan::is_word(input, protocol, colon, b"mailto") {
      return if rest < end { UrlVerdict::Accepted } else { UrlVerdict::Refused };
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
}
