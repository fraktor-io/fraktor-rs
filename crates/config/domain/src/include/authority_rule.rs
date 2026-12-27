// SPDX-License-Identifier: Apache-2.0

//! The user information, the host, and the port of a URL, as `java.net.URL` takes them.

use crate::include::{byte_scan::ByteScan, UrlVerdict};

pub(super) struct AuthorityRule;

impl AuthorityRule {
  const MAX_PORT: u32 = 2_147_483_647;

  /// Judges `start..end`, which is what follows the protocol and its colon. An authority with several `@` has
  /// no host that could be wrong.
  pub(super) fn judge(input: &[u8], start: usize, end: usize) -> UrlVerdict {
    if end - start < 2 || input[start] != b'/' || input[start + 1] != b'/' {
      return UrlVerdict::Accepted;
    }
    let authority = start + 2;
    let authority_end = Self::authority_end(input, authority, end);
    let at = ByteScan::find(input, authority, authority_end, b'@');
    if at == authority_end {
      return Self::judge_host(input, authority, authority_end);
    }
    let host = at + 1;
    if ByteScan::find(input, host, authority_end, b'@') < authority_end {
      return if ByteScan::is_plain(input, authority, authority_end) {
        UrlVerdict::Accepted
      } else {
        UrlVerdict::Refused
      };
    }
    if ByteScan::is_plain(input, authority, at)
      && ByteScan::find(input, authority, at, b'[') == at
      && ByteScan::find(input, authority, at, b']') == at
    {
      Self::judge_host(input, host, authority_end)
    } else {
      UrlVerdict::Refused
    }
  }

  /// Judges the host and the port, which follow the user information.
  fn judge_host(input: &[u8], start: usize, end: usize) -> UrlVerdict {
    if start < end && input[start] == b'[' {
      return Self::judge_bracketed(input, start + 1, end);
    }
    let colon = ByteScan::find(input, start, end, b':');
    if colon == end || Self::is_port(input, colon + 1, end) {
      UrlVerdict::Accepted
    } else {
      UrlVerdict::Refused
    }
  }

  fn judge_bracketed(input: &[u8], start: usize, end: usize) -> UrlVerdict {
    let close = ByteScan::find(input, start, end, b']');
    if close == end {
      return UrlVerdict::Refused;
    }
    let after = close + 1;
    if after == end || (input[after] == b':' && Self::is_port(input, after + 1, end)) {
      UrlVerdict::AcceptedIfIpv6 { start, end: ByteScan::find(input, start, close, b'%') }
    } else {
      UrlVerdict::Refused
    }
  }

  fn authority_end(input: &[u8], start: usize, end: usize) -> usize {
    let mut idx = start;
    while idx < end {
      let byte = input[idx];
      if byte == b'/' || byte == b'?' || byte == b'#' {
        break;
      }
      idx += 1;
    }
    idx
  }

  /// Whether the bytes are empty or an `i32` from -1 on, with an optional sign.
  fn is_port(input: &[u8], start: usize, end: usize) -> bool {
    if start == end {
      return true;
    }
    let first = input[start];
    if first == b'-' {
      Self::is_number(input, start + 1, end, 1)
    } else if first == b'+' {
      Self::is_number(input, start + 1, end, Self::MAX_PORT)
    } else {
      Self::is_number(input, start, end, Self::MAX_PORT)
    }
  }

  /// Whether the bytes are one or more digits with a value up to `max`.
  #[expect(
    clippy::manual_is_ascii_check,
    reason = "Aeneas extracts plain byte range checks without core::num::u8::is_ascii_digit"
  )]
  fn is_number(input: &[u8], start: usize, end: usize, max: u32) -> bool {
    let mut idx = start;
    let mut value: u32 = 0;
    while idx < end {
      let byte = input[idx];
      if !matches!(byte, b'0'..=b'9') {
        break;
      }
      let digit = (byte - b'0') as u32;
      if digit > max || value > (max - digit) / 10 {
        break;
      }
      value = value * 10 + digit;
      idx += 1;
    }
    start < end && idx == end
  }
}
