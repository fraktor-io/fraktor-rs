// SPDX-License-Identifier: Apache-2.0

//! JSON number grammar scanner for HOCON tokens (`HOCON.md` "Unchanged from JSON").

/// Classification and consumed byte length of a leading JSON number token.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum NumberShape {
  /// Valid JSON integer token (`-?(0|[1-9][0-9]*)`) occupying the given byte length.
  Integer(usize),
  /// Valid JSON decimal or scientific-notation token occupying the given byte length.
  Decimal(usize),
  /// Input is empty or does not begin with `0..=9` or `-`.
  NoNumber,
  /// Input begins with `0..=9` or `-` but violates JSON number syntax.
  Invalid,
}

impl NumberShape {
  #[expect(
    clippy::manual_is_ascii_check,
    reason = "Aeneas extracts plain byte range checks without core::num::u8::is_ascii_digit"
  )]
  fn is_ascii_digit(byte: u8) -> bool {
    matches!(byte, b'0'..=b'9')
  }

  /// Returns `true` when `byte` can start a JSON number token (`0..=9` or `-`).
  pub fn is_number_start(byte: u8) -> bool {
    byte == b'-' || Self::is_ascii_digit(byte)
  }

  fn scan_digits(input: &[u8], start: usize) -> usize {
    let mut idx = start;
    while idx < input.len() {
      if !Self::is_ascii_digit(input[idx]) {
        break;
      }
      idx += 1;
    }
    idx
  }

  fn scan_digits_nonempty(input: &[u8], start: usize) -> Option<usize> {
    if start >= input.len() || !Self::is_ascii_digit(input[start]) {
      return None;
    }
    Some(Self::scan_digits(input, start + 1))
  }

  fn scan_int(input: &[u8], start: usize) -> Option<usize> {
    if start >= input.len() || !Self::is_ascii_digit(input[start]) {
      return None;
    }
    let next = start + 1;
    if input[start] == b'0' {
      if next < input.len() && Self::is_ascii_digit(input[next]) {
        return None;
      }
      return Some(next);
    }
    Some(Self::scan_digits(input, next))
  }

  fn scan_exp(input: &[u8], exp_idx: usize) -> Option<usize> {
    let after_e = exp_idx + 1;
    if after_e >= input.len() {
      return None;
    }
    let sign = input[after_e];
    let digit_start = if sign == b'+' || sign == b'-' { after_e + 1 } else { after_e };
    Self::scan_digits_nonempty(input, digit_start)
  }

  fn scan_exp_tail(input: &[u8], idx: usize, is_decimal: bool) -> Self {
    if idx < input.len() {
      let b = input[idx];
      let is_exp = b == b'e' || b == b'E';
      if is_exp {
        return match Self::scan_exp(input, idx) {
          | Some(end) => Self::Decimal(end),
          | None => Self::Invalid,
        };
      }
    }
    if is_decimal {
      Self::Decimal(idx)
    } else {
      Self::Integer(idx)
    }
  }

  fn scan_tail(input: &[u8], after_int: usize) -> Self {
    if after_int < input.len() && input[after_int] == b'.' {
      return match Self::scan_digits_nonempty(input, after_int + 1) {
        | Some(after_frac) => Self::scan_exp_tail(input, after_frac, true),
        | None => Self::Invalid,
      };
    }
    Self::scan_exp_tail(input, after_int, false)
  }

  /// Scans a leading JSON number from `input`, rejecting leading zeros and bare dots.
  #[expect(clippy::len_zero, reason = "Aeneas extracts len() == 0 without core::slice::Slice::is_empty")]
  pub fn scan(input: &[u8]) -> Self {
    if input.len() == 0 {
      return Self::NoNumber;
    }
    let first = input[0];
    if !Self::is_number_start(first) {
      return Self::NoNumber;
    }
    let int_start: usize = if first == b'-' { 1 } else { 0 };
    let Some(after_int) = Self::scan_int(input, int_start) else {
      return Self::Invalid;
    };
    Self::scan_tail(input, after_int)
  }

  /// Returns the consumed byte length for a valid number, or `0` otherwise.
  pub fn consumed_len(self) -> usize {
    match self {
      | Self::Integer(len) | Self::Decimal(len) => len,
      | Self::NoNumber | Self::Invalid => 0,
    }
  }
}
