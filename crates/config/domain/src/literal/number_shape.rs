// SPDX-License-Identifier: Apache-2.0

//! Number grammar scanner for HOCON tokens (`HOCON.md:270-276`).
//!
//! Config 1.4.9 takes every number of JSON and the spellings `007`, `1.` and `-.5` as well (#3128).

/// Classification and consumed byte length of a leading number token.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum NumberShape {
  /// Integer token (`-?[0-9]+`) occupying the given byte length.
  Integer(usize),
  /// Token with a dot or an exponent (`-?([0-9]+(\.[0-9]*)?|\.[0-9]+)([eE][+-]?[0-9]+)?`) occupying the given byte length.
  Decimal(usize),
  /// Input is empty or does not begin with `0..=9` or `-`.
  NoNumber,
  /// Input begins with `0..=9` or `-` but is no number.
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

  /// Returns `true` when `byte` can start a number token (`0..=9` or `-`).
  pub fn is_number_start(byte: u8) -> bool {
    byte == b'-' || Self::is_ascii_digit(byte)
  }

  pub(super) fn scan_digits(input: &[u8], start: usize) -> usize {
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
      if b == b'e' || b == b'E' {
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

  fn scan_tail(input: &[u8], after_int: usize, has_int: bool) -> Self {
    if after_int < input.len() && input[after_int] == b'.' {
      let frac_start = after_int + 1;
      let after_frac = Self::scan_digits(input, frac_start);
      return if has_int || frac_start < after_frac {
        Self::scan_exp_tail(input, after_frac, true)
      } else {
        Self::Invalid
      };
    }
    if has_int {
      Self::scan_exp_tail(input, after_int, false)
    } else {
      Self::Invalid
    }
  }

  /// Scans a leading number from `input`.
  ///
  /// Leading zeros count as in `007`, and digits may be missing on one side of the dot, as in `1.` and `-.5`.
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
    let after_int = Self::scan_digits(input, int_start);
    Self::scan_tail(input, after_int, int_start < after_int)
  }

  /// Returns the consumed byte length for a valid number, or `0` otherwise.
  pub fn consumed_len(self) -> usize {
    match self {
      | Self::Integer(len) | Self::Decimal(len) => len,
      | Self::NoNumber | Self::Invalid => 0,
    }
  }
}
