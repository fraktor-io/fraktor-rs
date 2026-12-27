// SPDX-License-Identifier: Apache-2.0

//! Reads the bytes `start..end` of a text as the UTF-8 characters of the Basic Multilingual Plane. Every caller
//! keeps `start <= end <= input.len()`.

/// The code points from the first to the last one, both included.
type CodeRange = (u32, u32);

pub(super) struct CharScan;

impl CharScan {
  /// The characters of no host: blanks, control characters, ASCII delimiters, and what turns into a text with an
  /// ASCII delimiter under a compatibility normalization.
  pub(super) const DELIMITERS: [CodeRange; 20] = [
    (0x00, 0x20),
    (0x22, 0x22),
    (0x3a, 0x3a),
    (0x3c, 0x3c),
    (0x3e, 0x3e),
    (0x5b, 0x5e),
    (0x60, 0x60),
    (0x7b, 0x7d),
    (0x7f, 0x7f),
    (0x2047, 0x2049),
    (0x2100, 0x2101),
    (0x2105, 0x2106),
    (0x2a74, 0x2a74),
    (0xfe55, 0xfe56),
    (0xfe5f, 0xfe5f),
    (0xfe6b, 0xfe6b),
    (0xff03, 0xff03),
    (0xff0f, 0xff0f),
    (0xff1a, 0xff1a),
    (0xff1f, 0xff20),
  ];

  /// Unicode white space without the no-break spaces, and the control characters that count as white space.
  pub(super) const WHITE_SPACE: [CodeRange; 8] = [
    (0x09, 0x0d),
    (0x1c, 0x20),
    (0x1680, 0x1680),
    (0x2000, 0x2006),
    (0x2008, 0x200a),
    (0x2028, 0x2029),
    (0x205f, 0x205f),
    (0x3000, 0x3000),
  ];

  /// The digits 0 to 9 of each script that has decimal digits.
  pub(super) const DIGITS: [CodeRange; 37] = [
    (0x30, 0x39),
    (0x660, 0x669),
    (0x6f0, 0x6f9),
    (0x7c0, 0x7c9),
    (0x966, 0x96f),
    (0x9e6, 0x9ef),
    (0xa66, 0xa6f),
    (0xae6, 0xaef),
    (0xb66, 0xb6f),
    (0xbe6, 0xbef),
    (0xc66, 0xc6f),
    (0xce6, 0xcef),
    (0xd66, 0xd6f),
    (0xde6, 0xdef),
    (0xe50, 0xe59),
    (0xed0, 0xed9),
    (0xf20, 0xf29),
    (0x1040, 0x1049),
    (0x1090, 0x1099),
    (0x17e0, 0x17e9),
    (0x1810, 0x1819),
    (0x1946, 0x194f),
    (0x19d0, 0x19d9),
    (0x1a80, 0x1a89),
    (0x1a90, 0x1a99),
    (0x1b50, 0x1b59),
    (0x1bb0, 0x1bb9),
    (0x1c40, 0x1c49),
    (0x1c50, 0x1c59),
    (0xa620, 0xa629),
    (0xa8d0, 0xa8d9),
    (0xa900, 0xa909),
    (0xa9d0, 0xa9d9),
    (0xa9f0, 0xa9f9),
    (0xaa50, 0xaa59),
    (0xabf0, 0xabf9),
    (0xff10, 0xff19),
  ];

  /// Stands for a byte that is in no character of the Basic Multilingual Plane. No table has it.
  const UNKNOWN: u32 = 0xfffd;

  /// Whether a character of `start..end` is in `ranges`.
  pub(super) fn has_char_in(input: &[u8], start: usize, end: usize, ranges: &[CodeRange]) -> bool {
    let mut idx = start;
    while idx < end {
      let (code, next) = Self::decode(input, idx, end);
      if Self::position(ranges, code) < ranges.len() {
        break;
      }
      idx = next;
    }
    idx < end
  }

  /// Whether a character of `start..end` is not in `ranges`.
  pub(super) fn has_char_outside(input: &[u8], start: usize, end: usize, ranges: &[CodeRange]) -> bool {
    let mut idx = start;
    while idx < end {
      let (code, next) = Self::decode(input, idx, end);
      if Self::position(ranges, code) == ranges.len() {
        break;
      }
      idx = next;
    }
    idx < end
  }

  /// The value of the decimal digit that starts at `start`, and the index after it.
  pub(super) fn digit(input: &[u8], start: usize, end: usize) -> Option<(u32, usize)> {
    let (code, next) = Self::decode(input, start, end);
    let idx = Self::position(&Self::DIGITS, code);
    if idx < Self::DIGITS.len() {
      Some((code - Self::DIGITS[idx].0, next))
    } else {
      None
    }
  }

  /// Index of the first range with `code`, or the number of ranges.
  fn position(ranges: &[CodeRange], code: u32) -> usize {
    let mut idx = 0;
    while idx < ranges.len() {
      let (first, last) = ranges[idx];
      if first <= code && code <= last {
        break;
      }
      idx += 1;
    }
    idx
  }

  /// The code point of the character that starts at `start`, which is before `end`, and the index after it.
  fn decode(input: &[u8], start: usize, end: usize) -> (u32, usize) {
    let first = input[start] as u32;
    let next = start + 1;
    if first < 0x80 {
      return (first, next);
    }
    let Some(second) = Self::continuation(input, next, end) else {
      return (Self::UNKNOWN, next);
    };
    if first < 0xc2 {
      return (Self::UNKNOWN, next);
    }
    if first < 0xe0 {
      return ((first - 0xc0) * 64 + second, next + 1);
    }
    if first > 0xef {
      return (Self::UNKNOWN, next);
    }
    let Some(third) = Self::continuation(input, next + 1, end) else {
      return (Self::UNKNOWN, next);
    };
    let code = (first - 0xe0) * 4096 + second * 64 + third;
    if code < 0x800 {
      (Self::UNKNOWN, next)
    } else {
      (code, next + 2)
    }
  }

  /// The six bits of the continuation byte at `idx`.
  fn continuation(input: &[u8], idx: usize, end: usize) -> Option<u32> {
    if idx < end && input[idx] >= 0x80 && input[idx] < 0xc0 {
      Some((input[idx] - 0x80) as u32)
    } else {
      None
    }
  }
}
