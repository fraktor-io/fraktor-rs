// SPDX-License-Identifier: Apache-2.0

//! JSON quoted-string escape decoder with UTF-16 surrogate pair combination (`HOCON.md`).

/// Result of decoding one JSON escape sequence starting at `\`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum EscapeDecoding {
  /// Valid escape sequence decoded into a Unicode scalar code point and consumed byte length.
  Decoded {
    /// Decoded Unicode scalar value (`0..=0xD7FF` or `0xE000..=0x10FFFF`).
    code_point: u32,
    /// Number of input bytes consumed (`2`, `6`, or `12`).
    consumed: usize,
  },
  /// Input is empty or ends before the escape sequence completes.
  Incomplete,
  /// Input does not start with `\` or the escaped byte is not a documented JSON escape.
  UnknownEscape,
  /// One of the four hex digits in `\uXXXX` is not an ASCII hexadecimal digit.
  InvalidHex,
  /// Lone UTF-16 high surrogate (without a following low surrogate) or lone low surrogate.
  LoneSurrogate,
}

impl EscapeDecoding {
  fn parse_hex_digit(byte: u8) -> Option<u8> {
    match byte {
      | b'0'..=b'9' => Some(byte - b'0'),
      | b'a'..=b'f' => Some(byte - b'a' + 10),
      | b'A'..=b'F' => Some(byte - b'A' + 10),
      | _ => None,
    }
  }

  /// Decodes one of the eight RFC 8259 single-character escapes after `\`.
  pub fn decode_simple(byte: u8) -> Option<u32> {
    match byte {
      | b'"' => Some(0x22),
      | b'\\' => Some(0x5C),
      | b'/' => Some(0x2F),
      | b'b' => Some(0x08),
      | b'f' => Some(0x0C),
      | b'n' => Some(0x0A),
      | b'r' => Some(0x0D),
      | b't' => Some(0x09),
      | _ => None,
    }
  }

  fn is_high_surrogate(code_unit: u16) -> bool {
    matches!(code_unit, 0xD800..=0xDBFF)
  }

  fn is_low_surrogate(code_unit: u16) -> bool {
    matches!(code_unit, 0xDC00..=0xDFFF)
  }

  /// Combines a UTF-16 high/low surrogate pair into a scalar code point (`0x10000..=0x10FFFF`).
  pub fn combine_surrogate_pair(high: u16, low: u16) -> Option<u32> {
    if !Self::is_high_surrogate(high) || !Self::is_low_surrogate(low) {
      return None;
    }
    Some(0x10000 + ((high - 0xD800) as u32) * 1024 + ((low - 0xDC00) as u32))
  }

  /// Resolves a decoded `\uXXXX` code unit and optional following `\uYYYY` unit, combining valid
  /// UTF-16 surrogate pairs and rejecting lone surrogates.
  pub fn decode_code_unit(first: u16, second: Option<u16>) -> Self {
    if Self::is_low_surrogate(first) {
      return Self::LoneSurrogate;
    }
    if Self::is_high_surrogate(first) {
      let Some(low) = second else {
        return Self::LoneSurrogate;
      };
      return match Self::combine_surrogate_pair(first, low) {
        | Some(cp) => Self::Decoded { code_point: cp, consumed: 12 },
        | None => Self::LoneSurrogate,
      };
    }
    Self::Decoded { code_point: first as u32, consumed: 6 }
  }

  #[expect(clippy::question_mark, reason = "Aeneas extracts explicit let-else without core::ops::Try")]
  fn parse_hex4(input: &[u8], start: usize) -> Option<u16> {
    if start > input.len() || input.len() - start < 4 {
      return None;
    }
    let (mut acc, mut offset) = (0_u16, 0_usize);
    while offset < 4 {
      let Some(nibble) = Self::parse_hex_digit(input[start + offset]) else {
        return None;
      };
      acc = acc * 16 + (nibble as u16);
      offset += 1;
    }
    Some(acc)
  }

  fn decode_unicode(input: &[u8]) -> Self {
    if input.len() < 6 {
      return Self::Incomplete;
    }
    let Some(first) = Self::parse_hex4(input, 2) else {
      return Self::InvalidHex;
    };
    if !Self::is_high_surrogate(first) || input.len() < 8 || input[6] != b'\\' || input[7] != b'u' {
      return Self::decode_code_unit(first, None);
    }
    if input.len() < 12 {
      return Self::Incomplete;
    }
    let Some(low) = Self::parse_hex4(input, 8) else {
      return Self::InvalidHex;
    };
    Self::decode_code_unit(first, Some(low))
  }

  /// Decodes a single JSON escape sequence starting at `input[0]` (expected to be `\`).
  #[expect(clippy::len_zero, reason = "Aeneas extracts len() == 0 without core::slice::Slice::is_empty")]
  pub fn decode(input: &[u8]) -> Self {
    if input.len() == 0 {
      return Self::Incomplete;
    }
    if input[0] != b'\\' {
      return Self::UnknownEscape;
    }
    if input.len() < 2 {
      return Self::Incomplete;
    }
    if let Some(cp) = Self::decode_simple(input[1]) {
      return Self::Decoded { code_point: cp, consumed: 2 };
    }
    if input[1] != b'u' {
      Self::UnknownEscape
    } else {
      Self::decode_unicode(input)
    }
  }
}
