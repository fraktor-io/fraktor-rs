// SPDX-License-Identifier: Apache-2.0

//! HOCON unquoted string start and boundary scanner per `HOCON.md` "Unquoted strings".

use crate::literal::{KeywordPrefix, NumberShape};
use crate::text::CharClass;

/// Zero-allocation start and boundary rules for HOCON unquoted strings.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct UnquotedRule;

impl UnquotedRule {
  /// Returns `true` when `code_point` is permitted inside an unquoted string per [`CharClass`].
  pub fn can_continue_code_point(code_point: u32) -> bool {
    CharClass::classify(code_point).can_appear_in_unquoted()
  }

  fn is_double_slash_at(input: &[u8], index: usize) -> bool {
    if index >= input.len() {
      return false;
    }
    let rem = input.len() - index;
    rem >= 2 && input[index] == b'/' && input[index + 1] == b'/'
  }

  fn decode_utf8_at(input: &[u8], index: usize) -> Option<u32> {
    let b0 = input[index];
    let (len, mut cp, min_cp): (usize, u32, u32) = if b0 < 0x80 {
      (1, b0 as u32, 0)
    } else if b0 < 0xC2 {
      (0, 0, 0)
    } else if b0 <= 0xDF {
      (2, (b0 & 0x1F) as u32, 0x80)
    } else if b0 <= 0xEF {
      (3, (b0 & 0x0F) as u32, 0x800)
    } else if b0 <= 0xF4 {
      (4, (b0 & 0x07) as u32, 0x10000)
    } else {
      (0, 0, 0)
    };
    if len == 0 || input.len() - index < len {
      return None;
    }
    let (mut off, mut ok): (usize, bool) = (1, true);
    while off < len {
      let b = input[index + off];
      if (b & 0xC0) != 0x80 {
        ok = false;
        break;
      }
      cp = (cp << 6) | ((b & 0x3F) as u32);
      off += 1;
    }
    if !ok || cp < min_cp || cp > 0x10FFFF || (cp & 0xF800) == 0xD800 {
      return None;
    }
    Some(cp)
  }

  pub(crate) fn is_stop_at(input: &[u8], index: usize) -> bool {
    if index >= input.len() || Self::is_double_slash_at(input, index) {
      return true;
    }
    match Self::decode_utf8_at(input, index) {
      | Some(cp) => !CharClass::classify(cp).can_appear_in_unquoted(),
      | None => false,
    }
  }

  /// Returns `true` when `input` can legally begin an unquoted string token.
  #[expect(clippy::len_zero, reason = "Aeneas extracts len() == 0 without core::slice::Slice::is_empty")]
  pub fn can_start(input: &[u8]) -> bool {
    if input.len() == 0 || NumberShape::is_number_start(input[0]) {
      return false;
    }
    if !matches!(KeywordPrefix::detect(input), KeywordPrefix::None) {
      return false;
    }
    !Self::is_stop_at(input, 0)
  }

  /// Scans the leading unquoted byte span from `input`, returning its byte length (`0` if `input`
  /// cannot begin an unquoted string).
  pub fn scan(input: &[u8]) -> usize {
    if !Self::can_start(input) {
      return 0;
    }
    let mut idx: usize = 1;
    while idx < input.len() {
      if Self::is_stop_at(input, idx) {
        break;
      }
      idx += 1;
    }
    idx
  }
}
