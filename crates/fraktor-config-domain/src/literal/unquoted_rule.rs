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

  fn is_stop_at(input: &[u8], index: usize) -> bool {
    if index >= input.len() || Self::is_double_slash_at(input, index) {
      return true;
    }
    let b0 = input[index];
    if b0 < 0x80 {
      !CharClass::classify(b0 as u32).can_appear_in_unquoted()
    } else {
      false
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
