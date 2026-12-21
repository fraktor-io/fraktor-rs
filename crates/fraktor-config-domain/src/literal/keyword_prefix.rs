// SPDX-License-Identifier: Apache-2.0

//! Leading HOCON keyword recognition (`true`, `false`, `null`) per `HOCON.md`.

/// Keyword literal recognized strictly at the start of a HOCON token.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum KeywordPrefix {
  /// The `true` boolean literal prefix (4 bytes).
  True,
  /// The `false` boolean literal prefix (5 bytes).
  False,
  /// The `null` literal prefix (4 bytes).
  Null,
  /// Input does not start with `true`, `false`, or `null`.
  None,
}

impl KeywordPrefix {
  fn matches_tail3(input: &[u8], b1: u8, b2: u8, b3: u8) -> bool {
    if input.len() < 4 || input[1] != b1 {
      return false;
    }
    input[2] == b2 && input[3] == b3
  }

  /// Detects whether `input` starts with exact lowercase `true`, `false`, or `null`.
  #[expect(clippy::len_zero, reason = "Aeneas extracts len() == 0 without core::slice::Slice::is_empty")]
  pub fn detect(input: &[u8]) -> Self {
    if input.len() == 0 {
      return Self::None;
    }
    let b0 = input[0];
    if b0 == b't' {
      if Self::matches_tail3(input, b'r', b'u', b'e') {
        Self::True
      } else {
        Self::None
      }
    } else if b0 == b'f' {
      if input.len() >= 5 && input[4] == b'e' && Self::matches_tail3(input, b'a', b'l', b's') {
        Self::False
      } else {
        Self::None
      }
    } else if b0 == b'n' {
      if Self::matches_tail3(input, b'u', b'l', b'l') {
        Self::Null
      } else {
        Self::None
      }
    } else {
      Self::None
    }
  }

  /// Returns the byte length of the recognized keyword prefix (`4`, `5`, or `0`).
  pub fn consumed_len(self) -> usize {
    match self {
      | Self::True | Self::Null => 4,
      | Self::False => 5,
      | Self::None => 0,
    }
  }
}
