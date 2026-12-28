// SPDX-License-Identifier: Apache-2.0

//! HOCON 1.0 automatic boolean-word recognition per `HOCON.md` "Automatic type conversions".

/// Recognized lowercase boolean word for string-to-boolean conversion.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BoolWord {
  /// Documented true spelling (`true`, `yes`, or `on`).
  True,
  /// Documented false spelling (`false`, `no`, or `off`).
  False,
  /// Input is not one of the six documented boolean words.
  None,
}

impl BoolWord {
  /// Classifies an exact byte slice as a HOCON boolean conversion word.
  ///
  /// Only lowercase `true`, `yes`, `on` ([`BoolWord::True`]) and `false`, `no`, `off`
  /// ([`BoolWord::False`]) are accepted per `HOCON.md` "Automatic type conversions".
  pub fn parse(input: &[u8]) -> Self {
    let len = input.len();
    if len == 2 {
      let b0 = input[0];
      if b0 == b'o' {
        if input[1] == b'n' {
          Self::True
        } else {
          Self::None
        }
      } else if b0 == b'n' {
        if input[1] == b'o' {
          Self::False
        } else {
          Self::None
        }
      } else {
        Self::None
      }
    } else if len == 3 {
      let b0 = input[0];
      if b0 == b'y' {
        if input[1] == b'e' && input[2] == b's' {
          Self::True
        } else {
          Self::None
        }
      } else if b0 == b'o' {
        if input[1] == b'f' && input[2] == b'f' {
          Self::False
        } else {
          Self::None
        }
      } else {
        Self::None
      }
    } else if len == 4 {
      if input[0] == b't' && input[1] == b'r' && input[2] == b'u' && input[3] == b'e' {
        Self::True
      } else {
        Self::None
      }
    } else if len == 5 {
      if input[0] == b'f' && input[1] == b'a' && input[2] == b'l' && input[3] == b's' && input[4] == b'e' {
        Self::False
      } else {
        Self::None
      }
    } else {
      Self::None
    }
  }

  /// Converts a recognized boolean word into `Some(bool)`, returning `None` otherwise.
  pub fn as_bool(self) -> Option<bool> {
    match self {
      | Self::True => Some(true),
      | Self::False => Some(false),
      | Self::None => Option::None,
    }
  }
}
