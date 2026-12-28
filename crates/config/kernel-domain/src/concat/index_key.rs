// SPDX-License-Identifier: Apache-2.0

//! Object keys that index a list per `HOCON.md` "Conversion of numerically-indexed objects to
//! arrays".

/// Object key that is a non-negative decimal integer, ordered by its numeric value.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct IndexKey {
  value: u64,
}

impl IndexKey {
  /// Reads `key` as an index, or returns `None` when it is not all ASCII digits or exceeds `u64`.
  #[expect(clippy::len_zero, reason = "Aeneas extracts len() == 0 without core::slice::Slice::is_empty")]
  pub fn parse(key: &[u8]) -> Option<Self> {
    let mut valid = key.len() != 0;
    let mut value: u64 = 0;
    let mut idx: usize = 0;
    while valid && idx < key.len() {
      let byte = key[idx];
      if byte < b'0' {
        valid = false;
      } else {
        let digit = (byte - b'0') as u64;
        if digit > 9 || value > (u64::MAX - digit) / 10 {
          valid = false;
        } else {
          value = value * 10 + digit;
          idx += 1;
        }
      }
    }
    if valid {
      Some(Self { value })
    } else {
      None
    }
  }

  /// Returns the numeric value that orders the list elements.
  pub fn value(self) -> u64 {
    self.value
  }
}
