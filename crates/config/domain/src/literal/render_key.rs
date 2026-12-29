// SPDX-License-Identifier: Apache-2.0

//! Object key order for rendering, per `ConfigValueTest.scala:984-988` (config v1.4.9).

use core::cmp::Ordering;

use crate::literal::NumberShape;

/// Ordering of object keys in rendered JSON and HOCON.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RenderKey;

impl RenderKey {
  /// Compares nonempty ASCII digit strings by value, ahead of all other keys in byte order.
  /// Leading zeros do not break ties. No integer conversion limits the number of digits.
  pub fn compare(left: &[u8], right: &[u8]) -> Ordering {
    match (Self::number_start(left), Self::number_start(right)) {
      | (Some(i), Some(j)) => match (left.len() - i).cmp(&(right.len() - j)) {
        | Ordering::Equal => Self::compare_bytes(left, i, right, j),
        | order => order,
      },
      | (Some(_), None) => Ordering::Less,
      | (None, Some(_)) => Ordering::Greater,
      | (None, None) => Self::compare_bytes(left, 0, right, 0),
    }
  }

  /// Index of the first significant digit, or the end of the key for zero.
  #[expect(clippy::len_zero, reason = "Aeneas extracts len() == 0 without core::slice::Slice::is_empty")]
  fn number_start(key: &[u8]) -> Option<usize> {
    if key.len() == 0 || NumberShape::scan_digits(key, 0) != key.len() {
      return None;
    }
    let mut i = 0;
    while i < key.len() && key[i] == b'0' {
      i += 1;
    }
    Some(i)
  }

  fn compare_bytes(left: &[u8], mut i: usize, right: &[u8], mut j: usize) -> Ordering {
    while i < left.len() && j < right.len() {
      match left[i].cmp(&right[j]) {
        | Ordering::Equal => {
          i += 1;
          j += 1;
        },
        | order => return order,
      }
    }
    (left.len() - i).cmp(&(right.len() - j))
  }
}
