// SPDX-License-Identifier: Apache-2.0

//! The IPv6 address between the brackets of a URL, and its zone.

use crate::include::byte_scan::ByteScan;

pub(super) struct Ipv6Rule;

impl Ipv6Rule {
  /// The number of 16-bit groups in an address.
  const GROUPS: u32 = 8;
  /// Stands for a text that is no list of groups.
  const NO_GROUPS: u32 = 9;
  /// Stands for a byte that is no digit of any base up to 16.
  const NO_FIGURE: u32 = 16;
  const DOTTED_BYTES: usize = 15;

  /// Whether `start..end` is an address, which a `%` and a zone may follow.
  pub(super) fn is_literal(input: &[u8], start: usize, end: usize) -> bool {
    let percent = ByteScan::find(input, start, end, b'%');
    Self::is_address(input, start, percent) && (percent == end || Self::is_zone(input, percent + 1, end))
  }

  fn is_zone(input: &[u8], start: usize, end: usize) -> bool {
    start < end && ByteScan::is_plain(input, start, end) && ByteScan::find(input, start, end, b'[') == end
  }

  /// Whether the bytes are eight groups, or fewer with one `::` in place of the missing ones.
  fn is_address(input: &[u8], start: usize, end: usize) -> bool {
    let gap = Self::gap(input, start, end);
    if end - gap < 2 {
      return Self::groups(input, start, end, true) == Self::GROUPS;
    }
    Self::groups(input, start, gap, false) + Self::groups(input, gap + 2, end, true) < Self::GROUPS
  }

  /// Index of the first `::`, or an index less than two bytes before `end`.
  fn gap(input: &[u8], start: usize, end: usize) -> usize {
    let mut idx = start;
    while end - idx >= 2 {
      if input[idx] == b':' && input[idx + 1] == b':' {
        break;
      }
      idx += 1;
    }
    idx
  }

  /// The number of groups between single colons, which is 0 for no bytes, and more than [`Self::GROUPS`] when the
  /// bytes are no such list. A `dotted` last part counts as two groups.
  fn groups(input: &[u8], start: usize, end: usize, dotted: bool) -> u32 {
    if start == end {
      return 0;
    }
    let mut idx = start;
    let mut count = 0;
    while count < Self::NO_GROUPS {
      let colon = ByteScan::find(input, idx, end, b':');
      if colon == end {
        count += Self::last_groups(input, idx, end, dotted);
        break;
      }
      if Self::is_numeral(input, idx, colon, 16, 0xffff) {
        count += 1;
      } else {
        count = Self::NO_GROUPS;
      }
      idx = colon + 1;
    }
    count
  }

  fn last_groups(input: &[u8], start: usize, end: usize, dotted: bool) -> u32 {
    if Self::is_numeral(input, start, end, 16, 0xffff) {
      1
    } else if dotted && Self::is_dotted(input, start, end) {
      2
    } else {
      Self::NO_GROUPS
    }
  }

  /// Whether the bytes are four octets with a dot between them.
  fn is_dotted(input: &[u8], start: usize, end: usize) -> bool {
    if end - start > Self::DOTTED_BYTES {
      return false;
    }
    let first = ByteScan::find(input, start, end, b'.');
    if first == end || !Self::is_octet(input, start, first) {
      return false;
    }
    let second = ByteScan::find(input, first + 1, end, b'.');
    if second == end || !Self::is_octet(input, first + 1, second) {
      return false;
    }
    let third = ByteScan::find(input, second + 1, end, b'.');
    third < end && Self::is_octet(input, second + 1, third) && Self::is_octet(input, third + 1, end)
  }

  fn is_octet(input: &[u8], start: usize, end: usize) -> bool {
    Self::is_numeral(input, start, end, 10, 0xff)
  }

  /// Whether the bytes are one or more ASCII digits of `base` with a value up to `max`, which is not below `base`.
  fn is_numeral(input: &[u8], start: usize, end: usize, base: u32, max: u32) -> bool {
    let mut idx = start;
    let mut value: u32 = 0;
    while idx < end {
      let figure = Self::figure(input[idx]);
      if figure >= base || value > (max - figure) / base {
        break;
      }
      value = value * base + figure;
      idx += 1;
    }
    start < end && idx == end
  }

  /// The value of a hexadecimal digit, or [`Self::NO_FIGURE`].
  fn figure(byte: u8) -> u32 {
    let lower = ByteScan::to_lower(byte);
    if lower < b'0' {
      Self::NO_FIGURE
    } else if lower <= b'9' {
      (lower - b'0') as u32
    } else if lower < b'a' {
      Self::NO_FIGURE
    } else if lower <= b'f' {
      (lower - b'a') as u32 + 10
    } else {
      Self::NO_FIGURE
    }
  }
}
