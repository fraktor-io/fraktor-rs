// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2009-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Signed 32-bit actor path UID parsed from a `#uid` path element fragment.

#[cfg(test)]
#[path = "actor_path_uid_test.rs"]
mod tests;

/// Unicode BMP `Nd` (Decimal_Number) zero code points accepted by Java's
/// `Character.digit(char, 10)` and therefore by `Integer.valueOf` in Pekko's
/// `ActorCell.splitNameAndUid`. Each entry is the start of a contiguous 10-code-point
/// range `zero..=zero + 9` representing digits `0..=9`.
const BMP_DECIMAL_DIGIT_ZEROS: [u32; 37] = [
  0x0030, 0x0660, 0x06F0, 0x07C0, 0x0966, 0x09E6, 0x0A66, 0x0AE6, 0x0B66, 0x0BE6, 0x0C66, 0x0CE6, 0x0D66, 0x0DE6,
  0x0E50, 0x0ED0, 0x0F20, 0x1040, 0x1090, 0x17E0, 0x1810, 0x1946, 0x19D0, 0x1A80, 0x1A90, 0x1B50, 0x1BB0, 0x1C40,
  0x1C50, 0xA620, 0xA8D0, 0xA900, 0xA9D0, 0xA9F0, 0xAA50, 0xABF0, 0xFF10,
];

/// Returns the base-10 digit value (`0..=9`) of a Unicode BMP decimal digit
/// code point, or `None` when `code_point` is not a BMP `Nd` decimal digit.
fn bmp_decimal_digit(code_point: u32) -> Option<u8> {
  let mut index = 0;
  while index < BMP_DECIMAL_DIGIT_ZEROS.len() {
    let base = BMP_DECIMAL_DIGIT_ZEROS[index];
    if code_point >= base && code_point <= base + 9 {
      return Some((code_point - base) as u8);
    }
    index += 1;
  }
  None
}

/// Decodes a 2-byte UTF-8 BMP decimal digit starting with `b0` (`0xC2..=0xDF`).
fn decode_two_byte_bmp_digit(bytes: &[u8], index: usize, b0: u8) -> Option<(u8, usize)> {
  if index >= bytes.len() || bytes.len() - index < 2 {
    return None;
  }
  let b1 = bytes[index + 1];
  if b1 < 0x80 {
    return None;
  }
  if b1 > 0xBF {
    return None;
  }
  let code_point = ((b0 - 0xC0) as u32) * 64 + ((b1 - 0x80) as u32);
  match bmp_decimal_digit(code_point) {
    | Some(digit) => Some((digit, 2)),
    | None => None,
  }
}

/// Decodes a 3-byte UTF-8 BMP decimal digit starting with `b0` (`0xE0..=0xEF`).
fn decode_three_byte_bmp_digit(bytes: &[u8], index: usize, b0: u8) -> Option<(u8, usize)> {
  if index >= bytes.len() || bytes.len() - index < 3 {
    return None;
  }
  let b1 = bytes[index + 1];
  let b2 = bytes[index + 2];
  let min_b1 = if b0 == 0xE0 { 0xA0 } else { 0x80 };
  if b1 < min_b1 {
    return None;
  }
  if b1 > 0xBF {
    return None;
  }
  if b2 < 0x80 {
    return None;
  }
  if b2 > 0xBF {
    return None;
  }
  let code_point = ((b0 - 0xE0) as u32) * 4096 + ((b1 - 0x80) as u32) * 64 + ((b2 - 0x80) as u32);
  match bmp_decimal_digit(code_point) {
    | Some(digit) => Some((digit, 3)),
    | None => None,
  }
}

/// Decodes one UTF-8-encoded BMP decimal digit at `bytes[index..]`, returning
/// `(digit, byte_len)` where `digit <= 9` and `byte_len` is `1`, `2`, or `3`.
fn decode_bmp_decimal_digit(bytes: &[u8], index: usize) -> Option<(u8, usize)> {
  if index >= bytes.len() {
    return None;
  }
  let b0 = bytes[index];
  match b0 {
    | b'0'..=b'9' => Some((b0 - b'0', 1)),
    | 0xC2..=0xDF => decode_two_byte_bmp_digit(bytes, index, b0),
    | 0xE0..=0xEF => decode_three_byte_bmp_digit(bytes, index, b0),
    | _ => None,
  }
}

/// The signed 32-bit UID carried by a child actor path element.
///
/// Mirrors `ActorCell.undefinedUid` (`0`) and the integer parsing of
/// `ActorCell.splitNameAndUid` (`ActorCell.scala:399-403`).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct ActorPathUid {
  value: i32,
}

impl ActorPathUid {
  /// The undefined UID (`0`), matching `ActorCell.undefinedUid`.
  pub const UNDEFINED: Self = Self { value: 0 };

  /// Wraps a raw signed 32-bit UID.
  pub const fn new(value: i32) -> Self {
    Self { value }
  }

  /// Returns the raw signed 32-bit UID.
  pub const fn get(self) -> i32 {
    self.value
  }

  /// Returns `true` when this UID identifies a concrete incarnation (`!= 0`).
  pub const fn is_defined(self) -> bool {
    self.value != 0
  }

  /// Parses a signed 32-bit decimal UID from UTF-8 `bytes`.
  ///
  /// Accepts an optional leading ASCII `+` or `-` followed by one or more
  /// Unicode BMP decimal digits (`Nd`, matching Java's `Integer.parseInt` /
  /// `Character.digit(char, 10)`) whose value fits in `i32::MIN..=i32::MAX`.
  /// Empty slices, bare signs, non-digit characters, supplementary-plane
  /// digits, and out-of-range magnitudes return `None`.
  pub fn parse_bytes(bytes: &[u8]) -> Option<Self> {
    if bytes.is_empty() {
      return None;
    }
    let first = bytes[0];
    let (negative, start) = match first {
      | b'-' => (true, 1),
      | b'+' => (false, 1),
      | _ => (false, 0),
    };
    if start == bytes.len() {
      return None;
    }
    let limit: i64 = if negative { 2_147_483_648 } else { 2_147_483_647 };
    let mut valid = true;
    let mut acc: i64 = 0;
    let mut index = start;
    while index < bytes.len() && valid {
      match decode_bmp_decimal_digit(bytes, index) {
        | Some((digit, width)) => {
          let next_acc = acc * 10 + (digit as i64);
          if next_acc > limit {
            valid = false;
          } else {
            acc = next_acc;
            index += width;
          }
        },
        | None => {
          valid = false;
        },
      }
    }
    if !valid {
      return None;
    }
    let signed = if negative { -acc } else { acc };
    Some(Self::new(signed as i32))
  }

  /// Parses a string UID fragment following `#`.
  pub fn parse(text: &str) -> Option<Self> {
    Self::parse_bytes(text.as_bytes())
  }
}
