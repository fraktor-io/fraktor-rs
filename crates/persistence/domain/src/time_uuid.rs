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

//! Validity and order of time-based tag offsets.

use core::cmp::Ordering;

/// A version-one UUID reduced to what orders it. The version is the same for all of
/// them, so two equal values are the same UUID.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct TimeUuid {
  timestamp: u64,
  tail: u64,
}

const fn digit(byte: u8) -> Option<u8> {
  if byte >= b'0' && byte <= b'9' {
    Some(byte - b'0')
  } else if byte >= b'a' && byte <= b'f' {
    Some(byte - b'a' + 10)
  } else if byte >= b'A' && byte <= b'F' {
    Some(byte - b'A' + 10)
  } else {
    None
  }
}

const fn hyphen_at(at: usize) -> bool {
  at == 8 || at == 13 || at == 18 || at == 23
}

/// The 128 bits written in canonical form: 32 hexadecimal digits of either case in
/// groups of 8, 4, 4, 4 and 12.
const fn bits(text: &[u8]) -> Option<u128> {
  if text.len() != 36 {
    return None;
  }
  let mut value = 0_u128;
  let mut at = 0;
  while at < 36 {
    let byte = text[at];
    if hyphen_at(at) {
      if byte != b'-' {
        return None;
      }
    } else {
      match digit(byte) {
        | Some(digit) => value = value * 16 + digit as u128,
        | None => return None,
      }
    }
    at += 1;
  }
  Some(value)
}

impl TimeUuid {
  /// Reads a canonical UUID and rejects every version but one. As in Pekko, the variant
  /// bits are not checked.
  #[must_use]
  pub const fn parse(text: &[u8]) -> Option<Self> {
    match bits(text) {
      | Some(value) => Self::from_bits(value),
      | None => None,
    }
  }

  /// The timestamp is stored with its low 32 bits first, then the middle 16 bits, then
  /// the version and the high 12 bits.
  const fn from_bits(value: u128) -> Option<Self> {
    let head = (value / 0x1_0000_0000_0000_0000) as u64;
    if head / 0x1000 % 0x10 != 1 {
      return None;
    }
    let low = head / 0x1_0000_0000;
    let mid = head / 0x1_0000 % 0x1_0000;
    let high = head % 0x1000;
    let timestamp = high * 0x1_0000_0000_0000 + mid * 0x1_0000_0000 + low;
    Some(Self { timestamp, tail: (value % 0x1_0000_0000_0000_0000) as u64 })
  }

  /// Chronological order, then the unsigned order of the lower 64 bits.
  #[must_use]
  pub const fn order(self, other: Self) -> Ordering {
    if self.timestamp < other.timestamp {
      Ordering::Less
    } else if self.timestamp > other.timestamp {
      Ordering::Greater
    } else if self.tail < other.tail {
      Ordering::Less
    } else if self.tail > other.tail {
      Ordering::Greater
    } else {
      Ordering::Equal
    }
  }
}
