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

  /// Parses an ASCII decimal signed 32-bit UID from `bytes`.
  ///
  /// Accepts an optional leading `+` or `-` followed by one or more ASCII
  /// decimal digits whose value fits in `i32::MIN..=i32::MAX`. Empty slices,
  /// bare signs, non-digit bytes, and out-of-range magnitudes return `None`.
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
      let byte = bytes[index];
      match byte {
        | b'0'..=b'9' => {
          let digit = (byte - b'0') as i64;
          let next_acc = acc * 10 + digit;
          if next_acc > limit {
            valid = false;
          } else {
            acc = next_acc;
            index += 1;
          }
        },
        | _ => {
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
