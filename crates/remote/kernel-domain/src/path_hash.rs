// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2016-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! The hash that places a serialized path in the resolve cache (`Unsafe.java:111-145`).

#[cfg(test)]
#[path = "path_hash_test.rs"]
mod tests;

/// The state of Pekko's `Unsafe.fastHash` after some characters of a path.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PathHash {
  s0: u64,
  s1: u64,
}

impl PathHash {
  /// The state before the first character (`Unsafe.java:112-113`).
  pub const EMPTY: Self = Self { s0: 391_408, s1: 601_258 };

  /// Mixes the character of a code point in with one xorshift128+ round (`Unsafe.java:131-141`).
  #[must_use]
  pub const fn with(self, code_point: u32) -> Self {
    let mixed = self.s0 ^ Self::us_ascii(code_point) as u64;
    let mixed = mixed ^ (mixed << 23);
    Self { s0: self.s1, s1: mixed ^ (mixed >> 17) ^ self.s1 ^ (self.s1 >> 26) }
  }

  /// The hash of the characters so far (`Unsafe.java:144`).
  #[must_use]
  pub const fn value(self) -> i32 {
    self.s0.wrapping_add(self.s1) as i32
  }

  /// The byte of a character in US-ASCII, where `?` stands for every other one (`Unsafe.java:130`).
  const fn us_ascii(code_point: u32) -> u8 {
    if code_point < 0x80 {
      code_point as u8
    } else {
      b'?'
    }
  }
}
