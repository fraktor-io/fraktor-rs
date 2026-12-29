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

//! The CRC-32 of gzip members (RFC 1952 section 8).

#[cfg(test)]
#[path = "crc32_test.rs"]
mod tests;

const POLYNOMIAL: u32 = 0xEDB8_8320;
const INITIAL_REGISTER: u32 = 0xFFFF_FFFF;

/// A running CRC-32. Two chunks give the checksum of their concatenation.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Crc32 {
  register: u32,
}

impl Crc32 {
  /// The checksum of no bytes.
  pub const EMPTY: Self = Self { register: INITIAL_REGISTER };

  /// The checksum after also reading `bytes`.
  #[must_use]
  pub const fn update(self, bytes: &[u8]) -> Self {
    self.update_prefix(bytes, bytes.len())
  }

  /// The checksum after also reading the first `end` of `bytes`, or all of them if there are fewer.
  pub(super) const fn update_prefix(self, bytes: &[u8], end: usize) -> Self {
    let mut register = self.register;
    let mut index = 0;
    while index < bytes.len() && index < end {
      register = Self::byte_step(register, bytes[index]);
      index += 1;
    }
    Self { register }
  }

  /// The value that a gzip trailer stores.
  #[must_use]
  pub const fn value(self) -> u32 {
    !self.register
  }

  const fn byte_step(register: u32, byte: u8) -> u32 {
    let mut value = register ^ (byte as u32);
    let mut bit = 0;
    while bit < 8 {
      value = Self::bit_step(value);
      bit += 1;
    }
    value
  }

  const fn bit_step(register: u32) -> u32 {
    if register & 1 == 1 {
      (register >> 1) ^ POLYNOMIAL
    } else {
      register >> 1
    }
  }
}
