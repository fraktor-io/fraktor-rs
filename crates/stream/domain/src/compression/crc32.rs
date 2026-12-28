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

//! The CRC-32 checksum of gzip members (`java.util.zip.CRC32`, RFC 1952 §8, `io_inflate.qnt`
//! `crc32Update`).

const POLYNOMIAL: u32 = 0xEDB8_8320;
const INITIAL_REGISTER: u32 = 0xFFFF_FFFF;

/// A running CRC-32: updating with two chunks equals updating with their concatenation.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Crc32 {
  register: u32,
}

impl Crc32 {
  /// The checksum of no bytes (`new CRC32`, `reset`).
  #[must_use]
  pub const fn new() -> Self {
    Self { register: INITIAL_REGISTER }
  }

  /// Shifts one bit of the register through the polynomial.
  #[must_use]
  pub const fn bit_step(register: u32) -> u32 {
    if register & 1 == 1 {
      (register >> 1) ^ POLYNOMIAL
    } else {
      register >> 1
    }
  }

  /// Feeds one byte into the register.
  #[must_use]
  pub const fn byte_step(register: u32, byte: u8) -> u32 {
    let mut value = register ^ (byte as u32);
    let mut bit = 0;
    while bit < 8 {
      value = Self::bit_step(value);
      bit += 1;
    }
    value
  }

  /// The checksum after also reading `bytes` (`update`).
  #[must_use]
  pub fn update(self, bytes: &[u8]) -> Self {
    let mut register = self.register;
    let mut index = 0;
    while index < bytes.len() {
      register = Self::byte_step(register, bytes[index]);
      index += 1;
    }
    Self { register }
  }

  /// The checksum value (`getValue`).
  #[must_use]
  pub const fn value(self) -> u32 {
    !self.register
  }
}

impl Default for Crc32 {
  fn default() -> Self {
    Self::new()
  }
}
