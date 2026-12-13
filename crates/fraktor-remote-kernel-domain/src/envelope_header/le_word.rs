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

//! Little-endian 32-bit words of the envelope buffer (`ByteOrder.LITTLE_ENDIAN`).

/// Encodes and decodes the little-endian `Int` fields of the header.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct LeWord;

impl LeWord {
  /// The four bytes of `value`, least significant first.
  #[must_use]
  pub fn encode(value: u32) -> [u8; 4] {
    [value as u8, (value / 256) as u8, (value / 65_536) as u8, (value / 16_777_216) as u8]
  }

  /// The word whose least significant byte is `bytes[0]`.
  #[must_use]
  pub fn decode(bytes: [u8; 4]) -> u32 {
    bytes[0] as u32 + bytes[1] as u32 * 256 + bytes[2] as u32 * 65_536 + bytes[3] as u32 * 16_777_216
  }
}
