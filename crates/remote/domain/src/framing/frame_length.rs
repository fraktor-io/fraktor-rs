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

//! The 4-byte little-endian frame header (`TcpFraming.scala:61-70,111-125`).

use super::FrameLengthError;

/// A frame length that passed the range check of its connection.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct FrameLength {
  value: u32,
}

impl FrameLength {
  /// The width of the frame header.
  pub const WIDTH: usize = 4;

  /// Reads the signed little-endian `Int` and rejects a negative or oversized length before any
  /// body is buffered; zero is an empty frame.
  ///
  /// # Errors
  ///
  /// [`FrameLengthError::Negative`] when the sign bit is set and [`FrameLengthError::TooLarge`]
  /// when the value exceeds `limit`.
  pub fn decode(bytes: [u8; 4], limit: u32) -> Result<Self, FrameLengthError> {
    if bytes[3] >= 128 {
      return Err(FrameLengthError::Negative);
    }
    let value = bytes[0] as u32 + bytes[1] as u32 * 256 + bytes[2] as u32 * 65_536 + bytes[3] as u32 * 16_777_216;
    if value > limit {
      return Err(FrameLengthError::TooLarge);
    }
    Ok(Self { value })
  }

  /// The header of a frame of `length` bytes (`encodeFrameHeader`); the bits of a negative
  /// `Int` are those of `length` above `i32::MAX`.
  #[must_use]
  pub fn encode_header(length: u32) -> [u8; 4] {
    [length as u8, (length / 256) as u8, (length / 65_536) as u8, (length / 16_777_216) as u8]
  }

  /// The number of body bytes.
  #[must_use]
  pub const fn value(self) -> u32 {
    self.value
  }
}
