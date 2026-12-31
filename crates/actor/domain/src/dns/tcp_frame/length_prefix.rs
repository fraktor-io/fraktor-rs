// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2018-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! The length that stands before a DNS message on a TCP connection.

#[cfg(test)]
#[path = "length_prefix_test.rs"]
mod tests;

/// The two bytes that hold the length of the message after them, the larger one first.
///
/// Mirrors `TcpDnsClient.encodeLength` and `TcpDnsClient.decodeLength`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct LengthPrefix {
  high: u8,
  low: u8,
}

impl LengthPrefix {
  /// The number of bytes of a prefix.
  pub const SIZE: usize = 2;

  /// The prefix that these two bytes are.
  #[must_use]
  pub const fn new(high: u8, low: u8) -> Self {
    Self { high, low }
  }

  /// The prefix of a message with `length` bytes. As in the original, a length that needs more than 16 bits
  /// loses the upper ones.
  #[must_use]
  pub const fn of_length(length: usize) -> Self {
    Self { high: ((length / 256) % 256) as u8, low: (length % 256) as u8 }
  }

  /// The two bytes in the order of the wire.
  #[must_use]
  pub const fn bytes(self) -> [u8; 2] {
    [self.high, self.low]
  }

  /// The number of bytes that the message has.
  #[must_use]
  pub const fn length(self) -> usize {
    (self.high as usize) * 256 + (self.low as usize)
  }
}
