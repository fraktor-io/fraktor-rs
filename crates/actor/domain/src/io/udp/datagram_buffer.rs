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

//! The size of a buffer for datagrams.

#[cfg(test)]
#[path = "datagram_buffer_test.rs"]
mod tests;

/// The size of a buffer for datagrams in bytes, which is below 2 GiB and may be 0.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct DatagramBuffer(u32);

impl DatagramBuffer {
  /// Takes `bytes` as a size, or returns `None` when it is not below `i32::MAX`.
  ///
  /// Mirrors `getIntBytes` of `Udp.UdpSettings`.
  #[must_use]
  pub const fn new(bytes: u64) -> Option<Self> {
    if bytes < i32::MAX as u64 {
      Some(Self(bytes as u32))
    } else {
      None
    }
  }

  /// The size in bytes.
  #[must_use]
  pub const fn bytes(self) -> u32 {
    self.0
  }

  /// How many of the first bytes of a datagram of `datagram` bytes pass through the buffer.
  ///
  /// Holds for both directions. The rest of the datagram is lost, as after `ByteString.copyToBuffer`
  /// and `DatagramChannel.receive`.
  #[must_use]
  pub const fn carried(self, datagram: usize) -> usize {
    let room = self.0 as usize;
    if datagram < room {
      datagram
    } else {
      room
    }
  }
}
