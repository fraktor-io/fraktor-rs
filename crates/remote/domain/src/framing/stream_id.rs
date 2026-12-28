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

//! The stream an inbound TCP connection carries (`ArteryTransport.scala:1035-1037`).

/// One of the three Artery streams; a connection carries one stream for its lifetime.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StreamId {
  /// `ControlStreamId = 1`: handshakes, system messages, and compression advertisements.
  Control,
  /// `OrdinaryStreamId = 2`: ordinary messages.
  Ordinary,
  /// `LargeStreamId = 3`: messages on the large-message destinations.
  Large,
}

impl StreamId {
  /// Reads the stream byte of the connection header; the inbound partition rejects every other
  /// value (`ArteryTcpTransport.scala:337-344`).
  #[must_use]
  pub const fn from_byte(byte: u8) -> Option<Self> {
    match byte {
      | 1 => Some(Self::Control),
      | 2 => Some(Self::Ordinary),
      | 3 => Some(Self::Large),
      | _ => None,
    }
  }

  /// The byte written after the magic (`TcpFraming.scala:58-59`).
  #[must_use]
  pub const fn to_byte(self) -> u8 {
    match self {
      | Self::Control => 1,
      | Self::Ordinary => 2,
      | Self::Large => 3,
    }
  }
}
