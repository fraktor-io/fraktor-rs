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

//! The 4-byte magic that opens every Artery TCP connection (`TcpFraming.scala:36-46,90-101`).

use super::StreamId;

/// The first four bytes of an Artery TCP connection, held as one little-endian word so that
/// comparing two magics is a single comparison.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TcpMagic {
  word: u32,
}

impl TcpMagic {
  /// `PEKK`, the magic a Pekko node sends by default (`TcpFraming.scala:41`).
  pub const DEFAULT: Self = Self::new(*b"PEKK");
  /// `AKKA`, the legacy magic accepted from Akka and Pekko 1.x nodes (`TcpFraming.scala:47`).
  pub const LEGACY: Self = Self::new(*b"AKKA");
  /// The number of magic bytes on the wire.
  pub const LENGTH: usize = 4;

  /// Wraps the first four UTF-8 bytes of a `tcp-magic` setting (`ArterySettings.scala:126-142`).
  #[must_use]
  pub const fn new(bytes: [u8; 4]) -> Self {
    Self { word: bytes[0] as u32 + bytes[1] as u32 * 256 + bytes[2] as u32 * 65_536 + bytes[3] as u32 * 16_777_216 }
  }

  /// The magic of one `tcp-magic` setting given as its UTF-8 bytes: the first four bytes, or
  /// `None` when the setting produces fewer than four (`ArterySettings.scala:127-132,136-142`).
  #[must_use]
  pub const fn from_setting(bytes: &[u8]) -> Option<Self> {
    if bytes.len() < Self::LENGTH {
      return None;
    }
    Some(Self::new([bytes[0], bytes[1], bytes[2], bytes[3]]))
  }

  /// Whether `values[index]` is the first occurrence of its magic in `values`, so that keeping
  /// exactly these entries in index order drops duplicates after truncation and keeps the first
  /// (`.distinct`, `ArterySettings.scala:142`). An `index` past the end is never kept.
  #[must_use]
  pub fn is_first_occurrence(values: &[TcpMagic], index: usize) -> bool {
    if index >= values.len() {
      return false;
    }
    let word = values[index].word;
    let mut earlier = 0;
    while earlier < index {
      if values[earlier].word == word {
        return false;
      }
      earlier += 1;
    }
    true
  }

  /// The bytes as they appear on the wire.
  #[must_use]
  pub const fn bytes(self) -> [u8; 4] {
    let word = self.word;
    [word as u8, (word / 256) as u8, (word / 65_536) as u8, (word / 16_777_216) as u8]
  }

  /// The connection header: the magic and the stream byte (`encodeConnectionHeader`,
  /// `TcpFraming.scala:58-59`).
  #[must_use]
  pub const fn connection_header(self, stream: StreamId) -> [u8; 5] {
    let bytes = self.bytes();
    [bytes[0], bytes[1], bytes[2], bytes[3], stream.to_byte()]
  }

  /// Whether `accepted` holds this magic (`acceptedMagic.contains(receivedMagic)`, `TcpFraming.scala:93`).
  #[must_use]
  pub fn is_accepted_by(self, accepted: &[TcpMagic]) -> bool {
    let mut index = 0;
    while index < accepted.len() {
      if accepted[index].word == self.word {
        return true;
      }
      index += 1;
    }
    false
  }
}
