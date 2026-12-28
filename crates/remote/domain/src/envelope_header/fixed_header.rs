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

//! The 28 fixed bytes at the start of every envelope (`EnvelopeBufferPool.scala:102-116,425-449,463-475`).

use super::{EnvelopeHeaderError, LeWord};

/// The fixed part of an Artery envelope header.
///
/// The sender, recipient, and manifest tags hold either a compression-table index with the
/// tag-type bits set or the offset of a literal in the literal section ([`super::HeaderTag`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct FixedHeader {
  /// The protocol version (`VersionOffset = 0`).
  pub version: u8,
  /// The flags; bit 0 marks a metadata container (`FlagsOffset = 1`).
  pub flags: u8,
  /// The ActorRef compression table version of the sender (`ActorRefCompressionTableVersionOffset = 2`).
  pub actor_ref_table_version: u8,
  /// The class-manifest compression table version (`ClassManifestCompressionTableVersionOffset = 3`).
  pub manifest_table_version: u8,
  /// The UID of the sending system (`UidOffset = 4`, a `Long`).
  pub origin_uid: u64,
  /// The raw bits of the serializer `Int` (`SerializerOffset = 12`).
  pub serializer: u32,
  /// The sender tag (`SenderActorRefTagOffset = 16`).
  pub sender_tag: u32,
  /// The recipient tag (`RecipientActorRefTagOffset = 20`).
  pub recipient_tag: u32,
  /// The class-manifest tag (`ClassManifestTagOffset = 24`).
  pub manifest_tag: u32,
}

impl FixedHeader {
  /// The width of the fixed header; the metadata container or the literals start here
  /// (`MetadataContainerAndLiteralSectionOffset = 28`).
  pub const WIDTH: usize = 28;
  /// `ArteryTransport.HighestVersion`.
  pub const HIGHEST_VERSION: u8 = 0;
  /// `MetadataPresentFlag`.
  pub const METADATA_PRESENT_FLAG: u8 = 1;

  /// The 28 bytes `writeHeader` puts at the start of the buffer.
  #[must_use]
  pub fn encode(&self) -> [u8; 28] {
    let uid_low = LeWord::encode(self.origin_uid as u32);
    let uid_high = LeWord::encode((self.origin_uid / 4_294_967_296) as u32);
    let serializer = LeWord::encode(self.serializer);
    let sender = LeWord::encode(self.sender_tag);
    let recipient = LeWord::encode(self.recipient_tag);
    let manifest = LeWord::encode(self.manifest_tag);
    [
      self.version,
      self.flags,
      self.actor_ref_table_version,
      self.manifest_table_version,
      uid_low[0],
      uid_low[1],
      uid_low[2],
      uid_low[3],
      uid_high[0],
      uid_high[1],
      uid_high[2],
      uid_high[3],
      serializer[0],
      serializer[1],
      serializer[2],
      serializer[3],
      sender[0],
      sender[1],
      sender[2],
      sender[3],
      recipient[0],
      recipient[1],
      recipient[2],
      recipient[3],
      manifest[0],
      manifest[1],
      manifest[2],
      manifest[3],
    ]
  }

  /// Reads the fixed header as `parseHeader` does; the version byte is a signed `Byte`, so only
  /// `1..=127` is above the highest known version.
  ///
  /// # Errors
  ///
  /// [`EnvelopeHeaderError::TooShort`] for fewer than 28 bytes and
  /// [`EnvelopeHeaderError::UnsupportedVersion`] for a newer protocol version.
  pub fn decode(bytes: &[u8]) -> Result<Self, EnvelopeHeaderError> {
    if bytes.len() < Self::WIDTH {
      return Err(EnvelopeHeaderError::TooShort);
    }
    let version = bytes[0];
    if Self::HIGHEST_VERSION < version && version < 128 {
      return Err(EnvelopeHeaderError::UnsupportedVersion);
    }
    let uid_low = Self::read_word(bytes, 4);
    let uid_high = Self::read_word(bytes, 8);
    Ok(Self {
      version,
      flags: bytes[1],
      actor_ref_table_version: bytes[2],
      manifest_table_version: bytes[3],
      origin_uid: uid_low as u64 + uid_high as u64 * 4_294_967_296,
      serializer: Self::read_word(bytes, 12),
      sender_tag: Self::read_word(bytes, 16),
      recipient_tag: Self::read_word(bytes, 20),
      manifest_tag: Self::read_word(bytes, 24),
    })
  }

  /// The little-endian word at `offset`; the caller checked that four bytes follow it.
  fn read_word(bytes: &[u8], offset: usize) -> u32 {
    LeWord::decode([bytes[offset], bytes[offset + 1], bytes[offset + 2], bytes[offset + 3]])
  }

  /// Whether a metadata container precedes the literals (`MetadataPresentFlag`).
  #[must_use]
  pub const fn has_metadata(&self) -> bool {
    self.flags % 2 == 1
  }
}
