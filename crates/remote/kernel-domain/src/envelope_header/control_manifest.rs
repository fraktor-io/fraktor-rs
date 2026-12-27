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

//! The control messages of `ArteryMessageSerializer` that carry a `UniqueAddress`
//! (`ArteryMessageSerializer.scala:34-51`, `ArteryControlFormats.proto:18-60`).

use super::KeySet;

/// A control-message manifest whose Protobuf layout the decoder checks.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ControlManifest {
  /// `"a"`: `Quarantined { from: UniqueAddress = 1, to: UniqueAddress = 2 }`.
  Quarantined,
  /// `"d"`: `HandshakeReq { from: UniqueAddress = 1, to: Address = 2 }`.
  HandshakeReq,
  /// `"e"`: `HandshakeRsp` as `MessageWithAddress { address: UniqueAddress = 1 }`.
  HandshakeRsp,
  /// `"f"`: `ActorRefCompressionAdvertisement`.
  ActorRefAdvertisement,
  /// `"g"`: `ActorRefCompressionAdvertisementAck`.
  ActorRefAdvertisementAck,
  /// `"h"`: `ClassManifestCompressionAdvertisement`.
  ManifestAdvertisement,
  /// `"i"`: `ClassManifestCompressionAdvertisementAck`.
  ManifestAdvertisementAck,
  /// `"j"`: `SystemMessageEnvelope { message = 1, serializerId = 2, messageManifest = 3, seqNo = 4,
  /// ackReplyTo: UniqueAddress = 5 }`.
  SystemMessageEnvelope,
  /// `"k"`: `SystemMessageDelivery.Ack` as `SystemMessageDeliveryAck { seqNo = 1, from: UniqueAddress = 2 }`.
  SystemMessageDeliveryAck,
  /// `"l"`: `SystemMessageDelivery.Nack`, with the fields of the `Ack`.
  SystemMessageDeliveryNack,
}

impl ControlManifest {
  /// The identifier of `ArteryMessageSerializer`.
  pub const ARTERY_SERIALIZER: u32 = 17;

  /// The manifest of a one-byte manifest string.
  #[must_use]
  pub const fn from_byte(byte: u8) -> Option<Self> {
    match byte {
      | b'a' => Some(Self::Quarantined),
      | b'd' => Some(Self::HandshakeReq),
      | b'e' => Some(Self::HandshakeRsp),
      | b'f' => Some(Self::ActorRefAdvertisement),
      | b'g' => Some(Self::ActorRefAdvertisementAck),
      | b'h' => Some(Self::ManifestAdvertisement),
      | b'i' => Some(Self::ManifestAdvertisementAck),
      | b'j' => Some(Self::SystemMessageEnvelope),
      | b'k' => Some(Self::SystemMessageDeliveryAck),
      | b'l' => Some(Self::SystemMessageDeliveryNack),
      | _ => None,
    }
  }

  /// The manifest byte.
  #[must_use]
  pub const fn to_byte(self) -> u8 {
    match self {
      | Self::Quarantined => b'a',
      | Self::HandshakeReq => b'd',
      | Self::HandshakeRsp => b'e',
      | Self::ActorRefAdvertisement => b'f',
      | Self::ActorRefAdvertisementAck => b'g',
      | Self::ManifestAdvertisement => b'h',
      | Self::ManifestAdvertisementAck => b'i',
      | Self::SystemMessageEnvelope => b'j',
      | Self::SystemMessageDeliveryAck => b'k',
      | Self::SystemMessageDeliveryNack => b'l',
    }
  }

  /// The `required` keys of the outer message.
  #[must_use]
  pub const fn required_outer(self) -> KeySet {
    match self {
      | Self::Quarantined | Self::HandshakeReq => KeySet::from_bits((1 << 10) | (1 << 18)),
      | Self::HandshakeRsp => KeySet::from_bits(1 << 10),
      | Self::ActorRefAdvertisement | Self::ManifestAdvertisement => {
        KeySet::from_bits((1 << 10) | (1 << 16) | (1 << 24))
      },
      | Self::ActorRefAdvertisementAck | Self::ManifestAdvertisementAck => KeySet::from_bits((1 << 10) | (1 << 16)),
      | Self::SystemMessageEnvelope => KeySet::from_bits((1 << 10) | (1 << 16) | (1 << 32) | (1 << 42)),
      | Self::SystemMessageDeliveryAck | Self::SystemMessageDeliveryNack => KeySet::from_bits((1 << 8) | (1 << 18)),
    }
  }

  /// The field of the outer message with the `UniqueAddress` of the sending system.
  #[must_use]
  pub const fn sender_field(self) -> u32 {
    match self {
      | Self::SystemMessageEnvelope => 5,
      | Self::SystemMessageDeliveryAck | Self::SystemMessageDeliveryNack => 2,
      | Self::Quarantined
      | Self::HandshakeReq
      | Self::HandshakeRsp
      | Self::ActorRefAdvertisement
      | Self::ActorRefAdvertisementAck
      | Self::ManifestAdvertisement
      | Self::ManifestAdvertisementAck => 1,
    }
  }

  /// Whether field 2 of the outer message is an `Address` to check (`HandshakeReq.to`).
  #[must_use]
  pub const fn has_destination(self) -> bool {
    matches!(self, Self::HandshakeReq)
  }

  /// Whether field 2 of the outer message is a `UniqueAddress` to check (`Quarantined.to`).
  #[must_use]
  pub const fn has_unique_destination(self) -> bool {
    matches!(self, Self::Quarantined)
  }
}
