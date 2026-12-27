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

//! What an instrument is called for (`Codecs.scala:153-162,675-692`).

use fraktor_remote_kernel_domain::system_message::ReplyKind;

use crate::kernel::{
  compression::{CompressionMessage, TableKind},
  handshake::HandshakeMessage,
  quarantine::Quarantined,
  system_message::SystemDeliveryMessage,
};

/// A message of any stream. An instrument that treats all of them alike ignores the variant.
#[derive(Debug, PartialEq, Eq)]
pub enum RemoteMessage<'a, M> {
  /// A message of the user, on the ordinary or the large stream.
  User(&'a M),
  /// `HandshakeReq` or `HandshakeRsp`.
  Handshake(&'a HandshakeMessage),
  /// `Quarantined`.
  Quarantined(&'a Quarantined),
  /// A compression table or its acknowledgement.
  Compression(&'a CompressionMessage),
  /// A system message with its sequence number, or its `Ack` or `Nack`.
  System(&'a SystemDeliveryMessage<M>),
}

impl<M> RemoteMessage<'_, M> {
  /// The name of the class of the message (`clazz.getName`, `RemoteInstrument.scala:136-148`). The messages
  /// of Artery itself have their Pekko names, and `user` names those of the user.
  pub(super) fn class_name(&self, user: fn(&M) -> &'static str) -> &'static str {
    match self {
      | Self::User(message) => user(message),
      | Self::Handshake(HandshakeMessage::Request(_)) => {
        "org.apache.pekko.remote.artery.OutboundHandshake$HandshakeReq"
      },
      | Self::Handshake(HandshakeMessage::Response(_)) => {
        "org.apache.pekko.remote.artery.OutboundHandshake$HandshakeRsp"
      },
      | Self::Quarantined(_) => "org.apache.pekko.remote.artery.Quarantined",
      | Self::Compression(CompressionMessage::Advertisement { kind: TableKind::ActorRef, .. }) => {
        "org.apache.pekko.remote.artery.compress.CompressionProtocol$ActorRefCompressionAdvertisement"
      },
      | Self::Compression(CompressionMessage::Ack { kind: TableKind::ActorRef, .. }) => {
        "org.apache.pekko.remote.artery.compress.CompressionProtocol$ActorRefCompressionAdvertisementAck"
      },
      | Self::Compression(CompressionMessage::Advertisement { kind: TableKind::Manifest, .. }) => {
        "org.apache.pekko.remote.artery.compress.CompressionProtocol$ClassManifestCompressionAdvertisement"
      },
      | Self::Compression(CompressionMessage::Ack { kind: TableKind::Manifest, .. }) => {
        "org.apache.pekko.remote.artery.compress.CompressionProtocol$ClassManifestCompressionAdvertisementAck"
      },
      | Self::System(SystemDeliveryMessage::Envelope { .. }) => {
        "org.apache.pekko.remote.artery.SystemMessageDelivery$SystemMessageEnvelope"
      },
      | Self::System(SystemDeliveryMessage::Reply { kind: ReplyKind::Ack, .. }) => {
        "org.apache.pekko.remote.artery.SystemMessageDelivery$Ack"
      },
      | Self::System(SystemDeliveryMessage::Reply { kind: ReplyKind::Nack, .. }) => {
        "org.apache.pekko.remote.artery.SystemMessageDelivery$Nack"
      },
    }
  }
}
