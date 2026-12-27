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

//! What a frame decodes to.

use super::InboundMessage;
use crate::kernel::{handshake::HandshakeMessage, instrument::RemoteMessage};

/// A message as the deserializer passes it on, before the handshake stage and the checks of its origin
/// (`ArteryTransport.scala:961-969`).
pub(super) enum DecodedMessage<M> {
  /// A message for the handshake stage.
  Handshake(HandshakeMessage),
  /// A message whose origin is checked.
  Checked(InboundMessage<M>),
}

impl<M> DecodedMessage<M> {
  /// The message as an instrument sees it.
  pub(super) const fn instrumented(&self) -> RemoteMessage<'_, M> {
    match self {
      | Self::Handshake(message) => RemoteMessage::Handshake(message),
      | Self::Checked(InboundMessage::User(message)) => RemoteMessage::User(message),
      | Self::Checked(InboundMessage::Quarantined(notice)) => RemoteMessage::Quarantined(notice),
      | Self::Checked(InboundMessage::Compression(message)) => RemoteMessage::Compression(message),
      | Self::Checked(InboundMessage::System(message)) => RemoteMessage::System(message),
    }
  }
}
