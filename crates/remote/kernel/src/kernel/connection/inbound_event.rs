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

//! What an inbound connection tells its caller about a frame.

use super::InboundMessage;
use crate::kernel::{
  envelope::{EnvelopeError, InboundEnvelope},
  handshake::RefusedOrigin,
  quarantine::ThisActorSystemQuarantinedEvent,
  system_message::SystemDeliveryMessage,
};

/// What became of one frame. Frames of the handshake and of an admitted peer's compression tables
/// have no event.
#[derive(Debug)]
pub enum InboundEvent<'a, M> {
  /// A user message of the known peer.
  Delivered {
    /// The envelope of the message, with its sender and recipient.
    envelope: &'a InboundEnvelope,
    /// The decoded message.
    message: M,
  },
  /// A system message of the known peer, or the reply to one, from the control stream. The caller passes
  /// it to its [`SystemMessageAcker`](crate::kernel::system_message::acker::SystemMessageAcker) or its
  /// [`SystemMessageDelivery`](crate::kernel::system_message::delivery::SystemMessageDelivery).
  System {
    /// The envelope of the message, with its sender and recipient.
    envelope: &'a InboundEnvelope,
    /// The decoded message.
    message: SystemDeliveryMessage<M>,
  },
  /// A decoded message whose origin is not admitted. For [`RefusedOrigin::Unknown`], the caller
  /// publishes `Dropped` with the message and the recipient (`Handshake.scala:318-328`,
  /// `ArteryTransport.scala:1009-1011`).
  Refused {
    /// The envelope of the message, with its sender, recipient, and origin UID.
    envelope: &'a InboundEnvelope,
    /// The decoded message.
    message: InboundMessage<M>,
    /// The check that refused the origin.
    origin: RefusedOrigin,
  },
  /// A frame that could not be decoded.
  Dropped(EnvelopeError),
  /// The peer quarantined this system. The caller publishes the event
  /// (`ArteryTransport.scala:591-599`).
  ThisActorSystemQuarantined(ThisActorSystemQuarantinedEvent),
}
