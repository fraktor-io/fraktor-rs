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

//! The command to send a datagram to the peer.

use crate::kernel::{bytes::byte_string::ByteString, io::udp::protocol::SendAck, message::Message};

/// Asks a connection to send a datagram to its peer.
///
/// Mirrors `UdpConnected.Send`. A connection sends one datagram after the other. One that comes while another
/// waits is refused with [`CommandFailed`](super::UdpConnectedEvent::CommandFailed).
#[derive(Clone, Debug)]
pub struct Send {
  payload: ByteString,
  ack: SendAck,
}

impl Send {
  /// Sends `payload` without an acknowledgement. An empty payload is not sent.
  #[must_use]
  pub const fn new(payload: ByteString) -> Self {
    Self { payload, ack: SendAck::NoAck(None) }
  }

  /// Sets what the sender hears when the datagram is sent.
  #[must_use]
  pub fn with_ack(mut self, ack: Message) -> Self {
    self.ack = SendAck::Ack(ack);
    self
  }

  /// Sets a token that tells this datagram from others when it is refused. The sender hears nothing when it
  /// is sent.
  #[must_use]
  pub fn with_token(mut self, token: Message) -> Self {
    self.ack = SendAck::NoAck(Some(token));
    self
  }

  /// The bytes.
  #[must_use]
  pub const fn payload(&self) -> &ByteString {
    &self.payload
  }

  /// What the sender hears when the datagram is sent.
  #[must_use]
  pub const fn ack(&self) -> &SendAck {
    &self.ack
  }
}
