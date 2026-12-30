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

//! The command to send a datagram.

use core::net::SocketAddr;

use super::{SendAck, UdpEndpoint};
use crate::kernel::{bytes::byte_string::ByteString, message::Message};

/// Asks a listener or a simple sender to send a datagram.
///
/// Mirrors `Udp.Send`. A socket sends one datagram after the other. One that comes while another waits is
/// refused with [`CommandFailed`](super::UdpEvent::CommandFailed).
///
/// Only an answer in the DNS cache gives a [name](UdpEndpoint::Named) an address in time. The first datagram
/// to a name fails, and the lookup that it started helps a later one.
#[derive(Clone, Debug)]
pub struct Send {
  payload: ByteString,
  target: UdpEndpoint,
  ack: SendAck,
}

impl Send {
  /// Sends `payload` to `target` without an acknowledgement. An empty payload is not sent.
  #[must_use]
  pub fn new(payload: ByteString, target: impl Into<UdpEndpoint>) -> Self {
    Self { payload, target: target.into(), ack: SendAck::NoAck(None) }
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

  /// The same datagram to `address`.
  pub(in super::super) fn addressed(&self, address: SocketAddr) -> Self {
    Self { payload: self.payload.clone(), target: UdpEndpoint::Address(address), ack: self.ack.clone() }
  }

  /// The bytes.
  #[must_use]
  pub const fn payload(&self) -> &ByteString {
    &self.payload
  }

  /// Where the datagram goes.
  #[must_use]
  pub const fn target(&self) -> &UdpEndpoint {
    &self.target
  }

  /// What the sender hears when the datagram is sent.
  #[must_use]
  pub const fn ack(&self) -> &SendAck {
    &self.ack
  }
}
