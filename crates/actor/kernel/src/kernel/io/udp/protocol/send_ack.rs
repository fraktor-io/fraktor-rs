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

//! What a sender hears when its datagram is sent.

use crate::kernel::message::Message;

/// What a sender hears when its datagram is sent, which is when the operating system has it.
///
/// Mirrors the `ack` of `Udp.Send` and of `UdpConnected.Send`.
#[derive(Clone, Debug)]
pub enum SendAck {
  /// The sender gets this message.
  Ack(Message),
  /// The sender gets nothing. Mirrors `NoAck`, whose token tells a refused datagram from others.
  NoAck(Option<Message>),
}

impl SendAck {
  /// The message that the sender gets.
  pub(in super::super::super) const fn wanted(&self) -> Option<&Message> {
    match self {
      | Self::Ack(ack) => Some(ack),
      | Self::NoAck(_) => None,
    }
  }
}
