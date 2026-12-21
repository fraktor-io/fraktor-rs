// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2016-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! `SystemMessageDelivery.SystemMessageEnvelope` (`ArteryControlFormats.proto:60-66`).

use fraktor_actor_kernel::kernel::message::Message;

use crate::kernel::control::UniqueAddress;

/// Wire envelope carrying a serialized system message with its sequence number (`manifest = "j"`).
#[derive(Debug)]
pub struct SystemMessageDeliveryEnvelope {
  message: Message,
  seq_no: u64,
  ack_reply_to: UniqueAddress,
}

impl SystemMessageDeliveryEnvelope {
  /// Creates a system-message delivery envelope.
  #[must_use]
  pub const fn new(message: Message, seq_no: u64, ack_reply_to: UniqueAddress) -> Self {
    Self { message, seq_no, ack_reply_to }
  }

  /// The enclosed message.
  #[must_use]
  pub const fn message(&self) -> &Message {
    &self.message
  }

  /// The sequence number assigned to this system message.
  #[must_use]
  pub const fn seq_no(&self) -> u64 {
    self.seq_no
  }

  /// The sender address that should receive acknowledgements.
  #[must_use]
  pub const fn ack_reply_to(&self) -> &UniqueAddress {
    &self.ack_reply_to
  }
}
