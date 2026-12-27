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

//! A decoded inbound message.

use crate::kernel::{compression::CompressionMessage, quarantine::Quarantined, system_message::SystemDeliveryMessage};

/// A message that passes the checks of its origin (`Handshake.scala:242-335`,
/// `InboundQuarantineCheck.scala:43-76`): every message except those of the handshake.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum InboundMessage<M> {
  /// A message of the user, or one that its serializer decodes.
  User(M),
  /// The peer quarantined the system that the message names.
  Quarantined(Quarantined),
  /// A compression table or its acknowledgement.
  Compression(CompressionMessage),
  /// A system message with its sequence number, or the reply to one.
  System(SystemDeliveryMessage<M>),
}
