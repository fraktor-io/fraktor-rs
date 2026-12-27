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

use crate::kernel::{
  compression::CompressionMessage, handshake::HandshakeMessage, quarantine::Quarantined,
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
