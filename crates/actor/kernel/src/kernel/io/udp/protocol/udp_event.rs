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

//! What the manager, a listener or a simple sender tells.

use core::net::SocketAddr;

use super::CommandFailed;
use crate::kernel::bytes::byte_string::ByteString;

/// What the manager, a listener or a simple sender tells. Mirrors `Udp.Event`.
#[derive(Clone, Debug)]
pub enum UdpEvent {
  /// The sender receives at this address.
  Bound(SocketAddr),
  /// The sender is ready to send datagrams.
  SimpleSenderReady,
  /// The sender does not receive any more, and its socket is closed.
  Unbound,
  /// A datagram came.
  Received {
    /// Its bytes. What did not fit into the buffer is lost.
    data: ByteString,
    /// Who sent it.
    sender: SocketAddr,
  },
  /// A command failed.
  CommandFailed(CommandFailed),
}
