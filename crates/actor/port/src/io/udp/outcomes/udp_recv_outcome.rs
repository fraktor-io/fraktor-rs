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

//! How a read of a datagram ends.

use core::net::SocketAddr;

/// How a read of a datagram ends.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum UdpRecvOutcome {
  /// A datagram, which may be empty.
  Received {
    /// How many bytes are in the buffer. What did not fit is lost, and nothing tells of it.
    len: usize,
    /// Who sent it.
    peer: SocketAddr,
  },
  /// Nothing is there now.
  WouldBlock,
  /// The peer of a connected socket has no socket at its port. The socket stays usable. Mirrors
  /// `PortUnreachableException`.
  PeerUnreachable,
}
