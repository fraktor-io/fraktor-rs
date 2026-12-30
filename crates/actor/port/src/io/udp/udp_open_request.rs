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

//! A request for a UDP socket.

use alloc::vec::Vec;
use core::net::SocketAddr;

use super::UdpSocketOption;

/// A request for a UDP socket. The options are applied in their order.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum UdpOpenRequest {
  /// A socket that receives from everyone. Mirrors the socket part of `Udp.Bind`.
  Bind {
    /// The address to bind to. The host chooses a port for the port 0.
    local: SocketAddr,
    /// The options.
    options: Vec<UdpSocketOption>,
  },
  /// A socket that only sends. The host chooses its port at the first datagram. Mirrors the socket part
  /// of `Udp.SimpleSender`.
  SimpleSender {
    /// The options.
    options: Vec<UdpSocketOption>,
  },
  /// A socket with one peer. Mirrors the socket part of `UdpConnected.Connect`.
  Connect {
    /// The address of the peer.
    remote: SocketAddr,
    /// The address to bind to before the connect. Without one, the host chooses.
    local: Option<SocketAddr>,
    /// The options.
    options: Vec<UdpSocketOption>,
  },
}
