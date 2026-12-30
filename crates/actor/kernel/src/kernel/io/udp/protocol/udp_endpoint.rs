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

//! Where a datagram goes.

use alloc::string::String;
use core::fmt;
use core::net::SocketAddr;

/// Where a datagram goes. Mirrors a resolved and an unresolved `InetSocketAddress`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum UdpEndpoint {
  /// An address.
  Address(SocketAddr),
  /// A host whose address DNS has to tell.
  Named {
    /// The name of the host.
    host: String,
    /// The port.
    port: u16,
  },
}

impl UdpEndpoint {
  /// The host `host`, whose address DNS has to tell. Mirrors `InetSocketAddress.createUnresolved`.
  #[must_use]
  pub fn named(host: impl Into<String>, port: u16) -> Self {
    Self::Named { host: host.into(), port }
  }
}

impl From<SocketAddr> for UdpEndpoint {
  fn from(address: SocketAddr) -> Self {
    Self::Address(address)
  }
}

impl fmt::Display for UdpEndpoint {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    match self {
      | Self::Address(address) => fmt::Display::fmt(address, formatter),
      | Self::Named { host, port } => write!(formatter, "{host}:{port}"),
    }
  }
}
