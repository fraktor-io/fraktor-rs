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

//! The command to open a socket with one peer.

use alloc::vec::Vec;
use core::net::SocketAddr;

use fraktor_actor_port::io::udp::UdpSocketOption;

use crate::kernel::{actor::actor_ref::ActorRef, io::udp::protocol::UdpEndpoint};

/// Asks the manager for a socket with one peer.
///
/// Mirrors `UdpConnected.Connect`. The commander gets [`Connected`](super::UdpConnectedEvent::Connected) from
/// the connection, or [`CommandFailed`](super::UdpConnectedEvent::CommandFailed). The handler gets
/// [`Received`](super::UdpConnectedEvent::Received) for each datagram.
///
/// A connect to a [name](UdpEndpoint::Named) always fails, as in Pekko: `UdpConnection` looks the name up, and
/// then connects to the address without the answer.
#[derive(Clone, Debug)]
pub struct Connect {
  handler: ActorRef,
  remote: UdpEndpoint,
  local: Option<SocketAddr>,
  options: Vec<UdpSocketOption>,
}

impl Connect {
  /// Connects to `remote` for `handler`, from an address that the host chooses.
  #[must_use]
  pub fn new(handler: ActorRef, remote: impl Into<UdpEndpoint>) -> Self {
    Self { handler, remote: remote.into(), local: None, options: Vec::new() }
  }

  /// Sets the address to bind to before the connect.
  #[must_use]
  pub const fn with_local(mut self, local: SocketAddr) -> Self {
    self.local = Some(local);
    self
  }

  /// Sets the options of the socket, which are applied in their order.
  #[must_use]
  pub fn with_options(mut self, options: Vec<UdpSocketOption>) -> Self {
    self.options = options;
    self
  }

  /// Who gets the datagrams. The connection ends with it.
  #[must_use]
  pub const fn handler(&self) -> &ActorRef {
    &self.handler
  }

  /// The peer.
  #[must_use]
  pub const fn remote(&self) -> &UdpEndpoint {
    &self.remote
  }

  /// The address to bind to before the connect.
  #[must_use]
  pub const fn local(&self) -> Option<SocketAddr> {
    self.local
  }

  /// The options of the socket.
  #[must_use]
  pub fn options(&self) -> &[UdpSocketOption] {
    &self.options
  }
}
