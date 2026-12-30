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

//! The command to receive datagrams.

use alloc::vec::Vec;
use core::net::SocketAddr;

use fraktor_actor_port::io::udp::UdpSocketOption;

use crate::kernel::actor::actor_ref::ActorRef;

/// Asks the manager to receive datagrams at an address.
///
/// Mirrors `Udp.Bind`. The commander gets [`Bound`](super::UdpEvent::Bound) from the listener, or
/// [`CommandFailed`](super::UdpEvent::CommandFailed). The handler gets
/// [`Received`](super::UdpEvent::Received) for each datagram.
///
/// As in Pekko, the commander hears nothing when the host cannot make the socket itself.
#[derive(Clone, Debug)]
pub struct Bind {
  handler: ActorRef,
  local: SocketAddr,
  options: Vec<UdpSocketOption>,
}

impl Bind {
  /// Receives at `local` for `handler`. The host chooses a port for the port 0.
  #[must_use]
  pub const fn new(handler: ActorRef, local: SocketAddr) -> Self {
    Self { handler, local, options: Vec::new() }
  }

  /// Sets the options of the socket, which are applied in their order.
  #[must_use]
  pub fn with_options(mut self, options: Vec<UdpSocketOption>) -> Self {
    self.options = options;
    self
  }

  /// Who gets the datagrams. The listener ends with it.
  #[must_use]
  pub const fn handler(&self) -> &ActorRef {
    &self.handler
  }

  /// The address to receive at.
  #[must_use]
  pub const fn local(&self) -> SocketAddr {
    self.local
  }

  /// The options of the socket.
  #[must_use]
  pub fn options(&self) -> &[UdpSocketOption] {
    &self.options
  }
}
