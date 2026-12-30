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

//! The command to connect to a peer.

use core::net::SocketAddr;
use core::time::Duration;

use fraktor_actor_port::io::options::SocketOptions;

/// Asks the manager to connect to a peer.
///
/// Mirrors `Tcp.Connect` for an address that is resolved. The commander gets
/// [`Connected`](super::TcpEvent::Connected) from the connection, or
/// [`CommandFailed`](super::TcpEvent::CommandFailed).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Connect {
  remote: SocketAddr,
  local: Option<SocketAddr>,
  options: SocketOptions,
  timeout: Option<Duration>,
}

impl Connect {
  /// Connects to `remote`.
  #[must_use]
  pub fn new(remote: SocketAddr) -> Self {
    Self { remote, local: None, options: SocketOptions::default(), timeout: None }
  }

  /// Sets the address to connect from. Without one, the host chooses.
  #[must_use]
  pub const fn with_local(mut self, local: SocketAddr) -> Self {
    self.local = Some(local);
    self
  }

  /// Sets the options of the socket.
  #[must_use]
  pub fn with_options(mut self, options: SocketOptions) -> Self {
    self.options = options;
    self
  }

  /// Sets how long the attempt may take. Without a limit, only the host ends it.
  #[must_use]
  pub const fn with_timeout(mut self, timeout: Duration) -> Self {
    self.timeout = Some(timeout);
    self
  }

  /// The address of the peer.
  #[must_use]
  pub const fn remote(&self) -> SocketAddr {
    self.remote
  }

  /// The address to connect from.
  #[must_use]
  pub const fn local(&self) -> Option<SocketAddr> {
    self.local
  }

  /// The options of the socket.
  #[must_use]
  pub const fn options(&self) -> &SocketOptions {
    &self.options
  }

  /// How long the attempt may take.
  #[must_use]
  pub const fn timeout(&self) -> Option<Duration> {
    self.timeout
  }
}
