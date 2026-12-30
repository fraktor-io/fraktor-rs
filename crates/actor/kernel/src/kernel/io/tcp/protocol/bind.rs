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

//! The command to listen for connections.

use core::net::SocketAddr;

use fraktor_actor_port::io::options::SocketOptions;

use crate::kernel::actor::actor_ref::ActorRef;

/// Asks the manager to listen for connections.
///
/// Mirrors `Tcp.Bind`. The commander gets [`Bound`](super::TcpEvent::Bound) from the listener, or
/// [`CommandFailed`](super::TcpEvent::CommandFailed). The handler gets
/// [`Connected`](super::TcpEvent::Connected) from each new connection.
#[derive(Clone, Debug)]
pub struct Bind {
  handler: ActorRef,
  local: SocketAddr,
  backlog: i32,
  options: SocketOptions,
  pull_mode: bool,
}

impl Bind {
  /// Listens at `local` for connections that `handler` hears of. The host chooses a port for the port 0.
  #[must_use]
  pub fn new(handler: ActorRef, local: SocketAddr) -> Self {
    Self { handler, local, backlog: 100, options: SocketOptions::default(), pull_mode: false }
  }

  /// Sets how many connections may wait to be accepted. The default is 100.
  #[must_use]
  pub const fn with_backlog(mut self, backlog: i32) -> Self {
    self.backlog = backlog;
    self
  }

  /// Sets the options of the listening socket and of each connection.
  #[must_use]
  pub fn with_options(mut self, options: SocketOptions) -> Self {
    self.options = options;
    self
  }

  /// Sets whether the listener accepts only what [`ResumeAccepting`](super::TcpCommand::ResumeAccepting) asks
  /// for, and each connection reads only after [`ResumeReading`](super::TcpCommand::ResumeReading). The default
  /// is `false`.
  #[must_use]
  pub const fn with_pull_mode(mut self, enabled: bool) -> Self {
    self.pull_mode = enabled;
    self
  }

  /// Who hears of each new connection. The listener ends with it.
  #[must_use]
  pub const fn handler(&self) -> &ActorRef {
    &self.handler
  }

  /// The address to listen at.
  #[must_use]
  pub const fn local(&self) -> SocketAddr {
    self.local
  }

  /// How many connections may wait to be accepted.
  #[must_use]
  pub const fn backlog(&self) -> i32 {
    self.backlog
  }

  /// The options of the listening socket and of each connection.
  #[must_use]
  pub const fn options(&self) -> &SocketOptions {
    &self.options
  }

  /// Whether the listener and its connections wait until somebody asks for more.
  #[must_use]
  pub const fn pull_mode(&self) -> bool {
    self.pull_mode
  }
}
