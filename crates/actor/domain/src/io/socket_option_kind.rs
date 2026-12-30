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

//! The Internet and TCP options accepted by a TCP socket.

use super::{InetOptionKind, SocketOptionPhase};

#[cfg(test)]
#[path = "socket_option_kind_test.rs"]
mod tests;

/// A standard option from `Tcp.SO`, including the options it forwards from `Inet.SO`.
#[derive(Clone, Copy)]
pub enum SocketOptionKind {
  /// An option shared by Internet sockets.
  Inet(InetOptionKind),
  /// `SO_KEEPALIVE`.
  KeepAlive,
  /// `SO_OOBINLINE`.
  OobInline,
  /// `TCP_NODELAY`.
  TcpNoDelay,
}

impl SocketOptionKind {
  /// The hook that applies this option to a TCP socket.
  #[must_use]
  pub const fn phase(self) -> SocketOptionPhase {
    match self {
      | Self::Inet(option) => option.phase(),
      | Self::KeepAlive | Self::OobInline | Self::TcpNoDelay => SocketOptionPhase::AfterConnect,
    }
  }

  /// Whether the host applies this option in the requested phase.
  #[must_use]
  pub fn applies_in(self, phase: SocketOptionPhase) -> bool {
    self.phase() == phase
  }
}
