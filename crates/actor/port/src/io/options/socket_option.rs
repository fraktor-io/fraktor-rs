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

//! One option of a TCP socket.

use fraktor_actor_domain::io::SocketOptionKind;

use super::{InetSocketOption, OptionPhase, TcpSocketOption};

/// One option of a TCP socket. Mirrors `org.apache.pekko.io.Inet.SocketOption`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SocketOption {
  /// An option of every Internet socket.
  Inet(InetSocketOption),
  /// An option of TCP.
  Tcp(TcpSocketOption),
}

impl SocketOption {
  /// When the option is applied.
  #[must_use]
  pub const fn phase(self) -> OptionPhase {
    OptionPhase::from_domain(self.kind().phase())
  }

  pub(super) const fn kind(self) -> SocketOptionKind {
    match self {
      | Self::Inet(option) => SocketOptionKind::Inet(option.kind()),
      | Self::Tcp(TcpSocketOption::KeepAlive(_)) => SocketOptionKind::KeepAlive,
      | Self::Tcp(TcpSocketOption::OobInline(_)) => SocketOptionKind::OobInline,
      | Self::Tcp(TcpSocketOption::TcpNoDelay(_)) => SocketOptionKind::TcpNoDelay,
    }
  }
}

impl From<InetSocketOption> for SocketOption {
  fn from(option: InetSocketOption) -> Self {
    Self::Inet(option)
  }
}

impl From<TcpSocketOption> for SocketOption {
  fn from(option: TcpSocketOption) -> Self {
    Self::Tcp(option)
  }
}
