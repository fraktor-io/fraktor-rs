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

//! The options of every Internet socket.

use fraktor_actor_domain::io::InetOptionKind;

use super::{OptionPhase, SocketBufferSize};

/// The options of every Internet socket. Mirrors `org.apache.pekko.io.Inet.SO`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum InetSocketOption {
  /// `SO_RCVBUF`.
  ReceiveBufferSize(SocketBufferSize),
  /// `SO_REUSEADDR`.
  ReuseAddress(bool),
  /// `SO_REUSEPORT`.
  ReusePort(bool),
  /// `SO_SNDBUF`.
  SendBufferSize(SocketBufferSize),
  /// The type-of-service or traffic class octet of the IP headers. Pekko takes an `Int` and refuses what
  /// is not from 0 to 255.
  TrafficClass(u8),
}

impl InetSocketOption {
  /// When the option is applied.
  #[must_use]
  pub const fn phase(self) -> OptionPhase {
    OptionPhase::from_domain(self.kind().phase())
  }

  pub(super) const fn kind(self) -> InetOptionKind {
    match self {
      | Self::ReceiveBufferSize(_) => InetOptionKind::ReceiveBufferSize,
      | Self::ReuseAddress(_) => InetOptionKind::ReuseAddress,
      | Self::ReusePort(_) => InetOptionKind::ReusePort,
      | Self::SendBufferSize(_) => InetOptionKind::SendBufferSize,
      | Self::TrafficClass(_) => InetOptionKind::TrafficClass,
    }
  }
}
