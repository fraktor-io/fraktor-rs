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

//! The options shared by Internet sockets, independent of their values.

use super::SocketOptionPhase;

/// The standard option names from `Inet.SO`.
#[derive(Clone, Copy)]
pub enum InetOptionKind {
  /// `SO_RCVBUF`.
  ReceiveBufferSize,
  /// `SO_REUSEADDR`.
  ReuseAddress,
  /// `SO_REUSEPORT`.
  ReusePort,
  /// `SO_SNDBUF`.
  SendBufferSize,
  /// The IP traffic class.
  TrafficClass,
}

impl InetOptionKind {
  /// The hook that applies this Internet option to a TCP socket.
  #[must_use]
  pub const fn phase(self) -> SocketOptionPhase {
    match self {
      | Self::ReceiveBufferSize | Self::ReuseAddress | Self::ReusePort => SocketOptionPhase::BeforeBind,
      | Self::SendBufferSize | Self::TrafficClass => SocketOptionPhase::AfterConnect,
    }
  }
}
