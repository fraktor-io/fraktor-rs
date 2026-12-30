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

//! One option of a UDP socket.

use crate::io::options::InetSocketOption;

/// One option of a UDP socket. Mirrors `org.apache.pekko.io.Udp.SO`.
///
/// An option acts before the bind or not at all: `SendBufferSize` and `TrafficClass` of
/// [`InetSocketOption`] have an effect on TCP only, as in Pekko, and are no error here. An option that a
/// user writes for the socket of one operating system belongs to the transport of that host (#3745).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum UdpSocketOption {
  /// An option of every Internet socket.
  Inet(InetSocketOption),
  /// `SO_BROADCAST`.
  Broadcast(bool),
}

impl From<InetSocketOption> for UdpSocketOption {
  fn from(option: InetSocketOption) -> Self {
    Self::Inet(option)
  }
}
