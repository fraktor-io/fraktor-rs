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

//! A datagram socket that is ready for use.

use std::net::SocketAddr;

use socket2::Socket;

/// A datagram socket that is ready for use.
pub struct OpenDatagram {
  pub socket: Socket,
  pub local: SocketAddr,
  /// The only peer, of a connected socket.
  pub peer: Option<SocketAddr>,
  pub is_ipv6: bool,
}
