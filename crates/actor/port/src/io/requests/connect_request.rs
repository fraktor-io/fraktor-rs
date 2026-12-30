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

//! A request for a connection to a peer.

use core::net::SocketAddr;

use crate::io::options::SocketOptions;

/// A request for a connection to a peer. Mirrors the socket part of `Tcp.Connect`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ConnectRequest {
  /// The address of the peer.
  pub remote: SocketAddr,
  /// The address to bind to before the connect. Without one, the host chooses.
  pub local: Option<SocketAddr>,
  /// The options, which are applied before or after the connect as their
  /// [phase](crate::io::options::SocketOption::phase) says.
  pub options: SocketOptions,
}
