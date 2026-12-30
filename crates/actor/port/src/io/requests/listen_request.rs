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

//! A request for a listening socket.

use core::net::SocketAddr;

use crate::io::options::SocketOptions;

/// A request for a listening socket. Mirrors the socket part of `Tcp.Bind`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ListenRequest {
  /// The address to listen on. The host chooses a port for the port 0.
  pub local: SocketAddr,
  /// How many connections may wait for an accept, as the operating system understands it.
  pub backlog: i32,
  /// The options that are applied before the bind.
  pub options: SocketOptions,
}
