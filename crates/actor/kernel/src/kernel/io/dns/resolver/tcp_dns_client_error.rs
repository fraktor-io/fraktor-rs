// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2018-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Why a DNS client for TCP failed.

use core::error::Error;
use core::fmt;
use core::net::SocketAddr;

use fraktor_actor_port::io::errors::IoError;

/// Why a [`TcpDnsClient`](super::TcpDnsClient) lost its connection or never got one.
///
/// Mirrors the `PekkoException`s of `TcpDnsClient.throwFailure`. The supervisor of the client decides what
/// follows.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum TcpDnsClientError {
  /// The name server could not be connected to.
  ConnectFailed {
    /// The address of the name server.
    name_server: SocketAddr,
    /// What the host said, if it did.
    cause: Option<IoError>,
  },
  /// A query could not be written.
  WriteFailed {
    /// What the host said, if it did.
    cause: Option<IoError>,
  },
  /// The connection stopped and did not say that the peer closed it.
  ConnectionTerminated,
}

impl fmt::Display for TcpDnsClientError {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    match self {
      | Self::ConnectFailed { name_server, .. } => {
        write!(formatter, "Failed to connect to TCP DNS server at [{name_server}]")
      },
      | Self::WriteFailed { .. } => formatter.write_str("Write failed"),
      | Self::ConnectionTerminated => {
        formatter.write_str("TCP connection terminated without closing (register timeout?)")
      },
    }
  }
}

impl Error for TcpDnsClientError {
  fn source(&self) -> Option<&(dyn Error + 'static)> {
    match self {
      | Self::ConnectFailed { cause, .. } | Self::WriteFailed { cause } => {
        cause.as_ref().map(|cause| cause as &(dyn Error + 'static))
      },
      | Self::ConnectionTerminated => None,
    }
  }
}
