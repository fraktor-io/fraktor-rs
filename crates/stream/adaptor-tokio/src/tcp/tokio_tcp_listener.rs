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

//! A bound address that accepts connections on demand (`TcpListener.scala`, `TcpStages.scala:45-217`).

use std::net::SocketAddr;

use fraktor_stream_port::PortIoError;
use tokio::net::{TcpListener, TcpSocket};

use super::TokioEstablishedTcpConnection;
use crate::io_error_conversion::to_port_error_of;

/// A bound listener. It accepts one connection for each [`Self::accept`], as `ResumeAccepting(1)`
/// does for each pull (`TcpStages.scala:137-140`). Dropping it unbinds the address and leaves the
/// accepted connections alone.
#[derive(Debug)]
pub struct TokioTcpListener {
  listener: TcpListener,
  local_address: SocketAddr,
}

impl TokioTcpListener {
  /// Binds `address` with room for `backlog` connections that nobody has accepted yet (`Tcp.Bind`).
  /// Port 0 picks a free port. The caller awaits it inside a Tokio runtime with IO enabled.
  ///
  /// # Errors
  /// Returns the reason when the address cannot be bound, for example because it is in use.
  // Creating the socket needs the reactor of the runtime that polls this.
  #[expect(clippy::unused_async, reason = "the body has to run inside a Tokio runtime")]
  pub async fn bind(address: SocketAddr, backlog: u32) -> Result<Self, PortIoError> {
    let open = || {
      let socket = if address.is_ipv4() { TcpSocket::new_v4()? } else { TcpSocket::new_v6()? };
      // Elsewhere the option would let another process take over the address.
      #[cfg(unix)]
      socket.set_reuseaddr(true)?;
      socket.bind(address)?;
      let listener = socket.listen(backlog)?;
      let local_address = listener.local_addr()?;
      Ok(Self { listener, local_address })
    };
    open().map_err(|error| to_port_error_of(&format!("[{address}]"), &error))
  }

  /// Returns the bound address, with the port that was picked for port 0.
  #[must_use]
  pub const fn local_address(&self) -> SocketAddr {
    self.local_address
  }

  /// Waits for the next connection. Dropping the future accepts none.
  ///
  /// # Errors
  /// Returns the reason when the connection could not be accepted. The listener stays bound, and the
  /// caller may try again (`TcpListener.scala:136-152`).
  pub async fn accept(&self) -> Result<TokioEstablishedTcpConnection, PortIoError> {
    let accepted = self.listener.accept().await;
    accepted
      .and_then(|(stream, remote_address)| TokioEstablishedTcpConnection::new(stream, remote_address))
      .map_err(|error| to_port_error_of("Accept error", &error))
  }
}
