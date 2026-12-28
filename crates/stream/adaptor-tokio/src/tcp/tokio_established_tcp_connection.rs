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

//! An established connection that no stream drives yet (`Tcp.Connected`, `TcpConnection.scala:71-107`).

use std::{
  io::{Error, ErrorKind, Result as IoResult},
  net::SocketAddr,
  time::Duration,
};

use fraktor_stream_port::PortIoError;
use tokio::{
  net::{TcpSocket, TcpStream},
  runtime::Handle,
  sync::mpsc::unbounded_channel,
  time::timeout,
};

use super::{ConnectionTask, EventReporter, OpenSocket, TokioTcpConnection};
use crate::io_error_conversion::to_port_error_of;

/// A connected socket that waits for its stream. Dropping it instead of registering a stream resets
/// the connection.
#[derive(Debug)]
pub struct TokioEstablishedTcpConnection {
  socket: OpenSocket,
  remote_address: SocketAddr,
  local_address: SocketAddr,
  handle: Handle,
}

impl TokioEstablishedTcpConnection {
  pub(super) fn new(stream: TcpStream, remote_address: SocketAddr) -> IoResult<Self> {
    // The connection works without the option, too (`TcpConnection.scala:227-234`).
    drop(stream.set_nodelay(true));
    let local_address = stream.local_addr()?;
    Ok(Self { socket: OpenSocket::new(stream), remote_address, local_address, handle: Handle::current() })
  }

  /// Opens an outbound connection to `remote_address`, from `local_address` when one is given
  /// (`Tcp.Connect`). The caller awaits it inside a Tokio runtime with IO and time enabled.
  ///
  /// # Errors
  /// Returns the reason when the peer refuses the connection, `connect_timeout` expires, or the
  /// socket cannot be bound to `local_address`.
  pub async fn connect(
    remote_address: SocketAddr,
    local_address: Option<SocketAddr>,
    connect_timeout: Option<Duration>,
  ) -> Result<Self, PortIoError> {
    let dialed = match connect_timeout {
      | None => dial(remote_address, local_address).await,
      | Some(limit) => timeout(limit, dial(remote_address, local_address))
        .await
        .unwrap_or_else(|_| Err(Error::new(ErrorKind::TimedOut, format!("connect timeout of {limit:?} expired")))),
    };
    dialed.map_err(|error| to_port_error_of(&format!("[{remote_address}]"), &error))
  }

  /// Returns the address of the peer.
  #[must_use]
  pub const fn remote_address(&self) -> SocketAddr {
    self.remote_address
  }

  /// Returns the address of this side.
  #[must_use]
  pub const fn local_address(&self) -> SocketAddr {
    self.local_address
  }

  /// Hands the connection to a stream (`Tcp.Register`, `TcpStages.scala:298,323`).
  ///
  /// `attach` has to give the connection to the stream before it returns, for example through the
  /// `connect` of the stage's handle. The connection starts only then, as in Pekko, where the stage
  /// knows its connection before it sends `Register` (`TcpStages.scala:318-323`). So no wake-up can
  /// arrive before the connection, not even when the runtime has already stopped.
  ///
  /// The connection calls `on_events` whenever it has a new event: on a Tokio worker, or on the
  /// thread that stops the runtime or registers after that. The callback has to make the stream call
  /// `poll_event`, for example through the `poll_events` of the stage's handle, and must not block.
  pub fn register(self, attach: impl FnOnce(TokioTcpConnection), on_events: impl Fn() + Send + 'static) {
    let (requests, commands) = unbounded_channel();
    let (events, reported) = unbounded_channel();
    let task = ConnectionTask::new(self.socket, commands, EventReporter::new(events, Box::new(on_events)));
    attach(TokioTcpConnection::new(requests, reported));
    // The task ends by itself after its last event, or once the stream has dropped its end.
    drop(self.handle.spawn(task.serve()));
  }
}

async fn dial(remote: SocketAddr, local: Option<SocketAddr>) -> IoResult<TokioEstablishedTcpConnection> {
  let socket = if remote.is_ipv4() { TcpSocket::new_v4()? } else { TcpSocket::new_v6()? };
  if let Some(local) = local {
    socket.bind(local)?;
  }
  TokioEstablishedTcpConnection::new(socket.connect(remote).await?, remote)
}
