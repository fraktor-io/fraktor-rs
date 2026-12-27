// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2014-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! One client connected to one echo server.

use std::{
  io,
  net::{Ipv4Addr, TcpListener, TcpStream},
  sync::Arc,
};

use fraktor_actor_kernel::kernel::bytes::byte_string::ByteString;
use fraktor_stream_kernel::kernel::{
  error::StreamError, flow_control::monitor::WatchTerminationFuture, io::tcp::TcpConnectionHandle,
};

use super::{EchoFlows, LoopbackSocket};
use crate::stream_io_support::{Collector, StreamHost};

/// Both running sides of an echo connection.
///
/// `fraktor-stream` has the connection stage but no `Tcp.bind` or `Tcp.outgoingConnection`, so this
/// type opens the sockets and tells both stages to look for socket events.
pub struct EchoConnection {
  server: TcpConnectionHandle,
  echo_end: WatchTerminationFuture,
  client: TcpConnectionHandle,
  answers: Arc<Collector<String>>,
}

impl EchoConnection {
  /// Listens on a free loopback port, connects a client that sends `chunks`, and runs both sides.
  ///
  /// # Errors
  ///
  /// Returns a [`StreamError`] when a socket cannot be opened or a stream cannot run.
  pub fn open(host: &mut StreamHost, chunks: Vec<ByteString>) -> Result<Self, StreamError> {
    let (accepted, outgoing) = Self::sockets().map_err(StreamError::from_error)?;
    let (server, echo_end) = host.run(&EchoFlows::server()?)?;
    let (client, answers) = host.run(&EchoFlows::client(chunks)?)?;
    server.connect(Box::new(accepted));
    client.connect(Box::new(outgoing));
    Ok(Self { server, echo_end, client, answers })
  }

  fn sockets() -> io::Result<(LoopbackSocket, LoopbackSocket)> {
    let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0))?;
    let outgoing = TcpStream::connect(listener.local_addr()?)?;
    let (accepted, _) = listener.accept()?;
    Ok((LoopbackSocket::new(accepted)?, LoopbackSocket::new(outgoing)?))
  }

  /// Runs both sides until each has ended, and returns the end of the server's echo flow and the end
  /// of the client.
  ///
  /// # Errors
  ///
  /// Returns the [`StreamError`] of [`StreamHost::wait_for`].
  pub fn finish(&self, host: &mut StreamHost) -> Result<[Result<(), StreamError>; 2], StreamError> {
    host.wait_for(|| {
      let ends = self.echo_end.value().zip(self.answers.end());
      if ends.is_none() {
        self.server.poll_events();
        self.client.poll_events();
      }
      ends.map(|(server, client)| [server, client])
    })
  }

  /// Returns the lines that the client has received.
  #[must_use]
  pub fn answers(&self) -> Vec<String> {
    self.answers.elements()
  }
}
