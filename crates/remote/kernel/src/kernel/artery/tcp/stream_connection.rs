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

//! A connection of an adaptor behind the port of the TCP stage.

use alloc::{boxed::Box, vec::Vec};

use fraktor_remote_port::tcp::{ConnectionCloseCommand, ConnectionEvent, RemoteTcpConnectionPort};
use fraktor_stream_port::{
  tcp::{TcpCloseCommand, TcpConnectionEvent, TcpConnectionPort},
  IoErrorKind, PortIoError,
};

#[cfg(test)]
#[path = "stream_connection_test.rs"]
mod tests;

/// Speaks for the connection in the terms of the stage.
pub(super) struct StreamConnection {
  connection: Box<dyn RemoteTcpConnectionPort>,
}

impl StreamConnection {
  pub(super) const fn new(connection: Box<dyn RemoteTcpConnectionPort>) -> Self {
    Self { connection }
  }
}

impl TcpConnectionPort for StreamConnection {
  fn write(&mut self, bytes: Vec<u8>) -> Result<(), PortIoError> {
    self.connection.write(bytes);
    Ok(())
  }

  fn close(&mut self, command: TcpCloseCommand) {
    self.connection.close(match command {
      | TcpCloseCommand::Close => ConnectionCloseCommand::Close,
      | TcpCloseCommand::ConfirmedClose => ConnectionCloseCommand::ConfirmedClose,
      | TcpCloseCommand::Abort => ConnectionCloseCommand::Abort,
    });
  }

  fn resume_reading(&mut self) {
    self.connection.resume_reading();
  }

  fn poll_event(&mut self) -> Option<TcpConnectionEvent> {
    Some(match self.connection.poll_event()? {
      | ConnectionEvent::Received(bytes) => TcpConnectionEvent::Received(bytes),
      | ConnectionEvent::WriteAck => TcpConnectionEvent::WriteAck,
      | ConnectionEvent::PeerClosed => TcpConnectionEvent::PeerClosed,
      | ConnectionEvent::Closed => TcpConnectionEvent::Closed,
      | ConnectionEvent::ConfirmedClosed => TcpConnectionEvent::ConfirmedClosed,
      | ConnectionEvent::Aborted => TcpConnectionEvent::Aborted,
      | ConnectionEvent::ErrorClosed(reason) => {
        TcpConnectionEvent::ErrorClosed(PortIoError::new(IoErrorKind::Closed, reason))
      },
    })
  }
}
