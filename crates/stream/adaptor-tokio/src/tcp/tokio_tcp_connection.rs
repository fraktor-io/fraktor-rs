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

//! The stream's end of a connection whose socket belongs to a task (`TcpConnection.scala`).

use fraktor_stream_port::{
  tcp::{TcpCloseCommand, TcpConnectionEvent, TcpConnectionPort},
  {IoErrorKind, PortIoError},
};
use tokio::sync::mpsc::{UnboundedReceiver, UnboundedSender};

use super::Command;

/// A [`TcpConnectionPort`] over a Tokio socket. Its methods never block: they pass a request to the
/// task that owns the socket. Dropping it before the connection has ended resets the connection,
/// unless a close still waits for the write in flight.
#[derive(Debug)]
pub struct TokioTcpConnection {
  commands: UnboundedSender<Command>,
  events: UnboundedReceiver<TcpConnectionEvent>,
  is_write_in_flight: bool,
  has_ended: bool,
}

impl TokioTcpConnection {
  pub(super) const fn new(commands: UnboundedSender<Command>, events: UnboundedReceiver<TcpConnectionEvent>) -> Self {
    Self { commands, events, is_write_in_flight: false, has_ended: false }
  }

  fn send(&self, command: Command) {
    // The task has ended only after a last event, which the stream reads next.
    drop(self.commands.send(command));
  }
}

impl TcpConnectionPort for TokioTcpConnection {
  fn write(&mut self, bytes: Vec<u8>) -> Result<(), PortIoError> {
    if self.has_ended {
      return Err(PortIoError::new(IoErrorKind::Closed, "the connection is closed"));
    }
    if self.is_write_in_flight {
      // `TcpConnection.scala:174-177`
      return Err(PortIoError::new(IoErrorKind::Other, "a write is already in flight"));
    }
    self.is_write_in_flight = true;
    self.send(Command::Write(bytes));
    Ok(())
  }

  fn close(&mut self, command: TcpCloseCommand) {
    self.send(Command::Close(command));
  }

  fn resume_reading(&mut self) {
    self.send(Command::ResumeReading);
  }

  fn poll_event(&mut self) -> Option<TcpConnectionEvent> {
    let event = self.events.try_recv().ok()?;
    match event {
      | TcpConnectionEvent::Received(_) | TcpConnectionEvent::PeerClosed => {},
      | TcpConnectionEvent::WriteAck => self.is_write_in_flight = false,
      | TcpConnectionEvent::ConfirmedClosed
      | TcpConnectionEvent::Closed
      | TcpConnectionEvent::Aborted
      | TcpConnectionEvent::ErrorClosed(_) => self.has_ended = true,
    }
    Some(event)
  }
}
