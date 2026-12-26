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

use std::sync::mpsc::Receiver;

use fraktor_remote_port::tcp::{ConnectionCloseCommand, ConnectionEvent, RemoteTcpConnectionPort};
use tokio::sync::mpsc::UnboundedSender;

use super::Command;

/// Passes the commands of the stream to the task, which resets a connection whose stream is gone.
pub(super) struct TokioStreamConnection {
  commands: UnboundedSender<Command>,
  events: Receiver<ConnectionEvent>,
}

impl TokioStreamConnection {
  pub(super) const fn new(commands: UnboundedSender<Command>, events: Receiver<ConnectionEvent>) -> Self {
    Self { commands, events }
  }

  fn send(&self, command: Command) {
    // The task has ended only after a last event.
    drop(self.commands.send(command));
  }
}

impl RemoteTcpConnectionPort for TokioStreamConnection {
  fn write(&mut self, bytes: Vec<u8>) {
    self.send(Command::Write(bytes));
  }

  fn resume_reading(&mut self) {
    self.send(Command::ResumeReading);
  }

  fn close(&mut self, command: ConnectionCloseCommand) {
    self.send(Command::Close(command));
  }

  fn poll_event(&mut self) -> Option<ConnectionEvent> {
    self.events.try_recv().ok()
  }
}
