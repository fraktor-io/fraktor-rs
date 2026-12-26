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

//! An accepted Tokio connection that waits for its stream (`TcpIncomingConnection.scala`).

use fraktor_remote_port::tcp::{RemoteTcpIncomingPort, RemoteTcpObserver};
use tokio::{net::TcpStream, runtime::Handle};

use super::{ConnectionTask, OpenSocket, PendingObserver};

#[cfg(test)]
#[path = "tokio_incoming_connection_test.rs"]
mod tests;

/// An accepted connection. It reads nothing before a stream is registered, and a drop
/// before that resets it.
#[derive(Debug)]
pub struct TokioIncomingConnection {
  socket: OpenSocket,
  handle: Handle,
}

impl TokioIncomingConnection {
  /// Keeps the runtime that accepted `stream`.
  pub(in crate::tcp) const fn new(stream: TcpStream, handle: Handle) -> Self {
    Self { socket: OpenSocket::new(stream), handle }
  }
}

impl RemoteTcpIncomingPort for TokioIncomingConnection {
  fn register(self: Box<Self>, observer: Box<dyn RemoteTcpObserver>) {
    drop(self.handle.spawn(ConnectionTask::run(self.socket, PendingObserver::new(observer))));
  }
}
