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

//! An accepted `std::net` connection that waits for its stream (`TcpIncomingConnection.scala`).

use std::{net::TcpStream, sync::Arc, thread};

use fraktor_remote_port::tcp::{RemoteTcpIncomingPort, RemoteTcpObserver};

use super::{std_stream_connection::reset_on_close, StdStreamConnection};

#[cfg(test)]
#[path = "std_incoming_connection_test.rs"]
mod tests;

/// An accepted connection. It reads nothing before a stream is registered, and a drop before that resets it
/// (`TcpConnection.scala:102-106,404-418`).
#[derive(Debug)]
pub struct StdIncomingConnection {
  stream: TcpStream,
}

impl StdIncomingConnection {
  pub(in crate::tcp) fn new(stream: TcpStream) -> Self {
    reset_on_close(&stream);
    Self { stream }
  }
}

impl RemoteTcpIncomingPort for StdIncomingConnection {
  fn register(self: Box<Self>, observer: Box<dyn RemoteTcpObserver>) {
    let observer: Arc<dyn RemoteTcpObserver> = Arc::from(observer);
    let registering = Arc::clone(&observer);
    let started = thread::Builder::new().name("fraktor-remote-tcp-in".to_owned()).spawn(move || {
      match StdStreamConnection::open(self.stream, &registering) {
        | Ok((connection, reader)) => {
          registering.connected(Box::new(connection));
          drop(registering);
          reader.run();
        },
        | Err(error) => registering.connect_failed(error.to_string()),
      }
    });
    if let Err(error) = started {
      observer.connect_failed(error.to_string());
    }
  }
}
