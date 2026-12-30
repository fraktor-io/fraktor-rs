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

//! The socket of an established connection, which resets the peer unless it is finished.

use tokio::net::TcpStream;

/// Owns the socket from the moment the connection exists, also while no task has polled it yet. A drop before
/// [`Self::finish`] resets the connection, as `postStop` does for an open channel (`TcpConnection.scala:404-418`).
#[derive(Debug)]
pub(super) struct OpenSocket(Option<TcpStream>);

impl OpenSocket {
  pub(super) const fn new(stream: TcpStream) -> Self {
    Self(Some(stream))
  }

  /// The connection task stops polling before it closes the socket.
  pub(super) fn stream(&mut self) -> &mut TcpStream {
    self.0.as_mut().expect("the connection is still open")
  }

  pub(super) const fn is_finished(&self) -> bool {
    self.0.is_none()
  }

  /// Closes the socket before the observer gets the last event (`TcpConnection.scala:388-400,421-433`).
  pub(super) fn finish(&mut self) {
    self.0 = None;
  }

  /// Zero linger makes the close send a reset (`TcpConnection.scala:372-379`).
  pub(super) fn reset(&mut self) {
    if let Some(stream) = self.0.take() {
      // A socket that refuses the option has failed already.
      drop(stream.set_zero_linger());
    }
  }
}

impl Drop for OpenSocket {
  fn drop(&mut self) {
    self.reset();
  }
}
