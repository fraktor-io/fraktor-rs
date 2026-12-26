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
pub(super) struct OpenSocket {
  pub(super) stream: TcpStream,
  is_finished: bool,
}

impl OpenSocket {
  pub(super) const fn new(stream: TcpStream) -> Self {
    Self { stream, is_finished: false }
  }

  /// Whether the way in which the drop closes the socket is decided.
  pub(super) const fn is_finished(&self) -> bool {
    self.is_finished
  }

  /// Lets the drop close the socket in the ordinary way, or reset it after [`Self::reset`].
  pub(super) const fn finish(&mut self) {
    self.is_finished = true;
  }

  /// Makes the drop reset the connection (`TcpConnection.scala:372-379`).
  pub(super) fn reset(&mut self) {
    self.finish();
    // A socket that refuses the option has failed already.
    drop(self.stream.set_zero_linger());
  }
}

impl Drop for OpenSocket {
  fn drop(&mut self) {
    if !self.is_finished {
      self.reset();
    }
  }
}
