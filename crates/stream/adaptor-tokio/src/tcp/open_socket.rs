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

/// Owns the socket from the moment the connection exists. A drop before [`Self::finish`] resets the
/// connection, as `postStop` does for an open channel (`TcpConnection.scala:404-419`).
#[derive(Debug)]
pub(super) struct OpenSocket {
  pub(super) stream: TcpStream,
  is_finished: bool,
}

impl OpenSocket {
  pub(super) const fn new(stream: TcpStream) -> Self {
    Self { stream, is_finished: false }
  }

  /// Lets the drop close the socket in the ordinary way.
  pub(super) const fn finish(&mut self) {
    self.is_finished = true;
  }
}

impl Drop for OpenSocket {
  fn drop(&mut self) {
    if !self.is_finished {
      // A socket that refuses the option has failed already (`TcpConnection.scala:372-379`).
      drop(self.stream.set_zero_linger());
    }
  }
}
