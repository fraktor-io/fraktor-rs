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

//! A connection for its actor.

use std::io::Read;
use std::net::Shutdown;

use fraktor_actor_port::io::errors::{IoError, IoPhase};
use fraktor_actor_port::io::TcpStreamChannel;

use crate::io::selector::SocketCell;
use crate::io::sys::{retried, send_bytes};

/// A connection for its actor, which reads and writes on its own thread.
pub struct StdStreamChannel(SocketCell);

impl StdStreamChannel {
  /// The connection of `socket`.
  pub const fn new(socket: SocketCell) -> Self {
    Self(socket)
  }
}

impl TcpStreamChannel for StdStreamChannel {
  fn try_read(&mut self, dst: &mut [u8]) -> Result<usize, IoError> {
    retried(self.0.lock().as_ref(), IoPhase::Read, |mut socket| socket.read(dst))
  }

  fn try_write(&mut self, src: &[u8]) -> Result<usize, IoError> {
    retried(self.0.lock().as_ref(), IoPhase::Write, |socket| send_bytes(socket, src))
  }

  fn shutdown_write(&mut self) -> Result<(), IoError> {
    retried(self.0.lock().as_ref(), IoPhase::Write, |socket| socket.shutdown(Shutdown::Write))
  }
}
