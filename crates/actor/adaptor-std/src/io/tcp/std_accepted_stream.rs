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

//! A connection between its listener and the selector that registers it.

use std::any::Any;
use std::io::Result;
use std::net::SocketAddr;

use crate::io::sys::{local_address, shown_address};
use fraktor_actor_port::io::AcceptedTcpStream;
use socket2::Socket;

/// A connection between its listener and the selector that registers it. A drop closes it.
pub struct StdAcceptedStream {
  pub socket: Socket,
  pub local: SocketAddr,
  pub remote: SocketAddr,
}

impl StdAcceptedStream {
  /// Accepts the next connection of `listener`.
  pub fn accept(listener: &Socket) -> Result<Self> {
    let (socket, remote) = listener.accept()?;
    socket.set_nonblocking(true)?;
    let (local, remote) = (local_address(&socket)?, shown_address(&remote)?);
    Ok(Self { socket, local, remote })
  }
}

impl AcceptedTcpStream for StdAcceptedStream {
  fn into_any(self: Box<Self>) -> Box<dyn Any + Send + Sync> {
    self
  }
}
