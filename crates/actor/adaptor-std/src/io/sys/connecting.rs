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

//! The connect of a socket that does not block.

use std::io::{Error, ErrorKind, Result};
use std::net::SocketAddr;

use socket2::Socket;

/// Starts to connect `socket`. A connect that goes on is no failure.
pub fn start_connecting(socket: &Socket, remote: SocketAddr) -> Result<()> {
  match socket.connect(&remote.into()) {
    | Err(error) if !goes_on(&error) => Err(error),
    | _ => Ok(()),
  }
}

/// Whether the connect of `socket` is finished. Mirrors `SocketChannel.finishConnect`.
pub fn is_connected(socket: &Socket) -> Result<bool> {
  if let Some(error) = socket.take_error()? {
    return Err(error);
  }
  match socket.peer_addr() {
    | Ok(_) => Ok(true),
    | Err(error) if error.kind() == ErrorKind::NotConnected => Ok(false),
    | Err(error) => Err(error),
  }
}

#[cfg(unix)]
fn goes_on(error: &Error) -> bool {
  matches!(error.raw_os_error(), Some(libc::EINPROGRESS | libc::EINTR))
}

#[cfg(not(unix))]
fn goes_on(error: &Error) -> bool {
  error.kind() == ErrorKind::WouldBlock
}
