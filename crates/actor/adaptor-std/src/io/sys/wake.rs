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

//! Ends the wait of a selector from another thread.

use std::io::{ErrorKind, Read, Result};
#[cfg(not(unix))]
use std::net::{Ipv4Addr, UdpSocket};
#[cfg(unix)]
use std::os::unix::net::UnixStream;

use socket2::Socket;

#[cfg(all(test, unix))]
#[path = "wake_test.rs"]
mod tests;

/// A socket that a selector waits for, and the one that makes it ready. Neither blocks.
pub fn wake_pair() -> Result<(Socket, Socket)> {
  let (receiver, sender) = connected()?;
  receiver.set_nonblocking(true)?;
  sender.set_nonblocking(true)?;
  Ok((receiver, sender))
}

/// Makes the other socket ready, and tells whether it is ready now. A host without a buffer left refuses.
pub fn wake_up(sender: &Socket) -> bool {
  loop {
    match sender.send(&[1]) {
      | Ok(_) => return true,
      | Err(error) if error.kind() == ErrorKind::Interrupted => {},
      // A socket that has no room has been made ready before.
      | Err(error) => return error.kind() == ErrorKind::WouldBlock,
    }
  }
}

/// Takes what [`wake_up`] sent.
pub fn take_wakes(mut receiver: &Socket) {
  let mut bytes = [0; 64];
  while matches!(receiver.read(&mut bytes), Ok(read) if read > 0) {}
}

#[cfg(unix)]
fn connected() -> Result<(Socket, Socket)> {
  let (receiver, sender) = UnixStream::pair()?;
  Ok((Socket::from(receiver), Socket::from(sender)))
}

/// Winsock has no pair of sockets. A datagram socket that is its own peer takes nothing from anyone else.
#[cfg(not(unix))]
fn connected() -> Result<(Socket, Socket)> {
  let receiver = UdpSocket::bind((Ipv4Addr::LOCALHOST, 0))?;
  receiver.connect(receiver.local_addr()?)?;
  let sender = receiver.try_clone()?;
  Ok((Socket::from(receiver), Socket::from(sender)))
}
