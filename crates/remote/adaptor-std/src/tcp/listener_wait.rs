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

//! Waits for a connection, or for the end of its listener, with `poll`, or with `WSAPoll` on Windows.
//!
//! The selectors of `fraktor-actor-adaptor-std` wait in the same way, but serve many sockets from one thread. A
//! `StdBoundListener` has a thread of its own, which waits for two.

#[cfg(unix)]
use std::os::{
  fd::{AsRawFd, RawFd as Handle},
  unix::net::UnixStream,
};
use std::{
  io::{Error, ErrorKind, Result},
  net::{Shutdown, TcpListener},
};
#[cfg(windows)]
use std::{
  net::{Ipv4Addr, TcpStream},
  os::windows::io::AsRawSocket,
};

#[cfg(unix)]
use libc::{nfds_t, pollfd as PollFd, POLLIN};
#[cfg(windows)]
use windows_sys::Win32::Networking::WinSock::{WSAPoll, POLLIN, SOCKET as Handle, SOCKET_ERROR, WSAPOLLFD as PollFd};

#[cfg(test)]
#[path = "listener_wait_test.rs"]
mod tests;

/// No limit for a wait.
const FOREVER: i32 = -1;

/// One of two sockets that belong together. Winsock has no pair of sockets but two ends of a connection.
#[cfg(unix)]
type EndSocket = UnixStream;
#[cfg(windows)]
type EndSocket = TcpStream;

/// The waits of one listener for its connections.
#[derive(Debug)]
pub(super) struct ListenerWait {
  /// Readable once the waits are ended.
  end: EndSocket,
  waker: EndSocket,
}

impl ListenerWait {
  /// Takes the two descriptors that the waits and their end need.
  pub(super) fn open() -> Result<Self> {
    let (end, waker) = end_pair()?;
    Ok(Self { end, waker })
  }

  /// Blocks until `listener` has a connection or an error, or the waits are ended. A signal ends the wait too.
  pub(super) fn until_incoming(&self, listener: &TcpListener) -> Result<()> {
    let mut entries = [handle(listener), handle(&self.end)].map(|fd| PollFd { fd, events: POLLIN, revents: 0 });
    match poll(&mut entries) {
      | Err(error) if error.kind() == ErrorKind::Interrupted => Ok(()),
      | result => result,
    }
  }

  /// Ends the wait, and every later one. That takes nothing new from the host.
  pub(super) fn end(&self) {
    // A close alone does nothing while a child process holds a copy that it has inherited.
    match self.waker.shutdown(Shutdown::Both) {
      // It fails only when the waits are ended already.
      | Ok(()) | Err(_) => {},
    }
  }
}

#[cfg(unix)]
fn end_pair() -> Result<(EndSocket, EndSocket)> {
  UnixStream::pair()
}

#[cfg(windows)]
fn end_pair() -> Result<(EndSocket, EndSocket)> {
  let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0))?;
  let waker = TcpStream::connect(listener.local_addr()?)?;
  let expected = waker.local_addr()?;
  loop {
    // Any process of the host can connect here.
    let (end, peer) = listener.accept()?;
    if peer == expected {
      return Ok((end, waker));
    }
  }
}

#[cfg(unix)]
fn handle(socket: &impl AsRawFd) -> Handle {
  socket.as_raw_fd()
}

#[cfg(windows)]
fn handle(socket: &impl AsRawSocket) -> Handle {
  // A `RawSocket` is a `SOCKET` in the width that std chose for every target.
  socket.as_raw_socket() as Handle
}

#[cfg(unix)]
fn poll(entries: &mut [PollFd; 2]) -> Result<()> {
  // SAFETY: `entries` has as many initialized `pollfd`s as the call is told, and `poll` writes only their `revents`
  // during the call.
  let status = unsafe { libc::poll(entries.as_mut_ptr(), entries.len() as nfds_t, FOREVER) };
  if status < 0 {
    Err(Error::last_os_error())
  } else {
    Ok(())
  }
}

#[cfg(windows)]
fn poll(entries: &mut [PollFd; 2]) -> Result<()> {
  // SAFETY: `entries` has as many initialized `WSAPOLLFD`s as the call is told, and `WSAPoll` writes only their
  // `revents` during the call. Winsock is running, because the entries have sockets.
  let status = unsafe { WSAPoll(entries.as_mut_ptr(), entries.len() as u32, FOREVER) };
  if status == SOCKET_ERROR {
    Err(Error::last_os_error())
  } else {
    Ok(())
  }
}
