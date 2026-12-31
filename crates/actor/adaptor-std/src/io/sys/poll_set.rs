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

//! Waits for a group of sockets.

use std::io::{Error, ErrorKind, Result};
#[cfg(unix)]
use std::os::fd::{AsRawFd, RawFd};
#[cfg(windows)]
use std::os::windows::io::AsRawSocket;
use std::time::Duration;

#[cfg(unix)]
use libc::{nfds_t, pollfd as PollFd, POLLERR, POLLHUP, POLLIN, POLLNVAL, POLLOUT};
use socket2::Socket;
#[cfg(windows)]
use windows_sys::Win32::Networking::WinSock::{
  WSAPoll, POLLERR, POLLHUP, POLLIN, POLLNVAL, POLLOUT, SOCKET, SOCKET_ERROR, WSAPOLLFD as PollFd,
};

use super::Readiness;

#[cfg(all(test, unix))]
#[path = "poll_set_test.rs"]
mod tests;

/// A group of sockets for one wait.
///
/// The caller keeps the sockets open until it has read what they are ready for.
#[derive(Default)]
pub struct PollSet(Vec<PollFd>);

impl PollSet {
  /// Forgets the sockets.
  pub fn clear(&mut self) {
    self.0.clear();
  }

  /// Adds `socket` to the next wait.
  pub fn push(&mut self, socket: &Socket, waits: Readiness) {
    let events = if waits.read { POLLIN } else { 0 } | if waits.write { POLLOUT } else { 0 };
    self.0.push(PollFd { fd: handle(socket), events, revents: 0 });
  }

  /// Blocks until a socket of the group is ready, and no longer than `limit`. A signal ends the wait too, and
  /// no socket is ready then.
  pub fn wait(&mut self, limit: Duration) -> Result<()> {
    let limit = i32::try_from(limit.as_millis()).unwrap_or(i32::MAX);
    match poll(&mut self.0, limit) {
      | Err(error) if error.kind() == ErrorKind::Interrupted => {
        self.0.iter_mut().for_each(|entry| entry.revents = 0);
        Ok(())
      },
      | result => result,
    }
  }

  /// What each socket is ready for, in the order in which they were added. A broken socket is ready for
  /// everything that it was waited for, so that the next call tells why.
  pub fn found(&self) -> impl Iterator<Item = Readiness> + '_ {
    self.0.iter().map(|entry| {
      let is_broken = entry.revents & (POLLERR | POLLHUP | POLLNVAL) != 0;
      let is_ready = |event| entry.events & event != 0 && (is_broken || entry.revents & event != 0);
      Readiness { read: is_ready(POLLIN), write: is_ready(POLLOUT) }
    })
  }
}

#[cfg(unix)]
fn handle(socket: &Socket) -> RawFd {
  socket.as_raw_fd()
}

#[cfg(windows)]
fn handle(socket: &Socket) -> SOCKET {
  // A `RawSocket` is a `SOCKET` in the width that std chose for every target.
  socket.as_raw_socket() as SOCKET
}

#[cfg(unix)]
fn poll(entries: &mut [PollFd], limit: i32) -> Result<()> {
  let count = nfds_t::try_from(entries.len()).map_err(Error::other)?;
  // SAFETY: `entries` is an exclusive slice of `count` initialized `pollfd`s, and `poll` writes only their
  // `revents` during the call.
  let status = unsafe { libc::poll(entries.as_mut_ptr(), count, limit) };
  if status < 0 {
    Err(Error::last_os_error())
  } else {
    Ok(())
  }
}

#[cfg(windows)]
fn poll(entries: &mut [PollFd], limit: i32) -> Result<()> {
  let count = u32::try_from(entries.len()).map_err(Error::other)?;
  // SAFETY: `entries` is an exclusive slice of `count` initialized `WSAPOLLFD`s, and `WSAPoll` writes only
  // their `revents` during the call. Winsock is running, because the entries have sockets.
  let status = unsafe { WSAPoll(entries.as_mut_ptr(), count, limit) };
  if status == SOCKET_ERROR {
    Err(Error::last_os_error())
  } else {
    Ok(())
  }
}
