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

//! Waits for sockets with `poll`, or with `WSAPoll` on Windows.

use std::collections::BTreeMap;
use std::io::{Error, ErrorKind, Result};
#[cfg(unix)]
use std::os::fd::{AsRawFd, RawFd as Handle};
#[cfg(windows)]
use std::os::windows::io::AsRawSocket;
use std::time::Duration;

use fraktor_actor_domain::io::Readiness;
use fraktor_actor_port::io::ids::ChannelKey;
#[cfg(unix)]
use libc::{nfds_t, pollfd as PollFd, POLLERR, POLLHUP, POLLIN, POLLNVAL, POLLOUT};
use socket2::Socket;
#[cfg(windows)]
use windows_sys::Win32::Networking::WinSock::{
  WSAPoll, POLLERR, POLLHUP, POLLIN, POLLNVAL, POLLOUT, SOCKET as Handle, SOCKET_ERROR, WSAPOLLFD as PollFd,
};

use crate::io::sys::wake::{take_wakes, wake_pair};

/// The sockets that a selector waits for. Each wait tells the kernel of all of them.
pub(crate) struct SocketSet {
  wakes: Socket,
  asked: BTreeMap<Handle, (ChannelKey, Readiness)>,
  entries: Vec<PollFd>,
}

impl SocketSet {
  /// An empty group, and the socket that wakes it.
  pub fn open() -> Result<(Self, Socket)> {
    let (wakes, waker) = wake_pair()?;
    Ok((Self { wakes, asked: BTreeMap::new(), entries: Vec::new() }, waker))
  }

  /// Waits for `waits` of `socket` from now on, and for nothing else of it, until it is ready once.
  ///
  /// The socket has to be forgotten before it closes.
  pub fn ask(&mut self, key: ChannelKey, socket: &Socket, waits: Readiness) {
    if waits.is_any() {
      self.asked.insert(handle(socket), (key, waits));
    } else {
      self.forget(socket);
    }
  }

  /// Forgets `socket`, which the caller closes now.
  pub fn forget(&mut self, socket: &Socket) {
    self.asked.remove(&handle(socket));
  }

  /// Blocks until a socket is ready or the wait is woken, and no longer than `limit`. A signal ends the wait too.
  /// Returns the sockets that are ready, each with everything it is ready for.
  pub fn wait(&mut self, limit: Duration) -> Result<BTreeMap<ChannelKey, Readiness>> {
    self.entries.clear();
    self.entries.push(entry(handle(&self.wakes), Readiness { read: true, write: false }));
    // A socket without a request is left out, because a closed peer would end each wait at once.
    self.entries.extend(self.asked.iter().map(|(socket, (_, waits))| entry(*socket, *waits)));
    let limit = i32::try_from(limit.as_millis()).unwrap_or(i32::MAX);
    match poll(&mut self.entries, limit) {
      | Err(error) if error.kind() == ErrorKind::Interrupted => return Ok(BTreeMap::new()),
      | result => result?,
    }
    let mut found = BTreeMap::new();
    for entry in &self.entries {
      let ready = ready(*entry);
      if !ready.is_any() {
        continue;
      }
      if let Some((key, waits)) = self.asked.get_mut(&entry.fd) {
        // What is told of ends, as Pekko clears an interest that is ready (`SelectionHandler.scala:172-174`).
        *waits = Readiness { read: waits.read && !ready.read, write: waits.write && !ready.write };
        found.insert(*key, ready);
      } else {
        take_wakes(&self.wakes);
      }
    }
    self.asked.retain(|_, (_, waits)| waits.is_any());
    Ok(found)
  }
}

const fn entry(fd: Handle, waits: Readiness) -> PollFd {
  let events = if waits.read { POLLIN } else { 0 } | if waits.write { POLLOUT } else { 0 };
  PollFd { fd, events, revents: 0 }
}

/// What the socket of `entry` is ready for. A broken socket is ready for everything that it was waited for, so that
/// the next call tells why.
const fn ready(entry: PollFd) -> Readiness {
  let is_broken = entry.revents & (POLLERR | POLLHUP | POLLNVAL) != 0;
  let events = if is_broken { entry.events } else { entry.events & entry.revents };
  Readiness { read: events & POLLIN != 0, write: events & POLLOUT != 0 }
}

#[cfg(unix)]
fn handle(socket: &Socket) -> Handle {
  socket.as_raw_fd()
}

#[cfg(windows)]
fn handle(socket: &Socket) -> Handle {
  // A `RawSocket` is a `SOCKET` in the width that std chose for every target.
  socket.as_raw_socket() as Handle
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
