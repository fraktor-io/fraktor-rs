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

//! Waits for sockets with the event queue of an Apple kernel.

use std::collections::{BTreeMap, BTreeSet};
use std::io::{Error, ErrorKind, Result};
use std::os::fd::{AsRawFd, FromRawFd, OwnedFd, RawFd};
use std::ptr::{null, null_mut};
use std::time::Duration;

use fraktor_actor_domain::io::host::{HostAnswer, HostWaits, WaitChange, WaitSide};
use fraktor_actor_domain::io::Readiness;
use fraktor_actor_port::io::ids::ChannelKey;
use libc::{
  c_int, kevent as Event, time_t, timespec, EIO, EVFILT_READ, EVFILT_WRITE, EV_ADD, EV_DELETE, EV_ONESHOT, EV_RECEIPT,
};
use socket2::Socket;

use crate::io::sys::wake::{take_wakes, wake_pair};

#[cfg(test)]
#[path = "kernel_queue_test.rs"]
mod tests;

/// How many events one call returns. A wait calls again until none is left.
const BATCH: usize = 256;

/// The longest wait that is asked for, because the kernel refuses a much longer one. `poll` takes no more either.
const LONGEST: Duration = Duration::from_millis(i32::MAX as u64);

/// What a socket is waited for.
struct Asked {
  key: ChannelKey,
  waits: HostWaits,
}

impl Asked {
  /// What the kernel has to be told, so that it waits for what was asked for.
  fn changes(&self, descriptor: RawFd) -> impl Iterator<Item = Event> {
    let waits = self.waits;
    [(EVFILT_READ, WaitSide::Read), (EVFILT_WRITE, WaitSide::Write)].into_iter().filter_map(move |(filter, side)| {
      let flags = match waits.change(side) {
        | WaitChange::Keep => return None,
        | WaitChange::Add => EV_ADD | EV_ONESHOT,
        | WaitChange::Remove => EV_DELETE,
      };
      Some(change(descriptor, filter, flags))
    })
  }
}

/// The sockets that a selector waits for, in a queue of the kernel.
///
/// The kernel keeps what it was asked for, so a wait costs nothing for a socket whose requests stay the same. What
/// it has told of ends, as Pekko clears an interest that is ready (`SelectionHandler.scala:172-174`).
pub(crate) struct SocketSet {
  queue: OwnedFd,
  wakes: Socket,
  /// Each socket by its descriptor, which the kernel names it by.
  asked: BTreeMap<RawFd, Asked>,
  /// The sockets for which the kernel does not wait yet as it was asked to.
  changed: BTreeSet<RawFd>,
}

impl SocketSet {
  /// An empty group, and the socket that wakes it.
  pub fn open() -> Result<(Self, Socket)> {
    let (wakes, waker) = wake_pair()?;
    // SAFETY: `kqueue` takes nothing.
    let queue = unsafe { libc::kqueue() };
    if queue < 0 {
      return Err(Error::last_os_error());
    }
    // SAFETY: the descriptor is new and open, and nobody else has it.
    let queue = unsafe { OwnedFd::from_raw_fd(queue) };
    let receipts = apply(&queue, &[change(wakes.as_raw_fd(), EVFILT_READ, EV_ADD)])?;
    let error = receipts.first().map_or(EIO, |receipt| receipt.data as i32);
    if error != 0 {
      return Err(Error::from_raw_os_error(error));
    }
    Ok((Self { queue, wakes, asked: BTreeMap::new(), changed: BTreeSet::new() }, waker))
  }

  /// Waits for `waits` of `socket` from now on, and for nothing else of it, until it is ready once.
  ///
  /// The socket has to be forgotten before it closes.
  pub fn ask(&mut self, key: ChannelKey, socket: &Socket, waits: Readiness) {
    let descriptor = socket.as_raw_fd();
    let asked = self.asked.entry(descriptor).or_insert(Asked { key, waits: HostWaits::default() });
    if asked.waits.ask(waits) {
      self.changed.insert(descriptor);
    }
  }

  /// Forgets `socket`, which the caller closes now. The kernel removes what it holds of a descriptor when that closes
  /// (manual page `kqueue(2)`), so an event of it never reaches the next socket with its number.
  pub fn forget(&mut self, socket: &Socket) {
    let descriptor = socket.as_raw_fd();
    self.asked.remove(&descriptor);
    self.changed.remove(&descriptor);
  }

  /// Blocks until a socket is ready or the wait is woken, and no longer than `limit`. A signal ends the wait too.
  /// Returns the sockets that are ready, each with everything it is ready for.
  pub fn wait(&mut self, limit: Duration) -> Result<BTreeMap<ChannelKey, Readiness>> {
    self.hand_over()?;
    self.collect(HostWaits::longest(limit, !self.changed.is_empty()))
  }

  /// Blocks as `wait` does, for what the kernel has been told of.
  fn collect(&mut self, mut limit: Duration) -> Result<BTreeMap<ChannelKey, Readiness>> {
    let (mut found, mut events) = (BTreeMap::new(), Vec::with_capacity(BATCH));
    loop {
      match next_events(&self.queue, limit, &mut events) {
        | Err(error) if error.kind() == ErrorKind::Interrupted => {},
        | result => result?,
      }
      events.iter().for_each(|event| self.take(event, &mut found));
      if events.len() < BATCH {
        return Ok(found);
      }
      limit = Duration::ZERO;
    }
  }

  /// Notes what `event` tells. The kernel waits no longer for it.
  fn take(&mut self, event: &Event, found: &mut BTreeMap<ChannelKey, Readiness>) {
    let descriptor = event.ident as RawFd;
    if descriptor == self.wakes.as_raw_fd() {
      take_wakes(&self.wakes);
    } else if let Some(asked) = self.asked.get_mut(&descriptor) {
      let (side, ready) = (side(event.filter), found.entry(asked.key).or_default());
      asked.waits.ready(side);
      match side {
        | WaitSide::Read => ready.read = true,
        | WaitSide::Write => ready.write = true,
      }
    }
  }

  /// What the kernel has to be told of every socket.
  fn changes(&self) -> Vec<Event> {
    let changed = self.changed.iter().filter_map(|changed| self.asked.get_key_value(changed));
    changed.flat_map(|(descriptor, asked)| asked.changes(*descriptor)).collect()
  }

  /// Tells the kernel what has changed. What it refuses for lack of memory is left for the next wait.
  fn hand_over(&mut self) -> Result<()> {
    let changes = self.changes();
    let receipts = if changes.is_empty() { Vec::new() } else { apply(&self.queue, &changes)? };
    self.note(&changes, &receipts);
    Ok(())
  }

  /// Notes what the kernel has done with `changes`. Each of the `receipts` belongs to the change at its place, and
  /// only its error is read, because `kqueue(2)` does not promise that it repeats the action. A change without a
  /// receipt is left for the next wait too.
  fn note(&mut self, changes: &[Event], receipts: &[Event]) {
    self.changed.clear();
    for (place, change) in changes.iter().enumerate() {
      let descriptor = change.ident as RawFd;
      let wanted = if change.flags & EV_ADD != 0 { WaitChange::Add } else { WaitChange::Remove };
      let answer = match receipts.get(place) {
        | None => HostAnswer::Missing,
        | Some(receipt) if receipt.data != 0 => HostAnswer::Refused,
        | Some(_) => HostAnswer::Accepted,
      };
      let asked = self.asked.get_mut(&descriptor);
      if asked.is_some_and(|asked| asked.waits.answered(side(change.filter), wanted, answer)) {
        self.changed.insert(descriptor);
      }
    }
  }
}

const fn side(filter: i16) -> WaitSide {
  if filter == EVFILT_READ {
    WaitSide::Read
  } else {
    WaitSide::Write
  }
}

const fn change(descriptor: RawFd, filter: i16, flags: u16) -> Event {
  Event { ident: descriptor as usize, filter, flags: flags | EV_RECEIPT, fflags: 0, data: 0, udata: null_mut() }
}

/// Makes `changes`, and returns a receipt for each in the same order, whose `data` tells why it failed.
fn apply(queue: &OwnedFd, changes: &[Event]) -> Result<Vec<Event>> {
  let count = c_int::try_from(changes.len()).map_err(Error::other)?;
  let mut receipts = Vec::with_capacity(changes.len());
  let (list, at_once) = (receipts.as_mut_ptr(), timespec { tv_sec: 0, tv_nsec: 0 });
  // SAFETY: `changes` has `count` initialized events, and `receipts` has room for as many.
  let written = unsafe { libc::kevent(queue.as_raw_fd(), changes.as_ptr(), count, list, count, &raw const at_once) };
  let written = usize::try_from(written).map_err(|_| Error::last_os_error())?;
  // SAFETY: the kernel has written the first `written` receipts, and `written` is at most `count`.
  unsafe { receipts.set_len(written) };
  Ok(receipts)
}

/// Waits for events no longer than `limit`, and puts as many as there is room for into `events`.
fn next_events(queue: &OwnedFd, limit: Duration, events: &mut Vec<Event>) -> Result<()> {
  events.clear();
  let room = c_int::try_from(events.capacity()).unwrap_or(c_int::MAX);
  let limit = limit.min(LONGEST);
  let limit = timespec { tv_sec: limit.as_secs() as time_t, tv_nsec: limit.subsec_nanos().into() };
  // SAFETY: `events` has room for `room` events, and no changes are read.
  let count = unsafe { libc::kevent(queue.as_raw_fd(), null(), 0, events.as_mut_ptr(), room, &raw const limit) };
  let count = usize::try_from(count).map_err(|_| Error::last_os_error())?;
  // SAFETY: the kernel has written the first `count` events, and `count` is at most `room`.
  unsafe { events.set_len(count) };
  Ok(())
}
