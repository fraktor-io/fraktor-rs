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

//! What the group of sockets keeps of the answers of an Apple kernel. The sockets are of the Unix domain only.

use std::os::fd::{AsRawFd, FromRawFd, OwnedFd};
use std::time::Duration;

use fraktor_actor_domain::io::Readiness;
use fraktor_actor_port::io::ids::{ChannelKey, SelectorId};
use libc::{EINVAL, ENOENT, ENOMEM, EVFILT_READ, EVFILT_WRITE, EV_ADD, EV_DELETE, EV_ERROR, EV_ONESHOT};
use socket2::Socket;

use super::{apply, change, Event, SocketSet};
use crate::io::unix_pair_test::pair;

const NOTHING: Readiness = Readiness { read: false, write: false };
const READ: Readiness = Readiness { read: true, write: false };
const WRITE: Readiness = Readiness { read: false, write: true };
const BOTH: Readiness = Readiness { read: true, write: true };

const KEY: ChannelKey = ChannelKey::new(SelectorId::new(1), 0, 0);

/// What the kernel holds of `socket` as `set` knows it, and whether the next wait asks the kernel again.
fn state(set: &SocketSet, socket: &Socket) -> (Readiness, bool) {
  let descriptor = socket.as_raw_fd();
  (set.asked[&descriptor].held, set.changed.contains(&descriptor))
}

/// The receipt of `change` with no more than `kqueue(2)` promises: `EV_ERROR` in the flags, and the error in `data`.
fn receipt(change: Event, error: i32) -> Event {
  Event { flags: EV_ERROR, data: error as isize, ..change }
}

/// Whether the kernel waits for `filter` of `socket`. It waits no longer afterwards.
fn takes_from_the_kernel(set: &SocketSet, socket: &Socket, filter: i16) -> bool {
  let receipts = apply(&set.queue, &[change(socket.as_raw_fd(), filter, EV_DELETE)]).expect("the queue is open");
  match receipts[0].data as i32 {
    | 0 => true,
    | error => {
      assert_eq!(error, ENOENT);
      false
    },
  }
}

#[test]
fn takes_a_request_back_from_the_kernel() {
  let (mut set, _waker) = SocketSet::open().expect("an empty group");
  let (socket, _peer) = pair();
  set.ask(KEY, &socket, READ);
  assert_eq!(state(&set, &socket), (NOTHING, true));
  assert!(set.wait(Duration::ZERO).expect("the host waits").is_empty(), "nothing has come");
  assert_eq!(state(&set, &socket), (READ, false));

  set.ask(KEY, &socket, NOTHING);
  assert_eq!(state(&set, &socket), (READ, true));
  assert!(set.wait(Duration::ZERO).expect("the host waits").is_empty());
  assert_eq!(state(&set, &socket), (NOTHING, false));
  assert!(!takes_from_the_kernel(&set, &socket, EVFILT_READ), "the kernel was told");
}

/// A queue cannot be written to, so the kernel refuses to wait for that. Then a socket takes its descriptor.
#[test]
fn asks_again_for_what_the_kernel_refused() {
  let (mut set, _waker) = SocketSet::open().expect("an empty group");
  // SAFETY: `kqueue` takes nothing, and nobody else has the new descriptor.
  let refused = Socket::from(unsafe { OwnedFd::from_raw_fd(libc::kqueue()) });
  let add = change(refused.as_raw_fd(), EVFILT_WRITE, EV_ADD | EV_ONESHOT);
  assert_eq!(apply(&set.queue, &[add]).expect("the queue is open")[0].data as i32, EINVAL);

  set.ask(KEY, &refused, WRITE);
  for _ in 0..2 {
    assert!(set.wait(Duration::ZERO).expect("the host waits").is_empty());
    assert_eq!(state(&set, &refused), (NOTHING, true));
  }

  let (socket, _peer) = pair();
  // SAFETY: both descriptors are open. `refused` owns its number before and after the call.
  assert_eq!(unsafe { libc::dup2(socket.as_raw_fd(), refused.as_raw_fd()) }, refused.as_raw_fd());
  assert_eq!(set.wait(Duration::ZERO).expect("the host waits").into_iter().collect::<Vec<_>>(), [(KEY, WRITE)]);
  assert_eq!(state(&set, &refused), (NOTHING, false), "it was told once");
}

/// The kernel of today repeats the flags of a change in its receipt, which `kqueue(2)` does not promise.
#[test]
fn reads_only_the_error_from_a_receipt() {
  let (mut set, _waker) = SocketSet::open().expect("an empty group");
  let (socket, _peer) = pair();
  let add = |filter| change(socket.as_raw_fd(), filter, EV_ADD | EV_ONESHOT);
  let delete = change(socket.as_raw_fd(), EVFILT_READ, EV_DELETE);
  let adds = [add(EVFILT_READ), add(EVFILT_WRITE)];
  set.ask(KEY, &socket, BOTH);

  set.note(&adds, &[receipt(adds[0], 0), receipt(adds[1], ENOMEM)]);
  assert_eq!(state(&set, &socket), (READ, true), "the refused one is left for the next wait");
  set.note(&adds[1..], &[receipt(adds[1], 0)]);
  assert_eq!(state(&set, &socket), (BOTH, false));
  set.note(&[delete], &[receipt(delete, 0)]);
  assert_eq!(state(&set, &socket), (WRITE, false));
  set.note(&adds[..1], &[receipt(adds[0], 0)]);
  set.note(&[delete], &[receipt(delete, ENOENT)]);
  assert_eq!(state(&set, &socket), (WRITE, false), "the kernel had it no longer");
}

#[test]
fn leaves_a_change_without_a_receipt_for_the_next_wait() {
  let (mut set, _waker) = SocketSet::open().expect("an empty group");
  let (socket, _peer) = pair();
  let adds = [EVFILT_READ, EVFILT_WRITE].map(|filter| change(socket.as_raw_fd(), filter, EV_ADD | EV_ONESHOT));
  set.ask(KEY, &socket, BOTH);
  set.note(&adds, &[receipt(adds[0], 0)]);
  assert_eq!(state(&set, &socket), (READ, true));

  let deletes = [EVFILT_READ, EVFILT_WRITE].map(|filter| change(socket.as_raw_fd(), filter, EV_DELETE));
  set.note(&deletes, &[]);
  assert_eq!(state(&set, &socket), (READ, true));
}
