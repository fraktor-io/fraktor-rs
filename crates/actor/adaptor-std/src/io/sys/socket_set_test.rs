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

//! What a selector expects of the group of sockets that it waits for, on every Unix host. No test opens a socket of
//! the Internet.

use std::collections::BTreeMap;
use std::io::Write;
use std::os::fd::AsRawFd;
use std::time::Duration;

use fraktor_actor_domain::io::Readiness;
use fraktor_actor_port::io::ids::{ChannelKey, SelectorId};

use super::{wake_up, SocketSet};
use crate::io::unix_pair_test::pair;
use crate::tests::dilated;

const READ: Readiness = Readiness { read: true, write: false };
const WRITE: Readiness = Readiness { read: false, write: true };
const BOTH: Readiness = Readiness { read: true, write: true };

const fn key(generation: u64) -> ChannelKey {
  ChannelKey::new(SelectorId::new(1), 0, generation)
}

/// What `set` finds at once.
fn found(set: &mut SocketSet) -> Vec<(ChannelKey, Readiness)> {
  set.wait(Duration::ZERO).expect("the host waits").into_iter().collect()
}

#[test]
fn waits_no_longer_than_it_may_and_ends_when_it_is_woken() {
  let (mut set, waker) = SocketSet::open().expect("an empty group");
  assert_eq!(set.wait(dilated(Duration::from_millis(1))).expect("the host waits"), BTreeMap::new());
  for _ in 0..2 {
    assert!(wake_up(&waker));
    assert_eq!(set.wait(Duration::MAX).expect("the host waits"), BTreeMap::new());
  }
  drop(waker);
  assert_eq!(set.wait(Duration::MAX).expect("the host waits"), BTreeMap::new(), "the end of the pair wakes it too");
}

/// As Pekko clears an interest that is ready (`SelectionHandler.scala:172-174`). The byte is still there, so the next
/// request finds it.
#[test]
fn tells_once_for_each_request() {
  let (mut set, _waker) = SocketSet::open().expect("an empty group");
  let (socket, mut peer) = pair();
  set.ask(key(0), &socket, READ);
  assert_eq!(found(&mut set), [], "nothing has come");
  peer.write_all(&[1]).expect("there is room");
  for _ in 0..2 {
    assert_eq!(found(&mut set), [(key(0), READ)]);
    assert_eq!(found(&mut set), [], "nobody asked again");
    set.ask(key(0), &socket, READ);
  }
}

/// Pekko tells of a write before a read, so it has to learn of both at the same time.
#[test]
fn finds_everything_that_a_socket_is_ready_for_and_only_what_is_asked() {
  let (mut set, _waker) = SocketSet::open().expect("an empty group");
  let (first, second) = pair();
  for mut socket in [&first, &second] {
    socket.write_all(&[1]).expect("there is room");
  }
  set.ask(key(1), &first, BOTH);
  set.ask(key(0), &second, BOTH);
  assert_eq!(found(&mut set), [(key(0), BOTH), (key(1), BOTH)]);

  set.ask(key(0), &second, WRITE);
  set.ask(key(1), &first, BOTH);
  assert_eq!(found(&mut set), [(key(0), WRITE), (key(1), BOTH)]);
}

#[test]
fn hears_nothing_of_a_request_that_was_taken_back() {
  let (mut set, _waker) = SocketSet::open().expect("an empty group");
  let (socket, mut peer) = pair();
  set.ask(key(0), &socket, READ);
  assert_eq!(found(&mut set), [], "nothing has come");
  peer.write_all(&[1]).expect("there is room");
  set.ask(key(0), &socket, Readiness::default());
  assert_eq!(found(&mut set), []);
  set.ask(key(0), &socket, WRITE);
  assert_eq!(found(&mut set), [(key(0), WRITE)]);
}

/// The host gives the number of a closed descriptor to the next one. That one hears nothing of what the old one was
/// asked for, and everything of its own.
#[test]
fn keeps_a_closed_socket_apart_from_the_next_one_with_its_number() {
  let (mut set, _waker) = SocketSet::open().expect("an empty group");
  let (old, _old_peer) = pair();
  let (next, mut peer) = pair();
  set.ask(key(0), &old, READ);
  assert_eq!(found(&mut set), [], "the host waits for the old one");
  set.forget(&old);
  // SAFETY: both descriptors are open. The call closes the old one and gives its number to the next one at once, so
  // `old` owns that from now on.
  let number = unsafe { libc::dup2(next.as_raw_fd(), old.as_raw_fd()) };
  assert_eq!(number, old.as_raw_fd());
  let next = old;
  peer.write_all(&[1]).expect("there is room");
  assert_eq!(found(&mut set), [], "nobody asked for the next one");
  set.ask(key(1), &next, READ);
  assert_eq!(found(&mut set), [(key(1), READ)]);
}

/// `poll` of macOS refuses more than 10,240 sockets. The selector of Pekko has no such limit.
#[cfg(target_vendor = "apple")]
#[test]
fn waits_for_more_sockets_than_one_poll_takes() {
  const PAIRS: u64 = 5_200;
  let mut limit = libc::rlimit { rlim_cur: 0, rlim_max: 0 };
  // SAFETY: the kernel writes one initialized `rlimit`.
  assert_eq!(unsafe { libc::getrlimit(libc::RLIMIT_NOFILE, &raw mut limit) }, 0);
  limit.rlim_cur = limit.rlim_cur.max(2 * PAIRS + 1_000);
  // SAFETY: the kernel reads one initialized `rlimit`. A higher limit takes nothing from another test.
  assert_eq!(unsafe { libc::setrlimit(libc::RLIMIT_NOFILE, &raw const limit) }, 0, "the host allows the descriptors");

  let (mut set, _waker) = SocketSet::open().expect("an empty group");
  let mut pairs: Vec<_> = (0..PAIRS).map(|_| pair()).collect();
  for (number, (one, other)) in (0..).zip(&pairs) {
    set.ask(key(2 * number), one, READ);
    set.ask(key(2 * number + 1), other, WRITE);
  }
  assert_eq!(found(&mut set).len(), pairs.len(), "each second one has room");
  pairs.iter_mut().for_each(|(_, peer)| peer.write_all(&[1]).expect("there is room"));
  let expected: Vec<_> = (0..PAIRS).map(|number| (key(2 * number), READ)).collect();
  assert_eq!(found(&mut set), expected);
}
