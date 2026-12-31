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

use std::net::{Ipv4Addr, SocketAddr};
use std::sync::mpsc::{channel, Sender};
use std::sync::{Arc, Mutex};

use fraktor_actor_domain::io::Readiness;
use fraktor_actor_port::io::errors::{IoErrorKind, IoPhase};
use fraktor_actor_port::io::ids::{ChannelKey, OperationId, SelectorId};
use fraktor_actor_port::io::options::SocketOptions;
use fraktor_actor_port::io::requests::{CloseMode, Interest, ListenRequest};
use fraktor_actor_port::io::{IoEvent, IoEventSink};
use socket2::{Domain, Socket, Type};

use super::SelectorLoop;
use crate::io::selector::{Registration, SelectorCore, SocketCell};
use crate::io::sys::{local_address, start_connecting, SocketSet};
use crate::io::tcp;
use crate::io::unix_pair_test::{pair, wait_for};

const KEYS: [ChannelKey; 2] = [ChannelKey::new(SelectorId::new(1), 0, 0), ChannelKey::new(SelectorId::new(1), 1, 0)];

/// Notes how many sockets are open whenever it hears of the end of one, and ends the selector after the last.
struct Receiver {
  core: Arc<SelectorCore>,
  sockets: Vec<SocketCell>,
  ends: Arc<Mutex<Vec<(ChannelKey, usize)>>>,
}

impl IoEventSink for Receiver {
  fn post(&self, event: IoEvent) {
    if let IoEvent::Closed { key } = event {
      let open = self.sockets.iter().filter(|socket| socket.lock().is_some()).count();
      self.ends.lock().expect("no panic").push((key, open));
      if key == KEYS[1] {
        self.core.shut_down();
      }
    }
  }
}

/// The receiver may run for long, so no other socket waits for it.
#[test]
fn closes_every_socket_before_it_tells_of_one() {
  for is_end in [false, true] {
    let (set, waker) = SocketSet::open().expect("an empty group");
    let core = Arc::new(SelectorCore::new(waker));
    let sockets: Vec<_> = KEYS.iter().map(|_| SocketCell::new(pair().0)).collect();
    for (key, socket) in KEYS.iter().zip(&sockets) {
      let started = IoEvent::AcceptWouldBlock { key: *key, op: OperationId::new(0) };
      let place = core.reserve(*key, IoPhase::Bind).expect("a new key");
      place.register(Registration::started(socket.clone(), started)).expect("it is open");
    }
    if is_end {
      core.shut_down();
    } else {
      KEYS.iter().for_each(|key| core.close(*key, CloseMode::Graceful));
    }
    let ends = Arc::default();
    let sink = Receiver { core: Arc::clone(&core), sockets, ends: Arc::clone(&ends) };
    SelectorLoop::new(core, Box::new(sink), set).run();
    assert_eq!(*ends.lock().expect("no panic"), [(KEYS[0], 0), (KEYS[1], 0)], "the end of the selector: {is_end}");
  }
}

/// A sink that hands each event to the test.
struct Told(Sender<IoEvent>);

impl IoEventSink for Told {
  fn post(&self, event: IoEvent) {
    self.0.send(event).expect("the test listens");
  }
}

/// `SelectionHandler.scala:172-180`. What is told of has ended, and the rest goes on.
#[test]
fn tells_of_a_write_before_a_read_and_ends_only_what_is_ready() {
  let (set, waker) = SocketSet::open().expect("an empty group");
  let (sender, told) = channel();
  let mut events = SelectorLoop::new(Arc::new(SelectorCore::new(waker)), Box::new(Told(sender)), set);
  let (key, [first, read, write]) = (KEYS[0], [0, 1, 2].map(OperationId::new));
  let started = IoEvent::AcceptWouldBlock { key, op: first };
  let mut registration = Registration::started(SocketCell::new(pair().0), started);
  (registration.read, registration.write) = (Some(read), Some(write));
  events.registrations.insert(key, registration);

  events.tell(key, Readiness { read: true, write: false });
  assert_eq!(told.try_iter().collect::<Vec<_>>(), [IoEvent::Ready { key, op: read, interest: Interest::Read }]);
  let waits = events.registrations[&key].requests().waits();
  assert_eq!(waits, Readiness { read: false, write: true }, "the write goes on");

  events.registrations.get_mut(&key).expect("it is open").read = Some(read);
  events.tell(key, Readiness { read: true, write: true });
  let ready =
    [(write, Interest::Write), (read, Interest::Read)].map(|(op, interest)| IoEvent::Ready { key, op, interest });
  assert_eq!(told.try_iter().collect::<Vec<_>>(), ready);
  assert!(!events.registrations[&key].requests().waits().is_any(), "both have ended");
}

/// A connection, and the address of its client. The host refuses a connect to it, and nobody else gets the port.
/// macOS does not answer for a socket that is bound and neither listens nor is connected.
fn refusing() -> ([Socket; 2], SocketAddr) {
  let request = ListenRequest { local: (Ipv4Addr::LOCALHOST, 0).into(), backlog: 1, options: SocketOptions::default() };
  let (listener, address) = tcp::listen(&request).expect("it listens");
  let client = Socket::new(Domain::IPV4, Type::STREAM, None).expect("a socket");
  client.set_nonblocking(true).expect("it is open");
  start_connecting(&client, address).expect("it connects");
  wait_for(&listener, Readiness { read: true, write: false });
  let (server, _) = listener.accept().expect("the connection arrives");
  let remote = local_address(&client).expect("it is connected");
  ([client, server], remote)
}

/// `WSAPoll` may hide that a connect has failed. The receiver hears of the failure, and not of the connect that
/// goes on.
#[test]
fn tells_of_a_failed_connect_that_the_wait_did_not_find() {
  let (set, waker) = SocketSet::open().expect("an empty group");
  let core = Arc::new(SelectorCore::new(waker));
  let (_connection, remote) = refusing();
  let (sender, told) = channel();
  let mut events = SelectorLoop::new(core, Box::new(Told(sender)), set);
  for (number, key) in (0..).zip(KEYS) {
    let socket = Socket::new(Domain::IPV4, Type::STREAM, None).expect("a socket");
    socket.set_nonblocking(true).expect("it is open");
    if key == KEYS[1] {
      start_connecting(&socket, remote).expect("the refusal comes later");
      wait_for(&socket, Readiness { read: false, write: true });
    }
    let options = SocketOptions::default();
    let registration = Registration::connecting(SocketCell::new(socket), OperationId::new(number), remote, options);
    events.registrations.insert(key, registration);
  }

  events.look_at_connects();
  events.look_at_connects();

  let failure = told.try_recv().expect("one connect has failed");
  let IoEvent::ConnectFailed { key, op, error } = failure else { panic!("{failure:?} is no failed connect") };
  assert_eq!((key, op, error.kind()), (KEYS[1], OperationId::new(1), IoErrorKind::ConnectionRefused));
  assert!(told.try_recv().is_err(), "the other connect goes on, and nothing is told twice");
}
