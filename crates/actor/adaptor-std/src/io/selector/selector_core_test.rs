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

use std::io::Read;
use std::os::unix::net::UnixDatagram;
use std::{env, fs, process};

use fraktor_actor_port::io::errors::{IoErrorKind, IoPhase};
use fraktor_actor_port::io::ids::{ChannelKey, OperationId, SelectorId};
use fraktor_actor_port::io::requests::Interest;
use fraktor_actor_port::io::IoEvent;
use socket2::Socket;

use super::SelectorCore;
use crate::io::selector::{Command, Registration, SocketCell};
use crate::io::sys::wake_pair;

const KEY: ChannelKey = ChannelKey::new(SelectorId::new(1), 0, 0);

/// Registers one end of a pair as `KEY`.
fn register(core: &SelectorCore) {
  let (socket, _) = wake_pair().expect("a pair");
  let closed = IoEvent::Closed { key: KEY };
  let place = core.reserve(KEY, IoPhase::Bind).expect("the first one");
  place.register(Registration::started(SocketCell::new(socket), closed)).expect("it is open");
}

/// The first wake finds no receiver, as when the host has no buffer left.
#[test]
fn wakes_again_after_a_wake_that_failed() {
  let path = env::temp_dir().join(format!("fraktor-wake-{}", process::id()));
  let receiver = UnixDatagram::bind(&path).expect("a new path");
  receiver.set_nonblocking(true).expect("an open socket");
  let sender = UnixDatagram::unbound().expect("a socket");
  let core = SelectorCore::new(Socket::from(sender.try_clone().expect("a second handle")));
  register(&core);
  sender.connect(&path).expect("the receiver is there");
  fs::remove_file(&path).expect("the path is there");
  assert!(receiver.recv(&mut [0; 8]).is_err(), "the first wake was lost");

  let interest = || Command::SetInterest(KEY, Interest::Read, Some(OperationId::new(1)));
  core.request(KEY, IoPhase::Register, interest()).expect("the socket is open");
  assert_eq!(receiver.recv(&mut [0; 8]).ok(), Some(1), "the next command wakes the thread");
  core.request(KEY, IoPhase::Register, interest()).expect("the socket is open");
  assert!(receiver.recv(&mut [0; 8]).is_err(), "once is enough");
  assert_eq!(core.take_commands().0.len(), 3, "no command was lost");
}

/// The end of the pair wakes the thread, whatever became of the wake.
#[test]
fn lets_go_of_the_waker_when_it_shuts_down() {
  let (mut receiver, waker) = wake_pair().expect("a pair");
  let core = SelectorCore::new(waker);
  register(&core);
  core.shut_down();
  let mut wakes = Vec::new();
  receiver.read_to_end(&mut wakes).expect("the end of the pair");
  assert_eq!(wakes, [1]);
  assert!(core.take_commands().1, "the thread has to end");
}

/// A request that is refused opens no socket, because it is refused before.
#[test]
fn gives_a_place_only_while_it_is_open_and_free() {
  let core = SelectorCore::new(wake_pair().expect("a pair").1);
  let refused = || core.reserve(KEY, IoPhase::Bind).err().map(|error| error.kind());
  let place = core.reserve(KEY, IoPhase::Bind).expect("the first one");
  assert_eq!(refused(), Some(IoErrorKind::Other), "the key is in use");
  drop(place);
  let place = core.reserve(KEY, IoPhase::Bind).expect("the socket did not open");
  core.shut_down();
  assert_eq!(refused(), Some(IoErrorKind::Closed));
  let socket = SocketCell::new(wake_pair().expect("a pair").0);
  let started = Registration::started(socket, IoEvent::Closed { key: KEY });
  assert_eq!(place.register(started).map_err(|error| error.kind()), Err(IoErrorKind::Closed));
  assert!(core.take_commands().0.is_empty());
}
