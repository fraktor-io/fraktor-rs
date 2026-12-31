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

use std::sync::{Arc, Mutex};

use fraktor_actor_port::io::errors::IoPhase;
use fraktor_actor_port::io::ids::{ChannelKey, OperationId, SelectorId};
use fraktor_actor_port::io::requests::CloseMode;
use fraktor_actor_port::io::{IoEvent, IoEventSink};

use super::SelectorLoop;
use crate::io::selector::{Registration, SelectorCore, SocketCell};
use crate::io::sys::wake_pair;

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
    let (wakes, waker) = wake_pair().expect("a pair");
    let core = Arc::new(SelectorCore::new(waker));
    let sockets: Vec<_> = KEYS.iter().map(|_| SocketCell::new(wake_pair().expect("a pair").0)).collect();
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
    SelectorLoop::new(core, Box::new(sink), wakes).run();
    assert_eq!(*ends.lock().expect("no panic"), [(KEYS[0], 0), (KEYS[1], 0)], "the end of the selector: {is_end}");
  }
}
