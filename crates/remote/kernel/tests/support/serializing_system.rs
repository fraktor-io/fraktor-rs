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

//! An actor system whose shard no one runs, for tests that only serialize.

use std::sync::LazyLock;
use std::time::Instant;
use std::{
  collections::VecDeque,
  sync::{Arc, Mutex},
  time::Duration,
};

use fraktor_actor_kernel::kernel::{
  actor::{actor_system::ActorSystem, setup::ActorSystemSetup},
  executor::ShardBoundary,
  message::Envelope,
  serialization::setup::SerializationSetup,
};
use fraktor_actor_kernel_domain::actor::Address;
use fraktor_remote_kernel::kernel::serialization::ArterySerializationSetup;

#[derive(Default)]
struct TestBoundary {
  queue: Mutex<(bool, VecDeque<Envelope>)>,
}

impl ShardBoundary for TestBoundary {
  fn post(&self, envelope: Envelope) {
    let mut queue = self.queue.lock().expect("boundary lock");
    if !queue.0 {
      queue.1.push_back(envelope);
    }
  }

  fn poll(&self) -> Option<Envelope> {
    self.queue.lock().expect("boundary lock").1.pop_front()
  }

  fn poll_within(&self, _max: Duration) -> Option<Envelope> {
    self.poll()
  }

  fn has_pending(&self) -> bool {
    !self.queue.lock().expect("boundary lock").1.is_empty()
  }

  fn close(&self) {
    self.queue.lock().expect("boundary lock").0 = true;
  }

  fn is_closed(&self) -> bool {
    self.queue.lock().expect("boundary lock").0
  }

  fn monotonic_time(&self) -> Option<Duration> {
    static STARTED: LazyLock<Instant> = LazyLock::new(Instant::now);
    Some(STARTED.elapsed())
  }
}

/// A system with the serializers of remoting, and an address of its own.
pub(crate) fn start_system() -> ActorSystem {
  start_system_with(ActorSystemSetup::empty())
}

/// As [`start_system`], with the serializers and types of `setup` as well.
pub(crate) fn start_system_with(setup: ActorSystemSetup) -> ActorSystem {
  start_system_from(setup, ArterySerializationSetup::with_default_address)
}

/// As [`start_system_with`], with the serializers that `remoting` returns for the address of the system.
pub(crate) fn start_system_from(
  setup: ActorSystemSetup,
  remoting: impl FnOnce(Address) -> SerializationSetup,
) -> ActorSystem {
  let address = Address::with_host_port("pekko", "serializers", "127.0.0.1", 25520);
  let setup = remoting(address).prepend_to(setup);
  ActorSystem::with_setup("serializers", Arc::new(TestBoundary::default()), setup)
}
