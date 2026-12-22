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

use alloc::vec::Vec;
use std::collections::VecDeque;
use std::sync::Arc;
use std::sync::Mutex;
use std::time::Duration;

use crate::kernel::actor::actor_path::ActorPath;
use crate::kernel::actor::actor_ref::ActorRef;
use crate::kernel::event::EventClass;
use crate::kernel::event::EventStreamBus;
use crate::kernel::executor::ShardBoundary;
use crate::kernel::message::Envelope;

struct QueueBoundary {
  queue: Mutex<VecDeque<Envelope>>,
}

impl EventStreamBus {
  /// Returns the subscribers an event of `class` reaches, in order.
  pub(crate) fn recipients(&self, class: EventClass) -> Vec<ActorRef> {
    self.state.with(|state| state.recipients_of(class))
  }
}

impl QueueBoundary {
  fn new() -> Self {
    Self { queue: Mutex::new(VecDeque::new()) }
  }

  fn len(&self) -> usize {
    self.queue.lock().unwrap().len()
  }
}

impl ShardBoundary for QueueBoundary {
  fn post(&self, envelope: Envelope) {
    self.queue.lock().unwrap().push_back(envelope);
  }

  fn poll(&self) -> Option<Envelope> {
    self.queue.lock().unwrap().pop_front()
  }

  fn poll_within(&self, _max: Duration) -> Option<Envelope> {
    self.poll()
  }

  fn has_pending(&self) -> bool {
    !self.queue.lock().unwrap().is_empty()
  }

  fn close(&self) {}
}

fn subscriber(boundary: Arc<dyn ShardBoundary>, path: &str) -> ActorRef {
  let path = ActorPath::from_string(path).expect("the subscriber path parses");
  ActorRef::new(0, 0, Arc::new(path), boundary)
}

// The forwarder must keep reaching its subscribers only while the subscription
// table is alive. A dropped table is the state the forwarder hits when the
// stream is gone, and the weak handle must turn that into a silent no-op
// instead of a panic or a delivery. Both halves are observed on the same
// weak handle so a handle that never delivers cannot pass the pair.
#[test]
fn a_weak_handle_delivers_while_the_table_is_alive_and_stays_silent_after_it_is_dropped() {
  let boundary = Arc::new(QueueBoundary::new());
  let bus = EventStreamBus::new();
  let weak = bus.downgrade();
  let target = subscriber(Arc::clone(&boundary) as Arc<dyn ShardBoundary>, "pekko://weak-handle/sys/user/probe");
  bus.subscribe(Some(target), EventClass::any());

  weak.publish(42_u32);
  assert_eq!(boundary.len(), 1, "the weak handle delivers exactly one envelope while the table is alive");

  drop(bus);

  let delivered_before = boundary.len();
  weak.publish(43_u32);
  assert_eq!(boundary.len(), delivered_before, "a delivery through the weak handle is dropped once the table is gone");
}

#[test]
fn an_upgraded_handle_keeps_the_table_alive_only_until_it_is_dropped() {
  let boundary = Arc::new(QueueBoundary::new());
  let bus = EventStreamBus::new();
  let weak = bus.downgrade();
  let target = subscriber(Arc::clone(&boundary) as Arc<dyn ShardBoundary>, "pekko://upgraded-handle/sys/user/probe");
  bus.subscribe(Some(target), EventClass::any());
  let upgraded = weak.upgrade().expect("the table is alive");

  drop(bus);
  upgraded.publish(42_u32);
  assert_eq!(boundary.len(), 1, "the promoted handle publishes through the original subscription table");

  drop(upgraded);
  assert!(weak.upgrade().is_none(), "no strong owner remains after the promoted handle is dropped");
}
