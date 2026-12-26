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

//! The events of one connection, from its threads to its stream.

use std::{
  collections::VecDeque,
  sync::{Arc, Mutex, PoisonError},
};

use fraktor_remote_port::tcp::{ConnectionEvent, RemoteTcpObserver};

#[derive(Default)]
struct Events {
  queue: VecDeque<ConnectionEvent>,
  /// The last event is in the queue, or was.
  ended: bool,
}

/// Events in the order in which they happened. Nothing follows the last event of a connection.
pub(super) struct EventQueue {
  events: Mutex<Events>,
  observer: Arc<dyn RemoteTcpObserver>,
}

const fn is_last(event: &ConnectionEvent) -> bool {
  matches!(
    event,
    ConnectionEvent::Closed
      | ConnectionEvent::ConfirmedClosed
      | ConnectionEvent::Aborted
      | ConnectionEvent::ErrorClosed(_)
  )
}

impl EventQueue {
  pub(super) fn new(observer: Arc<dyn RemoteTcpObserver>) -> Self {
    Self { events: Mutex::default(), observer }
  }

  /// Adds `event` and tells the observer, unless the connection has ended.
  pub(super) fn report(&self, event: ConnectionEvent) {
    {
      let mut events = self.events.lock().unwrap_or_else(PoisonError::into_inner);
      if events.ended {
        return;
      }
      events.ended = is_last(&event);
      events.queue.push_back(event);
    }
    self.observer.events_ready();
  }

  pub(super) fn poll(&self) -> Option<ConnectionEvent> {
    self.events.lock().unwrap_or_else(PoisonError::into_inner).queue.pop_front()
  }

  pub(super) fn has_ended(&self) -> bool {
    self.events.lock().unwrap_or_else(PoisonError::into_inner).ended
  }
}
