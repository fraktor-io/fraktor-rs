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
pub(super) struct Events {
  queue: VecDeque<ConnectionEvent>,
  /// No further event from a reader or writer can enter the queue.
  ended: bool,
  abort_pending: bool,
}

/// Events in the order in which they happened. Nothing follows the last event of a connection.
pub(super) struct EventQueue {
  events: Arc<Mutex<Events>>,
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
    Self { events: Arc::default(), observer }
  }

  /// Reserves an abort before the reader and writer wake up. The observer gets
  /// it once both have let go of the socket. Every other event goes out here.
  pub(super) fn report(&self, event: ConnectionEvent) {
    {
      let mut events = self.events.lock().unwrap_or_else(PoisonError::into_inner);
      if events.ended {
        return;
      }
      events.ended = is_last(&event);
      if matches!(event, ConnectionEvent::Aborted) {
        events.abort_pending = true;
        return;
      }
      events.queue.push_back(event);
    }
    self.observer.events_ready();
  }

  pub(super) fn receiver(&self) -> Arc<Mutex<Events>> {
    Arc::clone(&self.events)
  }

  pub(super) fn poll(receiver: &Mutex<Events>) -> Option<ConnectionEvent> {
    receiver.lock().unwrap_or_else(PoisonError::into_inner).queue.pop_front()
  }

  pub(super) fn has_ended(&self) -> bool {
    self.events.lock().unwrap_or_else(PoisonError::into_inner).ended
  }
}

impl Drop for EventQueue {
  fn drop(&mut self) {
    {
      let mut events = self.events.lock().unwrap_or_else(PoisonError::into_inner);
      if !events.abort_pending {
        return;
      }
      events.queue.push_back(ConnectionEvent::Aborted);
    }
    self.observer.events_ready();
  }
}
