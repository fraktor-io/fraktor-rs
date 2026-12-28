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

//! The way of the events from the connection task to the stream.

use std::thread;

use fraktor_stream_port::{
  tcp::TcpConnectionEvent,
  {IoErrorKind, PortIoError},
};
use tokio::sync::mpsc::UnboundedSender;

/// Queues events and wakes the stream for each. A stream that has not heard of an end hears of one
/// when the reporter is dropped, as `Terminated` tells it in Pekko (`TcpStages.scala:390`).
pub(super) struct EventReporter {
  events: UnboundedSender<TcpConnectionEvent>,
  on_events: Box<dyn Fn() + Send>,
  has_ended: bool,
}

impl EventReporter {
  pub(super) const fn new(events: UnboundedSender<TcpConnectionEvent>, on_events: Box<dyn Fn() + Send>) -> Self {
    Self { events, on_events, has_ended: false }
  }

  pub(super) fn report(&self, event: TcpConnectionEvent) {
    if self.events.send(event).is_ok() {
      (self.on_events)();
    }
  }

  /// Reports the last event.
  pub(super) fn end(mut self, event: TcpConnectionEvent) {
    self.has_ended = true;
    self.report(event);
  }
}

impl Drop for EventReporter {
  fn drop(&mut self) {
    // A wake-up that panicked is not called again while it unwinds.
    if !self.has_ended && !thread::panicking() {
      let reason = "the task of the connection has terminated";
      self.report(TcpConnectionEvent::ErrorClosed(PortIoError::new(IoErrorKind::Closed, reason)));
    }
  }
}
