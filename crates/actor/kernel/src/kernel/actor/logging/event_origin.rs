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

//! When and on which thread a log event was made.

use core::time::Duration;

mod event_thread;
mod event_time;

pub(crate) use event_thread::context_tag;
pub use event_thread::EventThread;
pub(crate) use event_time::uptime_text;
use event_time::EventTime;

/// The time and the thread a log event records when it is made.
///
/// Mirrors the `timestamp` (`System.currentTimeMillis`) and `thread`
/// (`Thread.currentThread`) that `org.apache.pekko.event.Logging.LogEvent`
/// keeps (`event/Logging.scala:742-747`). Both come from the execution host.
/// On a target without a wall clock the event records the time of the host's
/// monotonic clock, and on one without thread names the execution context.
/// Each is kept apart from the value of Pekko's it stands in for. What the
/// host cannot tell at all stays `None`.
#[derive(Clone, Debug)]
pub struct EventOrigin {
  time: Option<EventTime>,
  thread: Option<EventThread>,
}

impl EventOrigin {
  /// Reads the clock and the caller's thread.
  #[must_use]
  pub fn now() -> Self {
    Self { time: EventTime::now(), thread: EventThread::current() }
  }

  /// Returns the milliseconds since the Unix epoch the event was made at, or
  /// `None` when the host has no wall clock.
  #[must_use]
  pub const fn timestamp(&self) -> Option<i64> {
    match self.time {
      | Some(EventTime::WallClock(millis)) => Some(millis),
      | Some(EventTime::Uptime(_)) | None => None,
    }
  }

  /// Returns the time of the host's monotonic clock the event was made at, or
  /// `None` when the event has a [`timestamp`](Self::timestamp) or the host has
  /// no clock.
  #[must_use]
  pub const fn uptime(&self) -> Option<Duration> {
    match self.time {
      | Some(EventTime::Uptime(uptime)) => Some(uptime),
      | Some(EventTime::WallClock(_)) | None => None,
    }
  }

  /// Returns the name of the thread the event was made on, or `None` when the
  /// host cannot name it.
  #[must_use]
  pub fn thread_name(&self) -> Option<&str> {
    match &self.thread {
      | Some(EventThread::Named(name)) => Some(name),
      | Some(EventThread::Context(_)) | None => None,
    }
  }

  /// Returns the id of the execution context the event was made in, or `None`
  /// when the event has a [`thread_name`](Self::thread_name) or the host cannot
  /// tell contexts apart.
  #[must_use]
  pub const fn context_id(&self) -> Option<usize> {
    match self.thread {
      | Some(EventThread::Context(id)) => Some(id),
      | Some(EventThread::Named(_)) | None => None,
    }
  }
}
