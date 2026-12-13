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

use alloc::string::String;

use fraktor_actor_port::execution_host;

/// The wall-clock time and the thread a log event records when it is made.
///
/// Mirrors the `timestamp` (`System.currentTimeMillis`) and `thread`
/// (`Thread.currentThread`) that `org.apache.pekko.event.Logging.LogEvent`
/// keeps. Both come from the execution host, which has neither on a target
/// without a clock or threads; the event then records `None`.
#[derive(Clone, Debug)]
pub(crate) struct EventOrigin {
  timestamp: Option<i64>,
  thread_name: Option<String>,
}

impl EventOrigin {
  /// Reads the wall clock and the caller's thread.
  pub(crate) fn now() -> Self {
    let host = execution_host();
    Self { timestamp: host.wall_clock_millis(), thread_name: host.current_thread_name() }
  }

  /// Returns the milliseconds since the Unix epoch the event was made at.
  pub(crate) fn timestamp(&self) -> Option<i64> {
    self.timestamp
  }

  /// Returns the name of the thread the event was made on.
  pub(crate) fn thread_name(&self) -> Option<&str> {
    self.thread_name.as_deref()
  }
}
