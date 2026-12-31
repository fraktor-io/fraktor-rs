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

//! When a log event was made.

use alloc::format;
use alloc::string::String;
use core::time::Duration;

use fraktor_actor_port::execution_host;

use crate::kernel::execution_host::wait_time;

/// The time a log event records when it is made.
///
/// The two kinds of time stay apart, since an uptime is no time since the
/// Unix epoch.
#[derive(Clone, Copy, Debug)]
pub(crate) enum EventTime {
  /// Milliseconds since the Unix epoch, Pekko's `System.currentTimeMillis`.
  WallClock(i64),
  /// The time of the host's monotonic clock.
  Uptime(Duration),
}

impl EventTime {
  /// Reads the wall clock of the host, or its monotonic clock where it has no
  /// wall clock.
  pub(crate) fn now() -> Option<Self> {
    execution_host().wall_clock_millis().map(Self::WallClock).or_else(|| wait_time().map(Self::Uptime))
  }
}

/// Writes `uptime` as `+<seconds>.<milliseconds>`, such as `+12.345`. The sign
/// tells it from a time of day.
pub(crate) fn uptime_text(uptime: Duration) -> String {
  format!("+{}.{:03}", uptime.as_secs(), uptime.subsec_millis())
}
