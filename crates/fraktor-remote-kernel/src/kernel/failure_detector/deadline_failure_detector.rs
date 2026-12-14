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

//! Absolute deadline failure detector (`DeadlineFailureDetector.scala:41-75`).

use core::time::Duration;

use fraktor_remote_port::RemoteClockPort;

use super::{FailureDetector, FailureDetectorError};

/// Failure detector that triggers unavailability when no heartbeat arrives within
/// `heartbeat_interval + acceptable_heartbeat_pause` (`DeadlineFailureDetector.scala:41-75`).
pub struct DeadlineFailureDetector<C: RemoteClockPort> {
  deadline_ms: u64,
  heartbeat_timestamp_ms: u64,
  active: bool,
  clock: C,
}

impl<C: RemoteClockPort> DeadlineFailureDetector<C> {
  /// Constructs a `DeadlineFailureDetector` with an injectable monotonic clock.
  pub fn new(pause: Duration, interval: Duration, clock: C) -> Result<Self, FailureDetectorError> {
    if interval.is_zero() {
      return Err(FailureDetectorError::NonPositiveHeartbeatInterval);
    }
    let pause_ms = u64::try_from(pause.as_millis()).unwrap_or(u64::MAX);
    let interval_ms = u64::try_from(interval.as_millis()).unwrap_or(u64::MAX);
    Ok(Self { deadline_ms: pause_ms.saturating_add(interval_ms), heartbeat_timestamp_ms: 0, active: false, clock })
  }

  fn now_ms(&self) -> u64 {
    self.clock.now_nanos() / 1_000_000
  }
}

impl<C: RemoteClockPort> FailureDetector for DeadlineFailureDetector<C> {
  fn is_available(&self) -> bool {
    !self.active || self.now_ms().saturating_sub(self.heartbeat_timestamp_ms) < self.deadline_ms
  }

  fn is_monitoring(&self) -> bool {
    self.active
  }

  fn heartbeat(&mut self) {
    self.heartbeat_timestamp_ms = self.now_ms();
    self.active = true;
  }
}
