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
  deadline_nanos: u128,
  heartbeat_timestamp_nanos: u64,
  active: bool,
  clock: C,
}

impl<C: RemoteClockPort> DeadlineFailureDetector<C> {
  /// Constructs a `DeadlineFailureDetector` with an injectable monotonic clock.
  ///
  /// # Errors
  ///
  /// Returns [`FailureDetectorError::NonPositiveHeartbeatInterval`] if `interval` is zero.
  pub fn new(pause: Duration, interval: Duration, clock: C) -> Result<Self, FailureDetectorError> {
    if interval.is_zero() {
      return Err(FailureDetectorError::NonPositiveHeartbeatInterval);
    }
    let deadline_nanos = pause.as_nanos().saturating_add(interval.as_nanos());
    Ok(Self { deadline_nanos, heartbeat_timestamp_nanos: 0, active: false, clock })
  }
}

impl<C: RemoteClockPort> FailureDetector for DeadlineFailureDetector<C> {
  fn is_available(&self) -> bool {
    !self.active
      || u128::from(self.clock.now_nanos().saturating_sub(self.heartbeat_timestamp_nanos)) < self.deadline_nanos
  }

  fn is_monitoring(&self) -> bool {
    self.active
  }

  fn heartbeat(&mut self) {
    self.heartbeat_timestamp_nanos = self.clock.now_nanos();
    self.active = true;
  }
}
