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

//! The verdict on the time between two heartbeats (`PhiAccrualFailureDetector.scala:152-180`).

/// What becomes of the interval that ends with a heartbeat.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum HeartbeatIntervalVerdict {
  /// The resource was unavailable, so the interval stays out of the history.
  Excluded,
  /// The interval enters the history.
  Recorded,
  /// The interval enters the history, and a warning says that it is growing too large.
  RecordedWithWarning,
}

impl HeartbeatIntervalVerdict {
  /// Judges an interval of `interval_ms`.
  ///
  /// `available` says whether the resource was available when the heartbeat came, and `has_event_stream`
  /// whether the detector can publish a warning. It warns from two thirds of `acceptable_pause_ms` on.
  /// As in Pekko, the pause is divided in whole milliseconds before it is multiplied.
  #[must_use]
  pub const fn of(available: bool, has_event_stream: bool, interval_ms: u64, acceptable_pause_ms: u128) -> Self {
    if !available {
      Self::Excluded
    } else if has_event_stream && interval_ms as u128 >= acceptable_pause_ms / 3 * 2 {
      Self::RecordedWithWarning
    } else {
      Self::Recorded
    }
  }
}
