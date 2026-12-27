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

//! One timer waiting in a [`StageTimerRegistry`](super::StageTimerRegistry).

use fraktor_stream_kernel_domain::async_time::TimerCadence;

use super::TimerKey;

/// A scheduled firing of a stage timer, tagged with the generation it was scheduled under.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct ScheduledTimer {
  pub(crate) stage_id: usize,
  pub(crate) key: TimerKey,
  pub(crate) generation: u64,
  pub(crate) deadline: i64,
  pub(crate) cadence: TimerCadence,
  pub(crate) seq: u64,
}

impl ScheduledTimer {
  /// Returns whether the timer is due at `now` on the wrapping nanosecond clock.
  pub(crate) const fn is_due(&self, now: i64) -> bool {
    self.deadline.wrapping_sub(now) <= 0
  }

  /// Returns the firing order key: the earlier deadline first, then the earlier schedule.
  pub(crate) const fn order(&self, now: i64) -> (i64, u64) {
    (self.deadline.wrapping_sub(now), self.seq)
  }

  /// Returns whether this timer belongs to `stage_id`'s `key`.
  pub(crate) fn is_for(&self, stage_id: usize, key: TimerKey) -> bool {
    self.stage_id == stage_id && self.key == key
  }
}
