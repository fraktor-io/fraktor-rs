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

//! Deterministic fake timer implementing [`RemoteTimerPort`].

use std::{collections::BTreeMap, time::Duration};

use fraktor_remote_port::{RemoteTimerPort, TimerKey};

use crate::FakeClock;

/// Deterministic timer scheduler driven by a shared [`FakeClock`].
///
/// Timers fire in deterministic [`TimerKey`] order when [`FakeTimer::fire_due`] is called. A
/// fixed-delay timer whose next deadline would overflow `u64::MAX` is not requeued.
#[derive(Debug, Clone)]
pub struct FakeTimer {
  clock: FakeClock,
  timers: BTreeMap<TimerKey, (u64, Option<u64>)>,
}

impl FakeTimer {
  /// Constructs an empty `FakeTimer` reading timestamps from `clock`.
  #[must_use]
  pub const fn new(clock: FakeClock) -> Self {
    Self { clock, timers: BTreeMap::new() }
  }

  /// Fires and returns all timers whose deadline is at or before `clock.now_nanos()`.
  ///
  /// Fixed-delay timers are requeued for `now + interval` unless that addition saturates
  /// (`checked_add` returns `None`), in which case they are not requeued.
  pub fn fire_due(&mut self) -> Vec<TimerKey> {
    let now = self.clock.now_nanos();
    let due: Vec<(TimerKey, Option<u64>)> = self
      .timers
      .iter()
      .filter_map(|(&key, &(deadline, fixed_delay))| (deadline <= now).then_some((key, fixed_delay)))
      .collect();
    let mut fired = Vec::with_capacity(due.len());
    for (key, fixed_delay) in due {
      self.timers.remove(&key);
      if let Some(interval_nanos) = fixed_delay {
        if let Some(next_deadline) = now.checked_add(interval_nanos) {
          self.timers.insert(key, (next_deadline, Some(interval_nanos)));
        }
      }
      fired.push(key);
    }
    fired
  }

  /// Returns `true` if `key` currently has a scheduled timer.
  #[must_use]
  pub fn is_scheduled(&self, key: TimerKey) -> bool {
    self.timers.contains_key(&key)
  }

  /// Returns the scheduled deadline in nanoseconds for `key`, if any.
  #[must_use]
  pub fn next_deadline_nanos(&self, key: TimerKey) -> Option<u64> {
    self.timers.get(&key).map(|&(deadline, _)| deadline)
  }

  /// Returns the number of currently scheduled timers.
  #[must_use]
  pub fn pending_count(&self) -> usize {
    self.timers.len()
  }
}

impl RemoteTimerPort for FakeTimer {
  fn schedule_once(&mut self, key: TimerKey, delay: Duration) {
    let delay_nanos = u64::try_from(delay.as_nanos()).unwrap_or(u64::MAX);
    let deadline = self.clock.now_nanos().saturating_add(delay_nanos);
    self.timers.insert(key, (deadline, None));
  }

  fn schedule_with_fixed_delay(&mut self, key: TimerKey, interval: Duration) {
    let exact_interval = u64::try_from(interval.as_nanos()).ok();
    let deadline = self.clock.now_nanos().saturating_add(exact_interval.unwrap_or(u64::MAX));
    self.timers.insert(key, (deadline, exact_interval));
  }

  fn cancel(&mut self, key: TimerKey) {
    self.timers.remove(&key);
  }
}
