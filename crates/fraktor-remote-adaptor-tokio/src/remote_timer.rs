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

//! Tokio timer table implementing [`RemoteTimerPort`].

use std::collections::BTreeMap;
use std::time::Duration;

use fraktor_remote_port::{RemoteTimerPort, TimerKey};
use tokio::time::Instant;

/// Tracks scheduled remote kernel timers against Tokio's [`Instant`].
#[derive(Debug, Default)]
pub struct TokioRemoteTimer(BTreeMap<TimerKey, (Instant, Option<Duration>)>);

impl TokioRemoteTimer {
  /// Creates an empty timer table.
  #[must_use]
  pub fn new() -> Self {
    Self(BTreeMap::new())
  }
  /// Returns the earliest scheduled deadline, if any timer is active.
  #[must_use]
  pub fn next_deadline(&self) -> Option<Instant> {
    self.0.values().map(|&(deadline, _)| deadline).min()
  }
  /// Polls due timers, rescheduling fixed-delay entries and removing one-shot entries.
  #[must_use]
  pub fn poll_due(&mut self, now: Instant) -> Vec<TimerKey> {
    let due: Vec<TimerKey> = self.0.iter().filter_map(|(&k, &(d, _))| (d <= now).then_some(k)).collect();
    for &key in &due {
      if let Some((_, Some(iv))) = self.0.remove(&key) {
        self.0.insert(key, (now + iv, Some(iv)));
      }
    }
    due
  }
}

impl RemoteTimerPort for TokioRemoteTimer {
  fn schedule_once(&mut self, key: TimerKey, delay: Duration) {
    self.0.insert(key, (Instant::now() + delay, None));
  }
  fn schedule_with_fixed_delay(&mut self, key: TimerKey, interval: Duration) {
    self.0.insert(key, (Instant::now() + interval, Some(interval)));
  }
  fn cancel(&mut self, key: TimerKey) {
    self.0.remove(&key);
  }
}
