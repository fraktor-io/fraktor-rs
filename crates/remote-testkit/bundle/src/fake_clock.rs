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

//! Shared deterministic monotonic clock implementing [`RemoteClockPort`].

use std::{
  sync::{Arc, Mutex},
  time::Duration,
};

use fraktor_remote_port::RemoteClockPort;

/// Deterministic monotonic clock backed by a shared handle (`Arc<Mutex<u64>>`).
///
/// Cloning a `FakeClock` shares the same underlying timestamp so tests can pass one handle to a
/// production type and advance time through the other without test-only accessors.
#[derive(Debug, Clone, Default)]
pub struct FakeClock {
  now_nanos: Arc<Mutex<u64>>,
}

impl FakeClock {
  /// Constructs a `FakeClock` initialized to `initial_nanos`.
  #[must_use]
  pub fn new(initial_nanos: u64) -> Self {
    Self { now_nanos: Arc::new(Mutex::new(initial_nanos)) }
  }

  /// Returns the current timestamp in nanoseconds.
  #[must_use]
  pub fn now_nanos(&self) -> u64 {
    *self.now_nanos.lock().unwrap_or_else(|poisoned| poisoned.into_inner())
  }

  /// Sets the clock timestamp to `nanos`.
  pub fn set_nanos(&self, nanos: u64) {
    let mut guard = self.now_nanos.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
    *guard = nanos;
  }

  /// Advances the clock by `delta_nanos`, saturating at `u64::MAX`.
  pub fn advance_nanos(&self, delta_nanos: u64) {
    let mut guard = self.now_nanos.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
    *guard = guard.saturating_add(delta_nanos);
  }

  /// Advances the clock by `delta`, saturating at `u64::MAX`.
  pub fn advance(&self, delta: Duration) {
    let delta_nanos = u64::try_from(delta.as_nanos()).unwrap_or(u64::MAX);
    self.advance_nanos(delta_nanos);
  }
}

impl RemoteClockPort for FakeClock {
  fn now_nanos(&self) -> u64 {
    Self::now_nanos(self)
  }
}
