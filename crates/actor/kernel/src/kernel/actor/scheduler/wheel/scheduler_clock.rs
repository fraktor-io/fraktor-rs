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

//! Fixed monotonic clock wrapper for
//! [`LightArrayRevolverScheduler`](super::super::LightArrayRevolverScheduler).

use alloc::boxed::Box;
use core::time::Duration;

use crate::kernel::executor::ShardBoundary;
use crate::kernel::sync::Arc;
use fraktor_actor_port::Clock;

/// The clock a scheduler reads.
#[derive(Clone)]
enum ClockBase {
  Standalone(Arc<dyn Clock>),
  System(Arc<dyn ShardBoundary>),
}

/// The scheduler's fixed clock: either an explicit `ClockSetup` clock or its base.
#[derive(Clone)]
pub(crate) struct SchedulerClock {
  base: ClockBase,
  installed: Option<Arc<dyn Clock>>,
}

impl Clock for SchedulerClock {
  fn monotonic(&self) -> Duration {
    self.now()
  }
}

impl SchedulerClock {
  fn new(base: ClockBase, installed: Option<Arc<dyn Clock>>) -> Self {
    Self { base, installed }
  }

  /// Creates a scheduler clock backed by a standalone [`Clock`].
  pub(crate) fn standalone(clock: Arc<dyn Clock>) -> Self {
    Self::new(ClockBase::Standalone(clock), None)
  }

  /// Creates a scheduler clock backed by an actor system's [`ShardBoundary`]
  /// with an optional explicit [`Clock`].
  pub(crate) fn system_with_clock(boundary: Arc<dyn ShardBoundary>, installed: Option<Arc<dyn Clock>>) -> Self {
    Self::new(ClockBase::System(boundary), installed)
  }

  /// Returns whether this clock is backed by an actor system boundary.
  pub(crate) fn is_system(&self) -> bool {
    matches!(self.base, ClockBase::System(_))
  }

  /// Returns whether this clock reads a caller-supplied clock rather than the
  /// shard boundary's default monotonic clock.
  pub(crate) fn has_custom_clock(&self) -> bool {
    self.installed.is_some() || !self.is_system()
  }

  /// Reads the current clock sample.
  pub(crate) fn now(&self) -> Duration {
    match &self.installed {
      | Some(clock) => clock.monotonic(),
      | None => self.base_now(),
    }
  }

  /// Reads the current clock sample in nanoseconds.
  pub(crate) fn sample_nanos(&self) -> i64 {
    self.now().as_nanos() as i64
  }

  /// Reads the base monotonic clock without any installed replacement.
  pub(crate) fn base_now(&self) -> Duration {
    match &self.base {
      | ClockBase::Standalone(clock) => clock.monotonic(),
      | ClockBase::System(boundary) => boundary.monotonic_time().unwrap_or(Duration::ZERO),
    }
  }

  /// Wakes the system boundary when a task is scheduled.
  pub(crate) fn notify_scheduled(&self) {
    if let ClockBase::System(boundary) = &self.base {
      if let Some(signal) = boundary.wake_signal() {
        signal.notify();
      }
    }
  }

  /// Returns whether a monotonic clock is available.
  pub(crate) fn has_clock(&self) -> bool {
    self.installed.is_some()
      || match &self.base {
        | ClockBase::Standalone(_) => true,
        | ClockBase::System(boundary) => boundary.monotonic_time().is_some(),
      }
  }

  /// Shares the clock used for timers.
  pub(crate) fn monotonic_clock(&self) -> Option<Arc<dyn Clock>> {
    self.has_clock().then(|| Arc::from(Box::new(self.clone()) as Box<dyn Clock>))
  }
}
