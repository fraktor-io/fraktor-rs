// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2019-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! A logging test kit armed for one `expect`, with the events it still
//! waits for.

use std::{
  sync::atomic::{AtomicI64, Ordering},
  time::Duration,
};

use crate::{
  logging_test_kit::{LoggingEvent, LoggingTestKit},
  system_driver::SystemDriver,
};

/// A logging test kit armed for one `expect`.
///
/// Mirrors the `todo` of `LoggingTestKitImpl`: it starts at the expected
/// occurrences and counts down with each accepted event, below zero for an
/// excess event. Pekko keeps the count on the test kit and resets it when
/// `expect` ends; the port keeps it on the armed copy, so an `expect` never
/// sees the count of another.
pub(crate) struct ArmedFilter {
  kit: LoggingTestKit,
  todo: AtomicI64,
}

impl ArmedFilter {
  /// Arms `kit` with its expected occurrences.
  pub(crate) fn new(kit: LoggingTestKit) -> Self {
    let todo = i64::try_from(kit.occurrences()).unwrap_or(i64::MAX);
    Self { kit, todo: AtomicI64::new(todo) }
  }

  /// Returns the test kit this filter was armed with.
  pub(crate) const fn kit(&self) -> &LoggingTestKit {
    &self.kit
  }

  /// Returns how many events are still expected; below zero, how many excess
  /// events arrived.
  pub(crate) fn todo(&self) -> i64 {
    self.todo.load(Ordering::Acquire)
  }

  fn unlimited(&self) -> bool {
    self.kit.occurrences() == LoggingTestKit::UNLIMITED_OCCURRENCES
  }

  /// Counts `event` when the test kit accepts it, and returns whether it did.
  ///
  /// Mirrors `LoggingTestKitImpl.apply`.
  pub(crate) fn apply(&self, event: &LoggingEvent) -> bool {
    if !self.kit.matches(event) {
      return false;
    }
    if !self.unlimited() {
      self.todo.fetch_sub(1, Ordering::AcqRel);
    }
    true
  }

  /// Delivers the system's messages until every expected event has arrived
  /// or `max` has passed, and returns whether the count was met exactly.
  ///
  /// Mirrors `LoggingTestKitImpl.awaitDone`.
  pub(crate) fn await_done(&self, driver: &SystemDriver, max: Duration) -> bool {
    if !self.unlimited() && self.todo() > 0 {
      driver.run_until(max, || self.todo() <= 0);
    }
    self.unlimited() || self.todo() == 0
  }

  /// With every expected event arrived, delivers the system's messages for
  /// `max` or until an excess event arrives, and returns whether none did.
  ///
  /// Mirrors `LoggingTestKitImpl.awaitNoExcess`.
  pub(crate) fn await_no_excess(&self, driver: &SystemDriver, max: Duration) -> bool {
    if self.todo() == 0 {
      !driver.run_until(max, || self.todo() < 0)
    } else {
      self.todo() > 0
    }
  }
}
