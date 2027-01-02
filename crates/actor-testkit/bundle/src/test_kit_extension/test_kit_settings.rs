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

//! The settings that `TestKitExtension` exposes to a test.

use core::time::Duration;
use std::time::Instant;

use fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem;
use fraktor_actor_kernel::kernel::timing::timeout::Timeout;

use crate::test_kit_extension::TestTimeFactor;

#[cfg(test)]
#[path = "test_kit_settings_test.rs"]
mod tests;

// Defaults from `testkit/src/main/resources/reference.conf` in Pekko v1.7.1.
const SINGLE_EXPECT_DEFAULT_TIMEOUT: Duration = Duration::from_secs(3);
const EXPECT_NO_MESSAGE_DEFAULT_TIMEOUT: Duration = Duration::from_millis(100);
const TEST_EVENT_FILTER_LEEWAY: Duration = Duration::from_secs(3);
const DEFAULT_TIMEOUT: Duration = Duration::from_secs(5);

/// The values that `org.apache.pekko.testkit.TestKitSettings` reads from
/// configuration.
///
/// Decision E of G0b holds the reference.conf defaults as constants and builds
/// no configuration system. The values therefore do not depend on the actor
/// system yet, but the constructor takes one so that the call sites mirror
/// `TestKitExtension(system)` and keep a single entry point for both
/// `DefaultTimeout` and `FraktorSpec::test_kit_settings`.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct TestKitSettings {
  test_time_factor: TestTimeFactor,
  single_expect_default_timeout: Duration,
  expect_no_message_default_timeout: Duration,
  test_event_filter_leeway: Duration,
  default_timeout: Timeout,
}

impl TestKitSettings {
  /// Returns the settings for the given actor system, with the time factor
  /// that `FRAKTOR_TEST_TIME_FACTOR` names, or `1.0` when the variable is
  /// unset.
  ///
  /// # Panics
  ///
  /// Panics when `FRAKTOR_TEST_TIME_FACTOR` is set to a value that is not a
  /// finite, strictly positive number.
  pub fn from_system(_system: &ActorSystem) -> Self {
    Self::with_time_factor(TestTimeFactor::from_env())
  }

  /// Returns the settings with `factor` as `fraktor.test.timefactor`.
  ///
  pub(crate) fn with_time_factor(test_time_factor: TestTimeFactor) -> Self {
    Self {
      test_time_factor,
      single_expect_default_timeout: SINGLE_EXPECT_DEFAULT_TIMEOUT,
      expect_no_message_default_timeout: EXPECT_NO_MESSAGE_DEFAULT_TIMEOUT,
      test_event_filter_leeway: TEST_EVENT_FILTER_LEEWAY,
      default_timeout: Timeout::new(DEFAULT_TIMEOUT),
    }
  }

  /// Returns `fraktor.test.timefactor`.
  pub fn test_time_factor(&self) -> f64 {
    self.test_time_factor.value()
  }

  /// Returns `fraktor.test.single-expect-default`.
  pub fn single_expect_default_timeout(&self) -> Duration {
    self.single_expect_default_timeout
  }

  /// Returns `fraktor.test.expect-no-message-default`.
  pub fn expect_no_message_default_timeout(&self) -> Duration {
    self.expect_no_message_default_timeout
  }

  /// Returns `fraktor.test.filter-leeway`.
  pub fn test_event_filter_leeway(&self) -> Duration {
    self.test_event_filter_leeway
  }

  /// Returns the dilated leeway of the event filters, or the plain one when a
  /// clock cannot reach the end of the dilated one.
  pub(crate) fn dilated_event_filter_leeway(&self) -> Duration {
    let dilated = self.dilated(self.test_event_filter_leeway);
    Instant::now().checked_add(dilated).map_or(self.test_event_filter_leeway, |_| dilated)
  }

  /// Returns `fraktor.test.default-timeout`, the implicit timeout of
  /// `DefaultTimeout`.
  pub fn default_timeout(&self) -> Timeout {
    self.default_timeout
  }

  /// Multiplies `duration` by `fraktor.test.timefactor`.
  ///
  /// Mirrors `org.apache.pekko.testkit.TestKitSettings.dilated`, used by the
  /// test kit to scale every waiting time.
  pub fn dilated(&self, duration: Duration) -> Duration {
    self.test_time_factor.dilated(duration)
  }
}
