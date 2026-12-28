// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2017-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! The timeouts of the typed test kit.

use std::time::Duration;

#[cfg(test)]
#[path = "test_kit_settings_test.rs"]
mod tests;

// Stands in for the `pekko.actor.testkit.typed.timefactor` that a Pekko build
// raises through a system property on a slow machine.
use std::env;
const TIME_FACTOR_ENV: &str = "FRAKTOR_TEST_TIME_FACTOR";

/// The timeouts the typed test kit waits with.
///
/// Mirrors `org.apache.pekko.actor.testkit.typed.TestKitSettings` with the
/// values of its `reference.conf`: every timeout is dilated by the time
/// factor.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct TestKitSettings {
  time_factor: f64,
  single_expect_default: Duration,
  expect_no_message_default: Duration,
  default_timeout: Duration,
  system_shutdown_default: Duration,
  throw_on_shutdown_timeout: bool,
  filter_leeway: Duration,
}

impl TestKitSettings {
  /// Returns the settings of `reference.conf`, with the time factor that
  /// `FRAKTOR_TEST_TIME_FACTOR` names, or `1.0` when the variable is unset.
  ///
  /// # Panics
  ///
  /// Panics when `FRAKTOR_TEST_TIME_FACTOR` is set to a value that is not a
  /// finite, strictly positive number.
  pub fn new() -> Self {
    Self::with_time_factor(Self::time_factor_from_env_value(env::var(TIME_FACTOR_ENV).ok().as_deref()))
  }

  fn time_factor_from_env_value(value: Option<&str>) -> f64 {
    match value {
      | None => 1.0,
      | Some(text) => {
        let factor = text
          .trim()
          .parse::<f64>()
          .unwrap_or_else(|_| panic!("{TIME_FACTOR_ENV} must be a finite positive number, was {text:?}"));
        assert!(factor.is_finite() && factor > 0.0, "{TIME_FACTOR_ENV} must be a finite positive number, was {text:?}");
        factor
      },
    }
  }

  /// Returns the settings that dilate every timeout by `time_factor`.
  ///
  /// Mirrors `pekko.actor.testkit.typed.timefactor`.
  ///
  /// # Panics
  ///
  /// Panics when `time_factor` is not finite and strictly positive.
  pub const fn with_time_factor(time_factor: f64) -> Self {
    assert!(time_factor > 0.0 && time_factor < f64::INFINITY, "the time factor must be a finite positive number");
    Self {
      time_factor,
      single_expect_default: Duration::from_secs(3),
      expect_no_message_default: Duration::from_millis(100),
      default_timeout: Duration::from_secs(5),
      system_shutdown_default: Duration::from_secs(10),
      throw_on_shutdown_timeout: true,
      filter_leeway: Duration::from_secs(3),
    }
  }

  /// Returns a copy of these settings with `single-expect-default` set to
  /// `timeout` (before dilation).
  ///
  /// Mirrors `pekko.actor.testkit.typed.single-expect-default`.
  pub const fn with_single_expect_default_timeout(mut self, timeout: Duration) -> Self {
    self.single_expect_default = timeout;
    self
  }

  /// Returns a copy of these settings with `expect-no-message-default` set to
  /// `timeout` (before dilation).
  ///
  /// Mirrors `pekko.actor.testkit.typed.expect-no-message-default`.
  pub const fn with_expect_no_message_default_timeout(mut self, timeout: Duration) -> Self {
    self.expect_no_message_default = timeout;
    self
  }

  /// Returns a copy of these settings with `default-timeout` set to `timeout`
  /// (before dilation).
  ///
  /// Mirrors `pekko.actor.testkit.typed.default-timeout`.
  pub const fn with_default_timeout(mut self, timeout: Duration) -> Self {
    self.default_timeout = timeout;
    self
  }

  /// Returns a copy of these settings with `system-shutdown-default` set to
  /// `timeout` (before dilation).
  ///
  /// Mirrors `pekko.actor.testkit.typed.system-shutdown-default`.
  pub const fn with_default_actor_system_shutdown_timeout(mut self, timeout: Duration) -> Self {
    self.system_shutdown_default = timeout;
    self
  }

  /// Returns a copy of these settings with `throw-on-shutdown-timeout` set to
  /// `throw_on_shutdown_timeout`.
  ///
  /// Mirrors `pekko.actor.testkit.typed.throw-on-shutdown-timeout`
  /// (`TestKitUtils.scala:93-102`): when `false`, a shutdown timeout prints
  /// the timeout failure and actor tree instead of panicking.
  pub const fn with_throw_on_shutdown_timeout(mut self, throw_on_shutdown_timeout: bool) -> Self {
    self.throw_on_shutdown_timeout = throw_on_shutdown_timeout;
    self
  }

  /// Returns a copy of these settings with `filter-leeway` set to
  /// `filter_leeway` (before dilation).
  ///
  /// Mirrors `pekko.actor.testkit.typed.filter-leeway`.
  pub const fn with_filter_leeway(mut self, filter_leeway: Duration) -> Self {
    self.filter_leeway = filter_leeway;
    self
  }

  /// Returns the time factor.
  pub const fn time_factor(&self) -> f64 {
    self.time_factor
  }

  /// Returns `duration` scaled by the time factor, saturating to
  /// [`Duration::MAX`] on overflow.
  ///
  /// Mirrors `TestKitSettings.dilated`.
  pub fn dilated(&self, duration: Duration) -> Duration {
    if duration.is_zero() {
      return Duration::ZERO;
    }
    Duration::try_from_secs_f64(duration.as_secs_f64() * self.time_factor).unwrap_or(Duration::MAX)
  }

  /// Returns how long an expectation waits by default (`single-expect-default`).
  pub fn single_expect_default_timeout(&self) -> Duration {
    self.dilated(self.single_expect_default)
  }

  /// Returns how long `expect_no_message` waits by default
  /// (`expect-no-message-default`).
  pub fn expect_no_message_default_timeout(&self) -> Duration {
    self.dilated(self.expect_no_message_default)
  }

  /// Returns how long `LoggingTestKit::expect` waits for the events it
  /// expects (`filter-leeway`).
  pub fn filter_leeway(&self) -> Duration {
    self.dilated(self.filter_leeway)
  }

  /// Returns how long the test kit waits for its guardian (`default-timeout`).
  pub fn default_timeout(&self) -> Duration {
    self.dilated(self.default_timeout)
  }

  /// Returns how long shutting the test kit down waits for its system
  /// (`system-shutdown-default`).
  pub fn default_actor_system_shutdown_timeout(&self) -> Duration {
    self.dilated(self.system_shutdown_default)
  }

  /// Returns whether a shutdown that times out panics (`true`) or prints a
  /// timeout diagnostic with the actor tree (`false`)
  /// (`throw-on-shutdown-timeout`, `TestKitUtils.scala:93-102`).
  pub const fn throw_on_shutdown_timeout(&self) -> bool {
    self.throw_on_shutdown_timeout
  }
}

impl Default for TestKitSettings {
  fn default() -> Self {
    Self::new()
  }
}
