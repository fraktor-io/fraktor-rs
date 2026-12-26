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

//! Settings of the restart operators (`RestartSettings`, `RestartSettings.scala:25-92`).

use alloc::boxed::Box;
use core::{fmt, time::Duration};

use super::RestartLogSettings;
use crate::kernel::{error::StreamError, sync::Arc};

type RestartOnFn = dyn Fn(&StreamError) -> bool + Send + Sync;

/// When and how often a restart operator starts the stream it wraps again.
#[derive(Clone)]
pub struct RestartSettings {
  min_backoff: Duration,
  max_backoff: Duration,
  random_factor: f64,
  max_restarts: i32,
  max_restarts_within: Duration,
  log_settings: RestartLogSettings,
  restart_on: Arc<RestartOnFn>,
}

impl RestartSettings {
  /// Waits `min_backoff` before the first restart and twice as long before each further one, up to
  /// `max_backoff`. Up to `random_factor` of a wait is added to it at random; `0.2` adds up to 20%.
  ///
  /// The number of restarts is not limited, and every error leads to a restart.
  #[must_use]
  pub fn new(min_backoff: Duration, max_backoff: Duration, random_factor: f64) -> Self {
    Self {
      min_backoff,
      max_backoff,
      random_factor,
      max_restarts: i32::MAX,
      max_restarts_within: min_backoff,
      log_settings: RestartLogSettings::default(),
      restart_on: Self::shared(|_: &StreamError| true),
    }
  }

  fn shared(restart_on: impl Fn(&StreamError) -> bool + Send + Sync + 'static) -> Arc<RestartOnFn> {
    let boxed: Box<RestartOnFn> = Box::new(restart_on);
    Arc::from(boxed)
  }

  /// Replaces the shortest wait (`withMinBackoff`).
  #[must_use]
  pub const fn with_min_backoff(mut self, min_backoff: Duration) -> Self {
    self.min_backoff = min_backoff;
    self
  }

  /// Replaces the longest wait (`withMaxBackoff`).
  #[must_use]
  pub const fn with_max_backoff(mut self, max_backoff: Duration) -> Self {
    self.max_backoff = max_backoff;
    self
  }

  /// Replaces the random factor (`withRandomFactor`).
  #[must_use]
  pub const fn with_random_factor(mut self, random_factor: f64) -> Self {
    self.random_factor = random_factor;
    self
  }

  /// Limits the restarts to `count`; a wrapped stream that ran longer than `within` starts the count
  /// at zero (`withMaxRestarts`). A negative `count` sets no limit.
  #[must_use]
  pub const fn with_max_restarts(mut self, count: i32, within: Duration) -> Self {
    self.max_restarts = count;
    self.max_restarts_within = within;
    self
  }

  /// Restarts only after the errors for which `restart_on` returns `true` (`withRestartOn`).
  #[must_use]
  pub fn with_restart_on(mut self, restart_on: impl Fn(&StreamError) -> bool + Send + Sync + 'static) -> Self {
    self.restart_on = Self::shared(restart_on);
    self
  }

  /// Replaces the log levels (`withLogSettings`).
  #[must_use]
  pub const fn with_log_settings(mut self, log_settings: RestartLogSettings) -> Self {
    self.log_settings = log_settings;
    self
  }

  /// Returns the shortest wait.
  #[must_use]
  pub const fn min_backoff(&self) -> Duration {
    self.min_backoff
  }

  /// Returns the longest wait.
  #[must_use]
  pub const fn max_backoff(&self) -> Duration {
    self.max_backoff
  }

  /// Returns the random factor.
  #[must_use]
  pub const fn random_factor(&self) -> f64 {
    self.random_factor
  }

  /// Returns the limit of restarts.
  #[must_use]
  pub const fn max_restarts(&self) -> i32 {
    self.max_restarts
  }

  /// Returns how long a wrapped stream has to run to start the count at zero.
  #[must_use]
  pub const fn max_restarts_within(&self) -> Duration {
    self.max_restarts_within
  }

  /// Returns the log levels.
  #[must_use]
  pub const fn log_settings(&self) -> &RestartLogSettings {
    &self.log_settings
  }

  /// Returns whether the wrapped stream is restarted after `error`.
  #[must_use]
  pub fn restarts_on(&self, error: &StreamError) -> bool {
    (self.restart_on)(error)
  }
}

impl fmt::Debug for RestartSettings {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    fmt::Display::fmt(self, f)
  }
}

impl fmt::Display for RestartSettings {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    write!(
      f,
      "RestartSettings(minBackoff={:?},maxBackoff={:?},randomFactor={},maxRestarts={},maxRestartsWithin={:?})",
      self.min_backoff, self.max_backoff, self.random_factor, self.max_restarts, self.max_restarts_within
    )
  }
}
