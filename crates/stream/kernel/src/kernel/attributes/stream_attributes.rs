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

//! Mandatory stream attributes for Stage 1 (`Attributes.scala`, `reference.conf:16-18`).

use fraktor_stream_kernel_domain::boundary::{InputBufferConfig, InputBufferError};

use super::SubscriptionTimeoutMode;

/// Mandatory stream execution attributes with Pekko v2.0.0 defaults.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct StreamAttributes {
  input_buffer: InputBufferConfig,
  subscription_timeout_mode: SubscriptionTimeoutMode,
  subscription_timeout_millis: u64,
}

impl StreamAttributes {
  /// Default Pekko v2.0.0 settings (`initial = 4`, `max = 16`, `Cancel` timeout mode, `5000ms`).
  ///
  /// # Panics
  /// Panics if the built-in input buffer sizes fail validation.
  #[must_use]
  pub fn defaults() -> Self {
    let Ok(input_buffer) = InputBufferConfig::validate(4, 16) else {
      panic!("default input buffer sizes (4, 16) are valid");
    };
    Self {
      input_buffer,
      subscription_timeout_mode: SubscriptionTimeoutMode::Cancel,
      subscription_timeout_millis: 5_000,
    }
  }

  /// Creates attributes with validated `(initial, max)` input buffer sizes.
  ///
  /// # Errors
  /// Returns an error if the initial size is zero or exceeds the maximum, or the maximum is not a power of two.
  pub fn with_input_buffer(mut self, initial: u32, max: u32) -> Result<Self, InputBufferError> {
    self.input_buffer = InputBufferConfig::validate(initial, max)?;
    Ok(self)
  }

  /// Sets the subscription timeout termination mode.
  #[must_use]
  pub const fn with_subscription_timeout_mode(mut self, mode: SubscriptionTimeoutMode) -> Self {
    self.subscription_timeout_mode = mode;
    self
  }

  /// Sets the subscription timeout duration in milliseconds.
  #[must_use]
  pub const fn with_subscription_timeout_millis(mut self, timeout_millis: u64) -> Self {
    self.subscription_timeout_millis = timeout_millis;
    self
  }

  /// Returns the validated input buffer configuration.
  #[must_use]
  pub const fn input_buffer(&self) -> InputBufferConfig {
    self.input_buffer
  }

  /// Returns the subscription timeout termination mode.
  #[must_use]
  pub const fn subscription_timeout_mode(&self) -> SubscriptionTimeoutMode {
    self.subscription_timeout_mode
  }

  /// Returns the subscription timeout duration in milliseconds.
  #[must_use]
  pub const fn subscription_timeout_millis(&self) -> u64 {
    self.subscription_timeout_millis
  }
}

impl Default for StreamAttributes {
  fn default() -> Self {
    Self::defaults()
  }
}
