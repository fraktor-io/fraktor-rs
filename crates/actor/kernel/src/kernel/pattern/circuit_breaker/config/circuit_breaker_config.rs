// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! The fields of a named circuit breaker configuration section.

use alloc::collections::BTreeSet;
use alloc::string::String;
use core::time::Duration;

/// An override in the typed equivalent of Pekko's `pekko.circuit-breaker`.
///
/// Each omitted field inherits its value from the `default` section and then
/// Pekko's reference defaults (`reference.conf:1454-1493`). This is the input
/// to [`CircuitBreakersConfig`](super::CircuitBreakersConfig).
#[derive(Clone, Debug, Default, PartialEq)]
pub struct CircuitBreakerConfig {
  /// The number of failures that opens this breaker (`max-failures`).
  pub max_failures: Option<i32>,
  /// The time a call may take (`call-timeout`), read in whole milliseconds.
  pub call_timeout: Option<Duration>,
  /// The delay before allowing a probe (`reset-timeout`), in whole milliseconds.
  pub reset_timeout: Option<Duration>,
  /// The cap for increasing the reset delay (`max-reset-timeout`), in whole milliseconds.
  pub max_reset_timeout: Option<Duration>,
  /// The multiplier used when increasing the reset delay (`exponential-backoff`).
  pub exponential_backoff: Option<f64>,
  /// The jitter applied to backoff (`random-factor`).
  pub random_factor: Option<f64>,
  /// The full concrete names of errors that the breaker treats as successes
  /// (`exception-allowlist`). Use `core::any::type_name::<E>()` for a Rust
  /// error type or [`CircuitBreakerFailureError::TIMEOUT_CLASS`](crate::kernel::pattern::circuit_breaker::error::CircuitBreakerFailureError::TIMEOUT_CLASS)
  /// for the breaker's own timer. An empty set replaces any inherited allowlist.
  pub exception_allowlist: Option<BTreeSet<String>>,
}
