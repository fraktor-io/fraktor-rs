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

//! Configuration parameters for `ReliableDeliverySupervisor`.

/// Timing and buffer-capacity configuration for `ReliableDeliverySupervisor`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SupervisorConfig {
  /// Maximum number of unacknowledged system messages retained in the resend buffer.
  pub resend_buffer_capacity: usize,
  /// Maximum number of outstanding system messages forwarded per resend wave.
  pub sys_resend_limit: usize,
  /// Retry gate closed duration in milliseconds.
  pub retry_gate_closed_for_ms: u64,
  /// Initial system message delivery bailout timeout in milliseconds.
  pub initial_sys_msg_delivery_timeout_ms: u64,
  /// Silent-system quarantine timeout in milliseconds (`0` disables idle quarantine).
  pub quarantine_silent_system_timeout_ms: u64,
  /// System message resend interval in milliseconds.
  pub sys_resend_timeout_ms: u64,
}

impl SupervisorConfig {
  /// Creates a configuration with explicit resend capacity and window limit, using Pekko defaults
  /// for timeouts.
  #[must_use]
  pub const fn new(resend_buffer_capacity: usize, sys_resend_limit: usize) -> Self {
    Self {
      resend_buffer_capacity,
      sys_resend_limit,
      retry_gate_closed_for_ms: 5_000,
      initial_sys_msg_delivery_timeout_ms: 180_000,
      quarantine_silent_system_timeout_ms: 432_000_000,
      sys_resend_timeout_ms: 2_000,
    }
  }
}
