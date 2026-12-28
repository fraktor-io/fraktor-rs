// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2015-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Entry point for creating a backoff supervisor actor.

use crate::kernel::actor::Props;
use crate::kernel::pattern::backoff::options::{BackoffOptions, BackoffOptionsError};
use crate::kernel::pattern::{backoff::GetCurrentChild, backoff::GetRestartCount, backoff::Reset};

/// Constructs [`Props`] for backoff supervisor actors and exposes command
/// constructors.
///
/// Mirrors `org.apache.pekko.pattern.BackoffSupervisor`.
pub struct BackoffSupervisor;

impl BackoffSupervisor {
  /// Creates [`Props`] for a backoff supervisor from either
  /// [`BackoffOnStopOptions`](super::options::BackoffOnStopOptions) or
  /// [`BackoffOnFailureOptions`](super::options::BackoffOnFailureOptions).
  ///
  /// # Errors
  ///
  /// Returns a [`BackoffOptionsError`] if the minimum backoff is zero, the
  /// maximum backoff is below it, the random factor is outside 0.0 to 1.0, or
  /// an automatic reset lies outside the minimum to the maximum backoff
  /// (`BackoffOptions.scala:381-386`, `:428-433`).
  pub fn props(options: impl Into<BackoffOptions>) -> Result<Props, BackoffOptionsError> {
    options.into().props()
  }

  /// Returns a [`GetCurrentChild`] command.
  pub fn get_current_child() -> GetCurrentChild {
    GetCurrentChild
  }

  /// Returns a [`Reset`] command.
  pub fn reset() -> Reset {
    Reset
  }

  /// Returns a [`GetRestartCount`] command.
  pub fn get_restart_count() -> GetRestartCount {
    GetRestartCount
  }
}
