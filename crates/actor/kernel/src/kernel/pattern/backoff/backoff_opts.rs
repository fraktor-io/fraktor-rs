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

//! Entry points for building backoff supervisor options.

use alloc::string::String;
use core::time::Duration;

use crate::kernel::actor::Props;
use crate::kernel::pattern::backoff::options::{BackoffOnFailureOptions, BackoffOnStopOptions};

/// Factory for [`BackoffOnStopOptions`] and [`BackoffOnFailureOptions`].
///
/// Mirrors `org.apache.pekko.pattern.BackoffOpts`.
pub struct BackoffOpts;

impl BackoffOpts {
  /// Creates options for a backoff supervisor that restarts the child when it
  /// stops.
  pub fn on_stop(
    child_props: Props,
    child_name: impl Into<String>,
    min_backoff: Duration,
    max_backoff: Duration,
    random_factor: f64,
  ) -> BackoffOnStopOptions {
    BackoffOnStopOptions::new(child_props, child_name.into(), min_backoff, max_backoff, random_factor)
  }

  /// Creates options for a backoff supervisor that restarts the child on
  /// failure when the supervisor strategy returns `Directive::Restart`.
  pub fn on_failure(
    child_props: Props,
    child_name: impl Into<String>,
    min_backoff: Duration,
    max_backoff: Duration,
    random_factor: f64,
  ) -> BackoffOnFailureOptions {
    BackoffOnFailureOptions::new(child_props, child_name.into(), min_backoff, max_backoff, random_factor)
  }
}
