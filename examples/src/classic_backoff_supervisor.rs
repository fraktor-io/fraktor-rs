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

//! Classic `BackoffSupervisor` configurations and supervised `Echo` child actor.

mod echo;
mod my_exception;

use std::time::Duration;

use fraktor_actor_kernel::kernel::{
  actor::{
    supervision::{Directive, RestartLimit, RestartWindow, SupervisorStrategy},
    Props,
  },
  pattern::backoff::{options::BackoffOptionsError, BackoffOpts, BackoffSupervisor},
};

pub use echo::Echo;
pub use my_exception::MyException;

/// Name assigned to the supervised child actor, matching Pekko's `"myEcho"`.
pub const CHILD_NAME: &str = "myEcho";
/// Initial backoff delay before restarting the child (`3s`).
pub const MIN_BACKOFF: Duration = Duration::from_secs(3);
/// Maximum backoff delay cap (`30s`).
pub const MAX_BACKOFF: Duration = Duration::from_secs(30);
/// Random jitter factor applied to backoff delays (`0.2`).
pub const RANDOM_FACTOR: f64 = 0.2;
/// Auto-reset window for `#backoff-custom-fail` (`10s`).
pub const AUTO_RESET_AFTER: Duration = Duration::from_secs(10);

/// Returns [`Props`] for the supervised [`Echo`] child actor.
#[must_use]
pub fn echo_props() -> Props {
  Props::new(Echo::default)
}

/// Returns [`Props`] for `#backoff-stop`: restarts the child after it stops.
///
/// # Errors
///
/// Returns a [`BackoffOptionsError`] if the backoff options are invalid.
pub fn backoff_stop_props() -> Result<Props, BackoffOptionsError> {
  BackoffSupervisor::props(BackoffOpts::on_stop(echo_props(), CHILD_NAME, MIN_BACKOFF, MAX_BACKOFF, RANDOM_FACTOR))
}

/// Returns [`Props`] for `#backoff-fail`: restarts the child after a failure.
///
/// # Errors
///
/// Returns a [`BackoffOptionsError`] if the backoff options are invalid.
pub fn backoff_fail_props() -> Result<Props, BackoffOptionsError> {
  BackoffSupervisor::props(BackoffOpts::on_failure(echo_props(), CHILD_NAME, MIN_BACKOFF, MAX_BACKOFF, RANDOM_FACTOR))
}

/// Returns [`Props`] for `#backoff-custom-stop`: `on_stop` with manual reset and the default
/// stopping supervision strategy.
///
/// # Errors
///
/// Returns a [`BackoffOptionsError`] if the backoff options are invalid.
pub fn backoff_custom_stop_props() -> Result<Props, BackoffOptionsError> {
  BackoffSupervisor::props(
    BackoffOpts::on_stop(echo_props(), CHILD_NAME, MIN_BACKOFF, MAX_BACKOFF, RANDOM_FACTOR)
      .with_manual_reset()
      .with_default_stopping_strategy(),
  )
}

/// Returns [`Props`] for `#backoff-custom-fail`: `on_failure` with a 10-second auto-reset and a
/// `OneForOneStrategy` that restarts [`MyException`] and escalates all other failures.
///
/// # Errors
///
/// Returns a [`BackoffOptionsError`] if the backoff options are invalid.
pub fn backoff_custom_fail_props() -> Result<Props, BackoffOptionsError> {
  let strategy = SupervisorStrategy::one_for_one_with_window(RestartLimit::unlimited(), RestartWindow::Unbounded)
    .with_decider(|_, cause| if cause.is::<MyException>() { Directive::Restart } else { Directive::Escalate });
  BackoffSupervisor::props(
    BackoffOpts::on_failure(echo_props(), CHILD_NAME, MIN_BACKOFF, MAX_BACKOFF, RANDOM_FACTOR)
      .with_auto_reset(AUTO_RESET_AFTER)
      .with_supervisor_strategy(strategy),
  )
}
