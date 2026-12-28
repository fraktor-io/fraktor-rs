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

//! Builder returned by [`Behaviors::supervise`](crate::behavior::Behaviors::supervise).

use core::any::Any;

use crate::{
  behavior::{supervisor_strategy::StrategyKind, Behavior, Behaviors, SupervisorStrategy},
  internal::supervision::{FailureMatcher, RestartSupervisor, ResumeSupervisor, StopSupervisor},
};

/// Wraps a [`Behavior`] so that failures of a selected type are handled by a
/// [`SupervisorStrategy`].
///
/// Mirrors `org.apache.pekko.actor.typed.scaladsl.Behaviors.Supervise`.
pub struct Supervise<T: Send + 'static> {
  wrapped: Behavior<T>,
}

impl<T: Send + 'static> Supervise<T> {
  pub(crate) const fn new(wrapped: Behavior<T>) -> Self {
    Self { wrapped }
  }

  /// Applies `strategy` when the wrapped behavior fails with concrete type `E`
  /// (via `Err(ActorError)` in both `std` and `no_std`, or a `std` panic
  /// payload of type `E`).
  ///
  /// # Panics
  ///
  /// Panics for `same`, `unhandled`, or a mutable behavior supplied directly.
  /// Construct mutable state inside [`Behaviors::setup`] so each restart gets a fresh instance.
  #[must_use]
  pub fn on_failure<E: Any + Send + Sync + 'static>(self, strategy: impl Into<SupervisorStrategy>) -> Behavior<T> {
    self.apply_matcher(FailureMatcher::of::<E>(), strategy.into())
  }

  /// Applies `strategy` to any failure (`ActorError` or caught `std` panic),
  /// mirroring Pekko's default `onFailure[Throwable]`.
  ///
  /// # Panics
  ///
  /// Panics for `same`, `unhandled`, or a mutable behavior supplied directly.
  /// Construct mutable state inside [`Behaviors::setup`] so each restart gets a fresh instance.
  #[must_use]
  pub fn on_failure_any(self, strategy: impl Into<SupervisorStrategy>) -> Behavior<T> {
    self.apply_matcher(FailureMatcher::any(), strategy.into())
  }

  fn apply_matcher(self, matcher: FailureMatcher, strategy: SupervisorStrategy) -> Behavior<T> {
    let wrapped = self.wrapped.validate_as_initial();
    assert!(
      !wrapped.is_stateful(),
      "Construct a mutable behavior inside Behaviors::setup so that a restart creates a fresh instance"
    );
    match strategy.into_kind() {
      | StrategyKind::Stop { logging_enabled, log_level } => {
        Behaviors::intercept(move || StopSupervisor::new(matcher, logging_enabled, log_level), wrapped)
      },
      | StrategyKind::Resume { logging_enabled, log_level } => {
        Behaviors::intercept(move || ResumeSupervisor::new(matcher, logging_enabled, log_level), wrapped)
      },
      | StrategyKind::Restart(restart) => {
        let initial = wrapped.clone();
        Behaviors::intercept(move || RestartSupervisor::restart(initial.clone(), matcher, &restart), wrapped)
      },
      | StrategyKind::Backoff(backoff) => {
        let initial = wrapped.clone();
        Behaviors::intercept(move || RestartSupervisor::backoff(initial.clone(), matcher, &backoff), wrapped)
      },
    }
  }
}
