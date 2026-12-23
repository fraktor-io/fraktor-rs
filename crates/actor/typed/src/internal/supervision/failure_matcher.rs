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

//! Failure type matching and unified `std`/`no_std` error interception helpers.

use alloc::format;
use core::any::{Any, TypeId};

use fraktor_actor_kernel::kernel::actor::supervision::{ActorError, FailureCause};

use crate::{context::ActorContext, internal::UnstashException, logging::LogLevel};

/// Matches an [`ActorError`] against a concrete Rust error type `E` or any error.
use fraktor_actor_port::execution_host;
#[derive(Clone, Copy)]
pub(crate) struct FailureMatcher {
  target: Option<TypeId>,
  matches_fn: fn(&ActorError) -> bool,
}

impl FailureMatcher {
  /// Matches failures carrying concrete type `E`.
  pub(crate) fn of<E: Any + Send + Sync + 'static>() -> Self {
    Self { target: Some(TypeId::of::<E>()), matches_fn: |error| error.is::<E>() }
  }

  /// Matches any failure (`ActorError` or caught `std` panic payload).
  pub(crate) fn any() -> Self {
    Self { target: None, matches_fn: |_| true }
  }

  /// Returns whether `error`, or the cause of an [`UnstashException`], matches
  /// this supervisor's target type (`Supervision.scala:78-79`).
  pub(crate) fn matches(&self, error: &ActorError) -> bool {
    (self.matches_fn)(UnstashException::unwrap(error))
  }

  /// Returns the target `TypeId`, or `None` when matching any failure.
  pub(crate) const fn target(&self) -> Option<TypeId> {
    self.target
  }

  /// Executes `body` under `execution_host().catch`, converging both `std`
  /// panics and `no_std`/`std` `Err(ActorError)` into a single `Result`.
  pub(crate) fn run_intercepted<R, F>(body: F) -> Result<R, ActorError>
  where
    F: FnOnce() -> Result<R, ActorError>,
  {
    let mut body = Some(body);
    let mut outcome: Option<Result<R, ActorError>> = None;
    let catch_result = execution_host().catch(&mut || {
      if let Some(run) = body.take() {
        outcome = Some(run());
      }
    });
    match catch_result {
      | Ok(()) => outcome.unwrap_or_else(|| Err(ActorError::message("intercepted closure did not run"))),
      | Err(payload) => Err(ActorError::from_panic_payload(payload)),
    }
  }

  /// Logs a failure that `supervisor` handles, at `level` with the
  /// `FailureCause` preserved.
  ///
  /// Mirrors `AbstractSupervisor.log`: the message names the supervisor's
  /// class and the text of the failure, which the logger describes when it
  /// is a panic payload and which is the cause of an [`UnstashException`], and a backoff supervisor passes the `error_count` it
  /// shows in brackets.
  pub(crate) fn log_failure<T: 'static>(
    ctx: &dyn ActorContext<T>,
    logging_enabled: bool,
    level: LogLevel,
    supervisor: &str,
    error_count: Option<u32>,
    error: &ActorError,
  ) {
    if !logging_enabled {
      return;
    }
    let logger = ctx.log();
    let error = UnstashException::unwrap(error);
    let error = logger.describe_failure(error).unwrap_or_else(|| error.clone());
    let count = error_count.map(|count| format!(" [{count}]")).unwrap_or_default();
    let message = format!("Supervisor {supervisor} saw failure{count}: {error}");
    logger.log(level, &message, Some(FailureCause::from(error)), None);
  }
}
