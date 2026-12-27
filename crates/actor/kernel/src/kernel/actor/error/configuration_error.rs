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

//! The error raised when a configuration fails verification.

use alloc::boxed::Box;
use alloc::string::String;
use core::fmt;

use crate::kernel::actor::supervision::{CauseReadBusy, ErrorCause};
use core::error;

/// The error for a configuration that fails verification when an actor
/// is created.
///
/// Mirrors `org.apache.pekko.ConfigurationException`, which
/// `LocalActorRefProvider.actorOf` and the `RoutedActorRef` constructor
/// throw when a dispatcher is not configured or a router head would run
/// on a balancing dispatcher.
///
/// When creating an actor's queue fails, the value the queue factory threw is
/// kept as the cause, as Pekko's `ConfigurationException(message, e)` keeps
/// it (`ActorRefProvider.scala:720-725`).
#[derive(Clone)]
pub struct ConfigurationError {
  cause: String,
  source: Option<Box<ConfigurationError>>,
  thrown: Option<ErrorCause>,
}

impl ConfigurationError {
  /// Creates the error with its message.
  pub fn new(message: String) -> Self {
    Self { cause: message, source: None, thrown: None }
  }

  /// Creates the error with its message and inner cause.
  pub fn with_source(message: String, source: ConfigurationError) -> Self {
    Self { cause: message, source: Some(Box::new(source)), thrown: None }
  }

  /// Creates the error with its message and the value a failed creation threw.
  pub(crate) fn with_thrown(message: String, thrown: ErrorCause) -> Self {
    Self { cause: message, source: None, thrown: Some(thrown) }
  }

  /// Calls `f` with the value the failed creation threw when it has type `T`.
  ///
  /// Mirrors `getCause` on the exception Pekko throws when creating the
  /// mailbox fails. The answers are those of
  /// [`Error::with_cause_ref`](crate::kernel::actor::logging::Error::with_cause_ref):
  /// `Ok(None)` for no value or a value of another type, `Err(CauseReadBusy)`
  /// while another call holds the value, and `Ok(Some(r))` otherwise.
  ///
  /// # Errors
  ///
  /// Returns [`CauseReadBusy`] when the value has type `T` and another call
  /// holds it.
  pub fn with_cause_ref<T: 'static, R>(&self, f: impl FnOnce(&T) -> R) -> Result<Option<R>, CauseReadBusy> {
    match &self.thrown {
      | Some(thrown) => thrown.with_ref::<T, R>(f),
      | None => Ok(None),
    }
  }
}

impl PartialEq for ConfigurationError {
  fn eq(&self, other: &Self) -> bool {
    let same_thrown = match (&self.thrown, &other.thrown) {
      | (None, None) => true,
      | (Some(left), Some(right)) => left.same_value(right),
      | _ => false,
    };
    self.cause == other.cause && self.source == other.source && same_thrown
  }
}

impl Eq for ConfigurationError {}

impl fmt::Display for ConfigurationError {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    formatter.write_str(&self.cause)
  }
}

impl fmt::Debug for ConfigurationError {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    match &self.source {
      | None => formatter.debug_tuple("ConfigurationError").field(&self.cause).finish(),
      | Some(source) => formatter.debug_tuple("ConfigurationError").field(&self.cause).field(source).finish(),
    }
  }
}

impl error::Error for ConfigurationError {
  fn source(&self) -> Option<&(dyn error::Error + 'static)> {
    self.source.as_deref().map(|source| source as &(dyn error::Error + 'static))
  }
}
