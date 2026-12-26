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

//! The combined error of the checks an actor creation runs.

use core::any::{Any, TypeId};
use core::fmt;

use super::ConfigurationException;
use super::IllegalStateException;
use super::InvalidActorNameException;
use super::UnsupportedOperationException;
use crate::kernel::actor::actor_system::RejectedExecutionException;
use core::error;

/// The ways starting an actor can be refused, as one error.
///
/// Pekko throws all of them from the same `actorOf` call: the name checks
/// raise `InvalidActorNameException`, a defunct parent or system raises
/// `IllegalStateException`, the configuration checks raise
/// `ConfigurationException`, and a system created with a guardian of its own
/// raises `UnsupportedOperationException` for a top-level actor created from
/// outside. The port's combined entry points
/// ([`ActorSystem::try_actor_of`](crate::kernel::actor::actor_system::ActorSystem::try_actor_of)
/// and [`ActorSystem::actor_of_named`](crate::kernel::actor::actor_system::ActorSystem::actor_of_named))
/// return this one error so a caller matches a single value.
#[derive(Clone, PartialEq, Eq)]
pub enum ActorCreationError {
  /// The name failed the name checks.
  InvalidName(InvalidActorNameException),
  /// The parent or the system is terminating or terminated.
  IllegalState(IllegalStateException),
  /// The configuration failed verification.
  Configuration(ConfigurationException),
  /// The system was created with a guardian of its own, which alone creates
  /// the top-level actors.
  UnsupportedOperation(UnsupportedOperationException),
  /// The dispatcher's executor rejected scheduling the new actor twice
  /// (`Dispatcher.scala:146-171`, `actor/dungeon/Dispatch.scala:130-134`).
  RejectedExecution(RejectedExecutionException),
}

impl ActorCreationError {
  /// Returns whether the refusal is an instance of `T`.
  ///
  /// Mirrors Pekko's `e match { case _: T => ... }` for the one error a
  /// combined creation entry returns: a caller that previously narrowed a
  /// concrete `InvalidActorNameException` or `IllegalStateException` through
  /// its `is` keeps the same expression on the combined error. The check looks
  /// inside the variant, so a configuration refusal is not mistaken for a name
  /// or state refusal, and the name and state refusals are not mistaken for
  /// each other.
  pub fn is<T: Any>(&self) -> bool {
    match self {
      | ActorCreationError::InvalidName(error) => error.is::<T>(),
      | ActorCreationError::IllegalState(error) => error.is::<T>(),
      | ActorCreationError::Configuration(_) => TypeId::of::<T>() == TypeId::of::<ConfigurationException>(),
      | ActorCreationError::UnsupportedOperation(error) => error.is::<T>(),
      | ActorCreationError::RejectedExecution(_) => TypeId::of::<T>() == TypeId::of::<RejectedExecutionException>(),
    }
  }
}

impl fmt::Display for ActorCreationError {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    match self {
      | ActorCreationError::InvalidName(error) => write!(formatter, "{error}"),
      | ActorCreationError::IllegalState(error) => write!(formatter, "{error}"),
      | ActorCreationError::Configuration(error) => write!(formatter, "{error}"),
      | ActorCreationError::UnsupportedOperation(error) => write!(formatter, "{error}"),
      | ActorCreationError::RejectedExecution(error) => write!(formatter, "{error}"),
    }
  }
}

impl fmt::Debug for ActorCreationError {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    match self {
      | ActorCreationError::InvalidName(error) => write!(formatter, "{error:?}"),
      | ActorCreationError::IllegalState(error) => write!(formatter, "{error:?}"),
      | ActorCreationError::Configuration(error) => write!(formatter, "{error:?}"),
      | ActorCreationError::UnsupportedOperation(error) => write!(formatter, "{error:?}"),
      | ActorCreationError::RejectedExecution(error) => write!(formatter, "{error:?}"),
    }
  }
}

impl error::Error for ActorCreationError {
  fn source(&self) -> Option<&(dyn error::Error + 'static)> {
    match self {
      | ActorCreationError::InvalidName(error) => error.source(),
      | ActorCreationError::IllegalState(error) => error.source(),
      | ActorCreationError::Configuration(error) => error.source(),
      | ActorCreationError::UnsupportedOperation(error) => error.source(),
      | ActorCreationError::RejectedExecution(error) => error.source(),
    }
  }
}

impl From<InvalidActorNameException> for ActorCreationError {
  fn from(error: InvalidActorNameException) -> Self {
    ActorCreationError::InvalidName(error)
  }
}

impl From<IllegalStateException> for ActorCreationError {
  fn from(error: IllegalStateException) -> Self {
    ActorCreationError::IllegalState(error)
  }
}

impl From<ConfigurationException> for ActorCreationError {
  fn from(error: ConfigurationException) -> Self {
    ActorCreationError::Configuration(error)
  }
}

impl From<UnsupportedOperationException> for ActorCreationError {
  fn from(error: UnsupportedOperationException) -> Self {
    ActorCreationError::UnsupportedOperation(error)
  }
}

impl From<RejectedExecutionException> for ActorCreationError {
  fn from(error: RejectedExecutionException) -> Self {
    ActorCreationError::RejectedExecution(error)
  }
}
