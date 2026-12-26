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

//! The failure an actor raises when it cannot finish its initialization.

use alloc::string::String;
use core::{error, fmt};

use crate::kernel::actor::actor_ref::ActorRef;
use crate::kernel::actor::supervision::ActorError;

/// The failure of an actor that could not finish its initialization.
///
/// Mirrors `org.apache.pekko.actor.ActorInitializationException`
/// (`actor/Actor.scala:191-213`). An actor that initializes itself over several
/// messages returns it from `receive`, as `Eventsourced` throws it when
/// `RecoveryCompleted` fails (`Eventsourced.scala:795-803`). The parent's
/// decider then sees [`FailureKind::Initialization`](crate::kernel::actor::supervision::FailureKind::Initialization),
/// which the default decider answers with `Stop`.
///
/// Its text starts with the path of the actor, if it names one
/// (`Actor.scala:203-204`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ActorInitializationError {
  actor: Option<ActorRef>,
  message: String,
  cause: Option<ActorError>,
}

impl ActorInitializationError {
  /// Creates the error with `message`, without an actor and a cause.
  #[must_use]
  pub const fn new(message: String) -> Self {
    Self { actor: None, message, cause: None }
  }

  /// Creates the error of `actor` with `message`, raised for `cause`.
  ///
  /// [`ActorRef::no_sender`] is Pekko's `null`, and so no actor.
  #[must_use]
  pub fn from_parts(actor: Option<ActorRef>, message: String, cause: Option<ActorError>) -> Self {
    Self { actor: actor.filter(|actor| !actor.is_no_sender()), message, cause }
  }

  /// Returns the actor that could not finish its initialization (Pekko's
  /// `getActor`).
  #[must_use]
  pub const fn actor(&self) -> Option<&ActorRef> {
    self.actor.as_ref()
  }

  /// Returns the failure that this one was raised for (Pekko's `getCause`).
  #[must_use]
  pub const fn cause(&self) -> Option<&ActorError> {
    self.cause.as_ref()
  }

  /// Returns this error as a hook raises it, with its cause as the cause of the
  /// failure.
  pub(crate) fn into_raised(self) -> ActorError {
    match self.cause.clone() {
      | Some(cause) => ActorError::from(self).with_cause(cause),
      | None => ActorError::from(self),
    }
  }
}

impl fmt::Display for ActorInitializationError {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    if let Some(actor) = &self.actor {
      write!(formatter, "{}: ", actor.path())?;
    }
    formatter.write_str(&self.message)
  }
}

impl error::Error for ActorInitializationError {
  fn source(&self) -> Option<&(dyn error::Error + 'static)> {
    self.cause.as_ref()?.as_error().map(|cause| cause as &(dyn error::Error + 'static))
  }
}
