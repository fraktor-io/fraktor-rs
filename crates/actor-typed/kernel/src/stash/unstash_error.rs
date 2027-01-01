// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2018-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! The failure of a behavior while an unstash hands it a message.

use alloc::{format, string::String};
use core::{error::Error, fmt};

use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
use fraktor_actor_port::{execution_host, PanicPayload};

use crate::{behavior::Behavior, context::ActorContext, internal::supervision::FailureMatcher, stash::CaughtFailure};

/// A failure, and the behavior that failed while an unstash handed it a
/// message.
///
/// Mirrors `UnstashException` (`StashBufferImpl.scala:270-295`). Each unstash
/// adds one layer. A supervisor, its log, and the actor adapter each look
/// below one layer only, so a failure two unstashes deep shows them the inner
/// layer. The behavior itself stays with the actor context. It gets
/// `PreRestart` or `PostStop` past everything around the unstash.
///
/// Pekko's class is `private[pekko]`, and a user reaches the failure below with
/// `Throwable.getCause`, as here with [`ActorError::cause`].
#[derive(Debug)]
pub(crate) struct UnstashError {
  cause: ActorError,
  behavior: String,
}

impl UnstashError {
  /// Runs `body`, in which `behavior` handles an unstashed message, and adds
  /// one layer to its failure, also to a panic.
  ///
  /// The system describes a panic payload here, because the text of the layer
  /// holds the text of its cause and the kernel does not look below a layer.
  pub(crate) fn wrapping<T: 'static, R>(
    ctx: &mut dyn ActorContext<T>,
    behavior: &Behavior<T>,
    body: impl FnOnce(&mut dyn ActorContext<T>) -> Result<R, ActorError>,
  ) -> Result<R, ActorError> {
    FailureMatcher::run_intercepted(|| body(ctx)).map_err(|cause| {
      let cause = ctx.log().describe_failure(&cause).unwrap_or(cause);
      ActorError::from(Self { cause: cause.clone(), behavior: format!("{behavior:?}") }).with_cause(cause)
    })
  }

  /// Returns the failure below one layer, or `error` when it has none.
  ///
  /// Mirrors `UnstashException.unwrap`.
  pub(crate) fn unwrap(error: &ActorError) -> &ActorError {
    error.downcast_ref::<Self>().map_or(error, |layer| &layer.cause)
  }

  /// Returns whether `error` left an unstash, as an `UnstashException` does.
  pub(crate) fn is_around(error: &ActorError) -> bool {
    error.is::<Self>()
  }

  /// Runs `body`, in which the behavior of an actor handles one input, and
  /// takes one layer off its failure.
  ///
  /// Mirrors `ActorAdapter.handleUnstashException`
  /// (`ActorAdapter.scala:156-166`). A panic with anything else goes on as it
  /// is.
  ///
  /// The kernel catches a panic as well, but reports the payload as it is, so
  /// the layer has to come off here.
  pub(crate) fn unwrapping(body: impl FnOnce() -> Result<(), ActorError>) -> Result<(), ActorError> {
    Self::catching(body).map_err(Self::unwrap_caught)
  }

  /// Runs `body` as [`Self::unwrapping`] does, and leaves its failure for the
  /// caller to look at.
  pub(crate) fn catching(body: impl FnOnce() -> Result<(), ActorError>) -> Result<(), CaughtFailure> {
    let (mut body, mut outcome) = (Some(body), None);
    let caught = execution_host().catch(&mut || {
      if let Some(run) = body.take() {
        outcome = Some(run());
      }
    });
    Self::caught(caught, outcome)
  }

  /// Tells how a body ended. It is apart from [`Self::catching`], which is compiled for each body.
  fn caught(caught: Result<(), PanicPayload>, outcome: Option<Result<(), ActorError>>) -> Result<(), CaughtFailure> {
    match caught {
      | Ok(()) => match outcome {
        | Some(returned) => returned.map_err(CaughtFailure::Returned),
        | None => Err(CaughtFailure::Returned(ActorError::message("intercepted closure did not run"))),
      },
      | Err(payload) => Err(CaughtFailure::Panicked(payload)),
    }
  }

  /// Takes one layer off `failure`, or raises it again when it is a panic with
  /// anything else.
  #[cold]
  pub(crate) fn unwrap_caught(failure: CaughtFailure) -> ActorError {
    let error = match failure {
      | CaughtFailure::Returned(error) => error,
      | CaughtFailure::Panicked(payload) => match payload.downcast::<ActorError>() {
        | Ok(error) if error.is::<Self>() => *error,
        | Ok(error) => execution_host().resume(error),
        | Err(payload) => execution_host().resume(payload),
      },
    };
    Self::unwrap(&error).clone()
  }
}

impl fmt::Display for UnstashError {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    write!(formatter, "[{}: {}] when unstashing in [{}]", self.cause.cause_type(), self.cause, self.behavior)
  }
}

impl Error for UnstashError {
  /// Returns the failure below when it is an [`Error`] or has a cause; a bare
  /// panic payload is neither.
  fn source(&self) -> Option<&(dyn Error + 'static)> {
    self.cause.as_source()
  }
}
