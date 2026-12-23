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
use fraktor_actor_port::execution_host;

use crate::{behavior::Behavior, context::ActorContext, internal::supervision::FailureMatcher};

/// A failure, and the behavior that failed while an unstash handed it a
/// message.
///
/// Mirrors `UnstashException` (`StashBufferImpl.scala:270-295`). Each unstash
/// adds one layer. A supervisor, its log, and the actor adapter each look
/// below one layer only, so a failure two unstashes deep shows them the inner
/// layer. The behavior itself stays with the actor context, which signals
/// `PreRestart` or `PostStop` to it.
///
/// Pekko's class is `private[pekko]`, and `Throwable.getCause` reaches the
/// failure below. An [`ActorError`] has no such method, so the type is public:
/// name it in [`ActorError::downcast_ref`] or in
/// [`FailureCause::with_ref`](fraktor_actor_kernel::kernel::actor::supervision::FailureCause::with_ref)
/// and read [`cause`](Self::cause).
#[derive(Debug)]
pub struct UnstashException {
  cause: ActorError,
  behavior: String,
}

impl UnstashException {
  /// Returns the failure below this layer, which is another
  /// [`UnstashException`] when the behavior failed inside an unstash of its
  /// own.
  ///
  /// Mirrors `UnstashException.getCause`.
  pub fn cause(&self) -> &ActorError {
    &self.cause
  }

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
      ActorError::from(Self { cause, behavior: format!("{behavior:?}") })
    })
  }

  /// Returns the failure below one layer, or `error` when it has none.
  ///
  /// Mirrors `UnstashException.unwrap`.
  pub(crate) fn unwrap(error: &ActorError) -> &ActorError {
    error.downcast_ref::<Self>().map_or(error, Self::cause)
  }

  /// Runs `body`, in which the behavior of an actor handles one input, and
  /// takes one layer off its failure.
  ///
  /// Mirrors `ActorAdapter.handleUnstashException`
  /// (`ActorAdapter.scala:156-166`). A panic with anything else goes on as it
  /// is.
  pub(crate) fn unwrapping<R>(body: impl FnOnce() -> Result<R, ActorError>) -> Result<R, ActorError> {
    let (mut body, mut outcome) = (Some(body), None);
    let caught = execution_host().catch(&mut || outcome = body.take().map(|run| run()));
    let error = match (caught, outcome) {
      | (Ok(()), Some(Ok(value))) => return Ok(value),
      | (Ok(()), Some(Err(error))) => error,
      | (Ok(()), None) => ActorError::message("intercepted closure did not run"),
      | (Err(payload), _) => match payload.downcast::<ActorError>() {
        | Ok(error) if error.is::<Self>() => *error,
        | Ok(error) => execution_host().resume(error),
        | Err(payload) => execution_host().resume(payload),
      },
    };
    Err(Self::unwrap(&error).clone())
  }
}

impl fmt::Display for UnstashException {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    write!(formatter, "[{}: {}] when unstashing in [{}]", self.cause.cause_type(), self.cause, self.behavior)
  }
}

impl Error for UnstashException {
  /// Returns the [`cause`](UnstashException::cause) when it is an [`Error`]; a
  /// panic payload is not one.
  fn source(&self) -> Option<&(dyn Error + 'static)> {
    self.cause.as_error().map(|cause| cause as &(dyn Error + 'static))
  }
}
