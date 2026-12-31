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

//! Wrapper error used when a typed supervisor stops an actor with `Behavior::failed`.

use core::{error::Error, fmt};

use fraktor_actor_kernel::kernel::actor::supervision::ActorError;

use crate::internal::supervision::CaughtFailure;

/// Internal error returned by `ActorAdapter` when a `StopSupervisor` or
/// exhausted `BackoffSupervisor` transitions to `Behavior::failed(cause)`.
///
/// Mirrors `ActorAdapter.TypedActorFailedException`: the parent's
/// `ActorAdapter` detects this wrapper to deliver `Signal::ChildFailed` with
/// the original `cause` without emitting a duplicate supervisor log entry.
///
/// The kernel owns this error in the end and sees one value in it. So it lets go of each value of
/// `cause` by itself, when nobody else holds them any more.
#[derive(Clone, Debug)]
pub(crate) struct TypedActorFailedError {
  cause: CaughtFailure,
}

impl TypedActorFailedError {
  /// Wraps `cause` for propagation to the parent `ActorAdapter`.
  pub(crate) fn new(cause: ActorError) -> Self {
    Self { cause: CaughtFailure::new(cause) }
  }

  /// Returns the underlying failure cause.
  pub(crate) fn cause(&self) -> &ActorError {
    self.cause.error()
  }
}

impl fmt::Display for TypedActorFailedError {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    write!(f, "{}", self.cause())
  }
}

impl Error for TypedActorFailedError {}
