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

//! Why a piped future has no value.

use core::fmt;

use fraktor_actor_kernel::kernel::actor::supervision::ActorError;

/// The failure that the function of `ActorContext::pipe_to_self` gets.
///
/// Mirrors the `Failure` that Pekko's `pipeToSelf` hands to its function
/// (`ActorContextImpl.scala:281-283`). There an error and an exception the
/// body or dispatcher threw are one `Throwable`; here an error is a value of
/// the future's own type `E`, which a panic or dispatcher refusal is not.
#[derive(Clone, Debug)]
pub enum PipedFailure<E> {
  /// The future ended with this error.
  Failed(E),
  /// The future panicked, or its dispatcher refused a poll
  /// (`Dispatcher.scala:103-118`). A function that raises it with `panic_any`
  /// fails its actor as the panic itself would.
  Panicked(ActorError),
}

impl<E: fmt::Display> fmt::Display for PipedFailure<E> {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    match self {
      | Self::Failed(error) => error.fmt(formatter),
      | Self::Panicked(error) => error.fmt(formatter),
    }
  }
}
