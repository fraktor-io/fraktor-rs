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

//! A failure that was caught and not looked at yet.

use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
use fraktor_actor_port::PanicPayload;

/// How a behavior failed: with an error it returned, or with a panic.
///
/// Pekko throws both, and the `catch` of `ActorAdapter.handleMessage`
/// (`ActorAdapter.scala:147`) sees them alike. Here a panic that is not for the
/// one who caught it is raised again with its payload untouched.
pub(crate) enum CaughtFailure {
  /// The error that was returned.
  Returned(ActorError),
  /// The payload of the panic.
  Panicked(PanicPayload),
}

impl CaughtFailure {
  /// Returns the failure as an error, whichever way it came.
  pub(crate) fn into_error(self) -> ActorError {
    match self {
      | Self::Returned(error) => error,
      | Self::Panicked(payload) => ActorError::from_panic_payload(payload),
    }
  }
}
