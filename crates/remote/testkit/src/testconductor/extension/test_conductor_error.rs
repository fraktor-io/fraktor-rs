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

use std::{error::Error, fmt};

use fraktor_actor_kernel::kernel::{actor::error::ActorCreationError, pattern::AskError};

/// Why the test conductor does not do what a test asks for.
#[derive(Debug)]
pub enum TestConductorError {
  /// The controller or the client runs already, or does not run yet.
  IllegalState(&'static str),
  /// The failure injector is off (`Conductor.scala:141-155`).
  NoTestTransport,
  /// A barrier has waited too long. The text says which one, and for whom.
  Timeout(String),
  /// The question has failed.
  Ask(AskError),
  /// An actor does not start.
  Creation(ActorCreationError),
  /// The answer has another type.
  UnexpectedAnswer,
}

impl fmt::Display for TestConductorError {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    match self {
      | Self::IllegalState(text) => formatter.write_str(text),
      | Self::NoTestTransport => formatter.write_str(
        "To use this feature you must activate the test mode by specifying `testTransport(on = true)` in your \
         MultiNodeConfig.",
      ),
      | Self::Timeout(text) => formatter.write_str(text),
      | Self::Ask(cause) => fmt::Display::fmt(cause, formatter),
      | Self::Creation(cause) => fmt::Display::fmt(cause, formatter),
      | Self::UnexpectedAnswer => formatter.write_str("the answer has an unexpected type"),
    }
  }
}

impl Error for TestConductorError {}

impl From<AskError> for TestConductorError {
  fn from(cause: AskError) -> Self {
    Self::Ask(cause)
  }
}

impl From<ActorCreationError> for TestConductorError {
  fn from(cause: ActorCreationError) -> Self {
    Self::Creation(cause)
  }
}
