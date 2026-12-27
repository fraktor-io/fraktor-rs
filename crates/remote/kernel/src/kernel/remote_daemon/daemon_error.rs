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

//! Why the remote daemon could not process a command. It logs the error, as Pekko logs the exception.

use alloc::string::String;
use core::{
  error::Error,
  fmt::{Display, Formatter, Result as FmtResult},
};

use fraktor_actor_kernel::kernel::actor::error::ActorCreationError;

#[derive(Debug)]
pub(super) enum DaemonError {
  /// The host did not create the actor.
  Creation(ActorCreationError),
  /// The text behind the `#` of a path is no uid.
  IllegalUid(String),
  /// An element of a path has a `/`.
  IllegalElement(String),
  /// The command asks for an answer and names no sender.
  MissingSender,
}

impl Display for DaemonError {
  fn fmt(&self, formatter: &mut Formatter<'_>) -> FmtResult {
    match self {
      | Self::Creation(error) => write!(formatter, "{error}"),
      | Self::IllegalUid(text) => write!(formatter, "[{text}] is not the uid of an actor"),
      | Self::IllegalElement(text) => write!(formatter, "/ is not legal in the path element [{text}]"),
      | Self::MissingSender => formatter.write_str("the command has no sender to answer"),
    }
  }
}

impl Error for DaemonError {}
