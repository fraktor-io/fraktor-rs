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

//! The failure of starting a system materializer (`SystemMaterializer.scala:64-113`).

use alloc::string::ToString;
use core::{error::Error, fmt, time::Duration};

use fraktor_actor_kernel::kernel::{
  actor::{error::ActorCreationError, extension::ExtensionError},
  pattern::AskError,
};

/// Why no system materializer was created.
#[derive(Clone, Debug)]
pub enum SystemMaterializerError {
  /// The actor system refused the [`SystemMaterializer`](super::SystemMaterializer) extension, for
  /// example because it has terminated (`SystemMaterializer.scala:65-71`).
  Extension(ExtensionError),
  /// The caller, which attaches the stream supervisor to `/system/Materializers` itself on `no_std` and
  /// in a system that it drives by hand, was refused.
  Supervisor(ActorCreationError),
  /// `/system/Materializers` did not answer within the creation timeout
  /// (`SystemMaterializer.scala:80,90,111`), for example because it failed on the question.
  TimedOut(Duration),
  /// The question to `/system/Materializers` failed (`SystemMaterializer.scala:78,88`).
  Ask(AskError),
  /// `/system/Materializers` answered with a message of this type, which is not its own answer
  /// (`mapTo`, `SystemMaterializer.scala:78-79,88-89`).
  UnexpectedAnswer(&'static str),
}

impl fmt::Display for SystemMaterializerError {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.write_str("no system materializer was created: ")?;
    match self {
      | Self::Extension(error) => write!(f, "{error}"),
      | Self::Supervisor(error) => write!(f, "{error}"),
      | Self::TimedOut(limit) => write!(f, "/system/Materializers did not answer within {limit:?}"),
      | Self::Ask(error) => write!(f, "{error}"),
      | Self::UnexpectedAnswer(payload_type) => write!(f, "unexpected answer {payload_type}"),
    }
  }
}

impl Error for SystemMaterializerError {
  fn source(&self) -> Option<&(dyn Error + 'static)> {
    match self {
      | Self::Extension(error) => Some(error),
      | Self::Supervisor(error) => Some(error),
      | Self::Ask(error) => Some(error),
      | Self::TimedOut(_) | Self::UnexpectedAnswer(_) => None,
    }
  }
}

impl From<ExtensionError> for SystemMaterializerError {
  fn from(error: ExtensionError) -> Self {
    Self::Extension(error)
  }
}

impl From<ActorCreationError> for SystemMaterializerError {
  fn from(error: ActorCreationError) -> Self {
    Self::Supervisor(error)
  }
}

/// The extension registry keeps a failure only as an [`ExtensionError`].
impl From<SystemMaterializerError> for ExtensionError {
  fn from(error: SystemMaterializerError) -> Self {
    match error {
      | SystemMaterializerError::Extension(error) => error,
      | SystemMaterializerError::Supervisor(error) => Self::new("ActorCreationError", error.to_string()),
      | error => Self::new("SystemMaterializerError", error.to_string()),
    }
  }
}
