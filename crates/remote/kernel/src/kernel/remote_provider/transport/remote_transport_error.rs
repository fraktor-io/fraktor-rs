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

//! Why a transport could not do what it was asked for (`RemoteTransport.scala:29-34`).

use alloc::{boxed::Box, string::String};
use core::{error::Error, fmt};

/// A general failure of a remote transport, such as the inability to start or a wrong configuration.
///
/// Mirrors `RemoteTransportException(message, cause)`.
#[derive(Debug)]
pub struct RemoteTransportError {
  message: String,
  cause: Option<Box<dyn Error + Send + Sync>>,
}

impl RemoteTransportError {
  /// A failure without a cause.
  #[must_use]
  pub const fn new(message: String) -> Self {
    Self { message, cause: None }
  }

  /// A failure that `cause` led to.
  #[must_use]
  pub const fn with_cause(message: String, cause: Box<dyn Error + Send + Sync>) -> Self {
    Self { message, cause: Some(cause) }
  }
}

impl fmt::Display for RemoteTransportError {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.write_str(&self.message)
  }
}

impl Error for RemoteTransportError {
  fn source(&self) -> Option<&(dyn Error + 'static)> {
    self.cause.as_ref().map(|cause| &**cause as &(dyn Error + 'static))
  }
}
