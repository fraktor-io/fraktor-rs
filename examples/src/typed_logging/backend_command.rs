// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2019-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Command protocol of the backend manager in the typed logging example.

use core::fmt;

/// A command that names the request it belongs to.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct BackendCommand {
  identifier: String,
}

impl BackendCommand {
  /// Creates a command for the request named `identifier`.
  #[must_use]
  pub fn new(identifier: impl Into<String>) -> Self {
    Self { identifier: identifier.into() }
  }

  /// Returns the identifier of the request.
  #[must_use]
  pub fn identifier(&self) -> &str {
    &self.identifier
  }
}

impl fmt::Display for BackendCommand {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    write!(f, "BackendCommand({})", self.identifier)
  }
}
