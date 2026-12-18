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

//! Downstream cancelled a lazy stage before it was triggered (`NeverMaterializedException`,
//! `NeverMaterializedException.scala`).

use core::{error::Error, fmt};

use super::StreamError;

/// The materialized value of a lazy stage whose downstream cancelled before the stage created
/// its inner stream.
#[derive(Debug, Clone)]
pub struct NeverMaterializedError {
  cause: Option<StreamError>,
}

impl NeverMaterializedError {
  /// Creates the failure for a cancellation carrying `cause`.
  #[must_use]
  pub const fn new(cause: Option<StreamError>) -> Self {
    Self { cause }
  }
}

impl fmt::Display for NeverMaterializedError {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.write_str("Downstream canceled without triggering lazy source materialization")
  }
}

impl Error for NeverMaterializedError {
  fn source(&self) -> Option<&(dyn Error + 'static)> {
    self.cause.as_ref().map(|cause| cause as &(dyn Error + 'static))
  }
}
