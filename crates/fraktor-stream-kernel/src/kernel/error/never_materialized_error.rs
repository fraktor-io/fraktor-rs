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

//! A stage's inner stream or nested flow was never materialized (`NeverMaterializedException`,
//! `NeverMaterializedException.scala`).

use core::{error::Error, fmt};

use super::StreamError;

/// The materialized value of a lazy stage whose downstream cancelled before the stage created
/// its inner stream, or of a `FlatMapPrefix` stage whose nested flow was never materialized
/// because upstream failed, downstream cancelled or the flow factory failed first.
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

  /// Returns the failure that prevented the materialization, if any.
  #[must_use]
  pub const fn cause(&self) -> Option<&StreamError> {
    self.cause.as_ref()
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
