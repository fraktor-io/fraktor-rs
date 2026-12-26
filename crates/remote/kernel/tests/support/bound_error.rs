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

//! The failure type of `MiscMessageSerializerSpec.scala:52-69`, which a test binds to `pekko-misc`.

use std::{
  error::Error,
  fmt::{Display, Formatter, Result as FmtResult},
};

use fraktor_actor_kernel::kernel::actor::supervision::{ActorError, StackTraceElement, Throwable};

/// A failure with constructors for a text alone and for a text and a cause.
#[derive(Debug, Clone)]
pub(crate) struct BoundError {
  text: String,
  cause: Option<ActorError>,
  stack_trace: Vec<StackTraceElement>,
}

impl BoundError {
  pub(crate) const NAME: &'static str = "org.apache.pekko.remote.serialization.MiscMessageSerializerSpec$TestException";

  pub(crate) fn new(text: String) -> Self {
    Self { text, cause: None, stack_trace: Vec::new() }
  }

  pub(crate) fn caused(text: String, cause: ActorError) -> Self {
    Self { text, cause: Some(cause), stack_trace: Vec::new() }
  }
}

impl Display for BoundError {
  fn fmt(&self, formatter: &mut Formatter<'_>) -> FmtResult {
    formatter.write_str(&self.text)
  }
}

impl Error for BoundError {
  fn source(&self) -> Option<&(dyn Error + 'static)> {
    self.cause.as_ref().and_then(ActorError::as_error).map(|cause| cause as &(dyn Error + 'static))
  }
}

impl Throwable for BoundError {
  fn stack_trace(&self) -> &[StackTraceElement] {
    &self.stack_trace
  }

  fn set_stack_trace(&mut self, stack_trace: Vec<StackTraceElement>) {
    self.stack_trace = stack_trace;
  }
}
