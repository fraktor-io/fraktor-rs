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

//! A failure type that is registered, and that no serializer is bound to.

use std::{
  error::Error,
  fmt::{Display, Formatter, Result as FmtResult},
};

use fraktor_actor_kernel::kernel::actor::supervision::{StackTraceElement, Throwable};

#[derive(Debug, Clone)]
pub(crate) struct UnboundError {
  text: String,
  stack_trace: Vec<StackTraceElement>,
}

impl UnboundError {
  pub(crate) const NAME: &'static str = "java.lang.IllegalStateException";

  pub(crate) fn new(text: String) -> Self {
    Self { text, stack_trace: Vec::new() }
  }
}

impl Display for UnboundError {
  fn fmt(&self, formatter: &mut Formatter<'_>) -> FmtResult {
    formatter.write_str(&self.text)
  }
}

impl Error for UnboundError {}

impl Throwable for UnboundError {
  fn stack_trace(&self) -> &[StackTraceElement] {
    &self.stack_trace
  }

  fn set_stack_trace(&mut self, stack_trace: Vec<StackTraceElement>) {
    self.stack_trace = stack_trace;
  }
}
