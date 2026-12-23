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

//! A task a dispatcher's executor refused.

use alloc::boxed::Box;
use core::error::Error;
use core::fmt;

#[cfg(test)]
#[path = "rejected_execution_test.rs"]
mod tests;

/// A task that a [`DispatcherExecutor`](crate::dispatcher_executor::DispatcherExecutor) refused,
/// handed back to the caller, and why it was refused.
///
/// Mirrors `java.util.concurrent.RejectedExecutionException`, which Pekko's
/// `Dispatcher.registerForExecution` catches to try once more
/// (`Dispatcher.scala:153-166`). The task comes back because a Rust task is
/// moved into `execute`.
pub struct RejectedExecution {
  task: Box<dyn FnOnce() + Send>,
  cause: Option<Box<dyn Error + Send + Sync>>,
}

impl RejectedExecution {
  /// Wraps the refused `task`.
  pub fn new(task: Box<dyn FnOnce() + Send>) -> Self {
    Self { task, cause: None }
  }

  /// Says why the executor refused, for example the error that kept its thread
  /// from starting.
  #[must_use]
  pub fn with_cause(self, cause: Box<dyn Error + Send + Sync>) -> Self {
    Self { cause: Some(cause), ..self }
  }

  /// Returns the refused task.
  pub fn into_task(self) -> Box<dyn FnOnce() + Send> {
    self.task
  }

  /// Returns why the executor refused, if it said so.
  pub fn cause(&self) -> Option<&(dyn Error + Send + Sync + 'static)> {
    self.cause.as_deref()
  }
}

impl fmt::Debug for RejectedExecution {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.debug_struct("RejectedExecution").field("cause", &self.cause).finish_non_exhaustive()
  }
}

impl fmt::Display for RejectedExecution {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.write_str("the executor refused the task")
  }
}

impl Error for RejectedExecution {
  fn source(&self) -> Option<&(dyn Error + 'static)> {
    self.cause.as_deref().map(|cause| cause as &(dyn Error + 'static))
  }
}
