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

use crate::runnable::Runnable;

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
///
/// A full queue is no reason to refuse. Pekko's pool runs such a task on the
/// calling thread and refuses only after its shutdown
/// (`ThreadPoolBuilder.scala:316-321`). An executor that keeps the task although it
/// got no thread fails with
/// [`ExecutionFailure::NoThread`](crate::execution_failure::ExecutionFailure::NoThread).
pub struct RejectedExecution {
  task: Runnable,
  cause: Option<Box<dyn Error + Send + Sync>>,
}

impl RejectedExecution {
  /// Wraps the refused `task`, which must be the one that was handed over.
  pub fn new(task: Runnable) -> Self {
    Self { task, cause: None }
  }

  /// Says why the executor refused, for example the error that kept its thread
  /// from starting.
  #[must_use]
  pub fn with_cause(self, cause: Box<dyn Error + Send + Sync>) -> Self {
    Self { cause: Some(cause), ..self }
  }

  /// Returns the refused task, and drops the cause here.
  ///
  /// The cause is a value of the user, whose drop may panic. A caller that cannot bear that panic takes
  /// the refusal apart with [`split_task`](Self::split_task) and drops the cause itself.
  pub fn into_task(self) -> Runnable {
    self.task
  }

  /// Returns the refused task, and the same refusal without it. The refusal can
  /// then go into a report while the task is tried again.
  pub fn split_task(self) -> (Runnable, Self) {
    (self.task, Self { task: Runnable::new(|| {}), cause: self.cause })
  }

  /// Returns this refusal for `task`, in place of the task it has.
  #[must_use]
  pub fn with_task(self, task: Runnable) -> Self {
    Self { task, ..self }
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
