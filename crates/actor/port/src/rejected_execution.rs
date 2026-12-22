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
use core::fmt;

/// A task that a [`DispatcherExecutor`](crate::dispatcher_executor::DispatcherExecutor) refused,
/// handed back to the caller.
///
/// Mirrors `java.util.concurrent.RejectedExecutionException`, which Pekko's
/// `Dispatcher.registerForExecution` catches to try once more
/// (`Dispatcher.scala:153-166`). The task comes back because a Rust task is
/// moved into `execute`.
use core::error;
pub struct RejectedExecution {
  task: Box<dyn FnOnce() + Send>,
}

impl RejectedExecution {
  /// Wraps the refused `task`.
  pub fn new(task: Box<dyn FnOnce() + Send>) -> Self {
    Self { task }
  }

  /// Returns the refused task.
  pub fn into_task(self) -> Box<dyn FnOnce() + Send> {
    self.task
  }
}

impl fmt::Debug for RejectedExecution {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.debug_struct("RejectedExecution").finish_non_exhaustive()
  }
}

impl fmt::Display for RejectedExecution {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.write_str("the executor refused the task")
  }
}

impl error::Error for RejectedExecution {}
