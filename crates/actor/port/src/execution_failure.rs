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

//! Why a dispatcher's executor did not run a task.

use core::error::Error;
use core::fmt;

use crate::rejected_execution::RejectedExecution;
use crate::thread::NoThread;

#[cfg(test)]
#[path = "execution_failure_test.rs"]
mod tests;

/// Why the [`execute`](crate::dispatcher_executor::DispatcherExecutor::execute) of an
/// executor failed, and where that leaves the task.
///
/// Pekko tells the two apart by the exception. Its `Dispatcher` tries again after a
/// `RejectedExecutionException` and catches no other one (`Dispatcher.scala:103-118,
/// 146-171`).
#[derive(Debug)]
pub enum ExecutionFailure {
  /// The executor does not take the task and hands it back. The dispatcher tries it
  /// once more.
  Rejected(RejectedExecution),
  /// The executor got no thread and keeps the task, which runs once a later task has
  /// brought a thread. The dispatcher must not hand it over again.
  ///
  /// This is the `OutOfMemoryError` that leaves the `execute` of a pool without a core
  /// while the task stays in its queue (`AbstractDispatcher.scala:527-537, 582-593`).
  NoThread(NoThread),
}

impl From<RejectedExecution> for ExecutionFailure {
  fn from(refused: RejectedExecution) -> Self {
    Self::Rejected(refused)
  }
}

impl From<NoThread> for ExecutionFailure {
  fn from(refused: NoThread) -> Self {
    Self::NoThread(refused)
  }
}

impl fmt::Display for ExecutionFailure {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    match self {
      | Self::Rejected(refused) => refused.fmt(f),
      | Self::NoThread(refused) => refused.fmt(f),
    }
  }
}

impl Error for ExecutionFailure {
  fn source(&self) -> Option<&(dyn Error + 'static)> {
    match self {
      | Self::Rejected(refused) => refused.source(),
      | Self::NoThread(refused) => refused.source(),
    }
  }
}
