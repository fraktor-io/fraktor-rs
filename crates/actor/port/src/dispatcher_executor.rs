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

//! The port a dispatcher hands the runs of its mailboxes to.

use alloc::boxed::Box;

use crate::rejected_execution::RejectedExecution;

/// The executor a dispatcher hands the runs of its mailboxes to.
///
/// Plays the part of the `ExecutorService` behind Pekko's `Dispatcher`
/// (`Dispatcher.scala:146-172`): the kernel decides when a mailbox runs, and
/// the adaptor decides on which thread. Unlike the kernel's `TaskExecutor`
/// (Pekko's `ExecutionContext`), it may refuse a task, as
/// `RejectedExecutionException` does, and hands the task back so that the
/// dispatcher can try it once more.
pub trait DispatcherExecutor: Send + Sync {
  /// Runs `task` on one of the executor's threads, some time later.
  ///
  /// The call must not wait for one of these threads to become free. Its
  /// caller may be inside the run of an actor, and a system that ends waits
  /// for that run while it holds the executor's threads.
  ///
  /// # Errors
  ///
  /// Returns the task inside [`RejectedExecution`] when the executor takes
  /// no more tasks, as after [`shutdown`](Self::shutdown).
  fn execute(&self, task: Box<dyn FnOnce() + Send>) -> Result<(), RejectedExecution>;

  /// Stops taking tasks. The tasks already taken still run.
  ///
  /// Mirrors `ExecutorService.shutdown`.
  fn shutdown(&self);
}
