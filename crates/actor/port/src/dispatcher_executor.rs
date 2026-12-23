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

  /// Returns whether every thread of the executor is active, so that one more
  /// task would only wait. The answer can be out of date once it arrives.
  ///
  /// Mirrors `LoadMetrics.atFullThrottle` (`AbstractDispatcher.scala:69-71`).
  /// Each executor of Pekko compares its active threads with a number of its
  /// own. The fork-join pool takes its configured parallelism, so it is not
  /// full before it has a thread (`ForkJoinExecutorConfigurator.scala:72`).
  /// The thread pool takes the threads that exist, so it is full while it has
  /// none (`AbstractDispatcher.scala:535`).
  ///
  /// A sender asks this on its own thread, once for each member it looks at
  /// (`BalancingDispatcher.scala:114-120`), so the answer must be cheap and
  /// must not wait for a thread to become free.
  ///
  /// An executor that cannot tell answers `false`, as `BalancingDispatcher`
  /// treats one without `LoadMetrics` (`BalancingDispatcher.scala:116-119`).
  fn is_at_full_throttle(&self) -> bool {
    false
  }

  /// Stops taking tasks. The tasks already taken still run.
  ///
  /// Mirrors `ExecutorService.shutdown`.
  fn shutdown(&self);
}
