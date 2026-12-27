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

use crate::execution_failure::ExecutionFailure;
use crate::runnable::Runnable;

#[cfg(test)]
#[path = "dispatcher_executor_test.rs"]
mod tests;

/// The executor a dispatcher hands the runs of its mailboxes to.
///
/// Plays the part of the `ExecutorService` behind Pekko's `Dispatcher`
/// (`Dispatcher.scala:146-171`): the kernel decides when a mailbox runs, and
/// the adaptor decides on which thread. Unlike the kernel's `TaskExecutor`
/// (Pekko's `ExecutionContext`), it may refuse a task, as
/// `RejectedExecutionException` does, and hands the task back so that the
/// dispatcher can try it once more. When it gets no thread, it may keep the task
/// and say so ([`ExecutionFailure::NoThread`]).
///
/// # The tasks
///
/// - An executor runs a task or drops it. A task it dropped never runs.
/// - It drops a task outside its own locks, because the kernel cleans up in the
///   drop and may call the executor again.
/// - A task that comes back, refused or [not taken](Self::offer), is the very one
///   that was handed over.
/// - The [address](Runnable::data) of a task is no identity. All runs of one mailbox
///   may have the same address, and a run hands the next one over before it ends.
///   An executor that tells its tasks apart by address puts each one into a node
///   of its own, as Pekko's fork-join pool wraps each `Runnable`
///   (`ForkJoinExecutorConfigurator.scala:61-70`).
pub trait DispatcherExecutor: Send + Sync {
  /// Runs `task` on one of the executor's threads, some time later.
  ///
  /// The call must not wait for one of these threads to become free. Its
  /// caller may be inside the run of an actor, and a system that ends waits
  /// for that run while it holds the executor's threads. An executor whose
  /// queue is full runs the task on the calling thread instead, as Pekko's
  /// pool does (`ThreadPoolBuilder.scala:316-321`).
  ///
  /// # Errors
  ///
  /// Returns the task inside [`ExecutionFailure::Rejected`] when the executor takes
  /// no more tasks, as after [`shutdown`](Self::shutdown), and
  /// [`ExecutionFailure::NoThread`] when it keeps the task without a thread to run it.
  fn execute(&self, task: Runnable) -> Result<(), ExecutionFailure>;

  /// Takes `task` as [`execute`](Self::execute) does and returns `None`, or
  /// returns the task when the queue is full. The caller may then run it right
  /// there.
  ///
  /// The default is for an executor whose queue is never full. One with a bounded
  /// queue overrides it.
  ///
  /// # Errors
  ///
  /// As for [`execute`](Self::execute). A full queue is not an error.
  fn offer(&self, task: Runnable) -> Result<Option<Runnable>, ExecutionFailure> {
    self.execute(task).map(|()| None)
  }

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

  /// Stops taking tasks and refuses every later one. The tasks already taken
  /// still run. If no thread is left to run them, the executor drops them, so
  /// that none stays in its queue.
  ///
  /// Mirrors `ExecutorService.shutdown`. An executor on threads that belong to
  /// somebody else may ignore the call and go on, as Pekko's does on an
  /// `ExecutionContext` it was given (`AbstractDispatcher.scala:597-626`).
  fn shutdown(&self);
}
