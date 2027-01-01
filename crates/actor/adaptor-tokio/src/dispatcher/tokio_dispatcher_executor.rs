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

//! An executor whose workers are long-lived Tokio tasks, or threads that have entered the runtime.

use core::num::NonZeroUsize;
use std::{io, sync::Arc};

use fraktor_actor_port::{DispatcherExecutor, ExecutionFailure, RejectedExecution, Runnable};
use tokio::task::AbortHandle;

use super::{lookout::Lookout, run_queue::RunQueue, runtime_watch::RuntimeWatch, thread_starter::ThreadStarter};

#[cfg(test)]
#[path = "tokio_dispatcher_executor_test.rs"]
mod tests;

/// Runs the tasks of a dispatcher on workers that share one queue.
///
/// Plays the part of the `ExecutorService` behind Pekko's `Dispatcher`
/// (`Dispatcher.scala:146-171`). Its workers live until the executor is shut
/// down or dropped, and then still run the tasks it has taken. When the runtime
/// ends before that, one thread takes their place.
pub(super) struct TokioDispatcherExecutor {
  pub(super) queue: Arc<RunQueue>,
  /// The task of the runtime that notes its end.
  pub(super) watch: Option<AbortHandle>,
  /// Why no thread of the executor started.
  pub(super) refusal: Option<Arc<io::Error>>,
}

impl TokioDispatcherExecutor {
  /// Starts `workers` tasks on the runtime of `threads`, and a [`Lookout`] for them.
  /// The runtime drops these tasks when it ends.
  pub(super) fn on_tasks(threads: ThreadStarter, workers: NonZeroUsize) -> Self {
    let (handle, starter) = (threads.handle.clone(), threads.clone());
    let queue = Arc::new(RunQueue::new(workers.get(), Some(handle.clone())).with_rescue(threads));
    for _ in 0..workers.get() {
      drop(handle.spawn(starter.worker(&queue).work()));
    }
    Lookout::start(&queue, &handle);
    Self { queue, watch: None, refusal: None }
  }

  /// Starts `workers` threads, whose tasks can use the runtime of `threads`, and a
  /// [`RuntimeWatch`] for them.
  ///
  /// The tasks of the runtime keep its own threads, however long a task of the
  /// executor blocks.
  pub(super) fn on_threads(threads: ThreadStarter, workers: NonZeroUsize) -> Self {
    let handle = threads.handle.clone();
    let first = threads.clone();
    let queue = Arc::new(RunQueue::new(workers.get(), None).with_rescue(threads));
    let refusal = Self::start(&first, &queue, workers);
    let watch = RuntimeWatch::start(&queue, &handle);
    Self { queue, watch: Some(watch), refusal }
  }

  /// Starts the one thread of a pinned executor, whose tasks can use the runtime of
  /// `threads`. That thread goes on when the runtime ends, and a task that panics leaves
  /// its place to a new one.
  pub(super) fn on_thread(threads: &ThreadStarter) -> Self {
    let queue = Arc::new(RunQueue::new(1, None));
    let refusal = threads.start_pinned(&queue).err().map(Arc::new);
    Self { queue, watch: None, refusal }
  }

  /// Starts a thread for each worker of `queue`, and returns why none of them started.
  fn start(threads: &ThreadStarter, queue: &Arc<RunQueue>, workers: NonZeroUsize) -> Option<Arc<io::Error>> {
    let failures = (0..workers.get()).filter_map(|_| threads.start(queue).err());
    failures.reduce(|_, later| later).filter(|_| queue.is_over()).map(Arc::new)
  }

  /// Closes the queue first, so that the end of the watch does not count as the end
  /// of the runtime.
  fn end(&self) {
    self.queue.close();
    if let Some(watch) = &self.watch {
      watch.abort();
    }
  }
}

impl DispatcherExecutor for TokioDispatcherExecutor {
  fn execute(&self, task: Runnable) -> Result<(), ExecutionFailure> {
    self.queue.push(task).map_err(|task| {
      let rejected = RejectedExecution::new(task);
      ExecutionFailure::from(match &self.refusal {
        | Some(error) => rejected.with_cause(Box::new(Arc::clone(error))),
        | None => rejected,
      })
    })
  }

  fn is_at_full_throttle(&self) -> bool {
    self.queue.is_at_full_throttle()
  }

  fn shutdown(&self) {
    self.end();
  }
}

impl Drop for TokioDispatcherExecutor {
  fn drop(&mut self) {
    self.end();
  }
}
