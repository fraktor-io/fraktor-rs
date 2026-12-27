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

//! An executor whose workers are long-lived Tokio tasks.

use core::num::{NonZeroU32, NonZeroUsize};
use std::{
  io,
  sync::Arc,
  thread::{self, Builder},
};

use fraktor_actor_port::{DispatcherExecutor, ExecutionFailure, RejectedExecution, Runnable};
use tokio::runtime::Handle;

use super::{lookout::Lookout, run_queue::RunQueue, worker::Worker};
use crate::wait::block_until;

#[cfg(test)]
#[path = "tokio_dispatcher_executor_test.rs"]
mod tests;

/// Runs the tasks of a dispatcher on workers that share one queue.
///
/// Plays the part of the `ExecutorService` behind Pekko's `Dispatcher`
/// (`Dispatcher.scala:146-171`). Its workers live until the executor is shut
/// down or dropped, and then still run the tasks it has taken.
pub(super) struct TokioDispatcherExecutor {
  pub(super) queue: Arc<RunQueue>,
  /// Why the thread of a pinned executor did not start.
  pub(super) refusal: Option<Arc<io::Error>>,
}

impl TokioDispatcherExecutor {
  /// Starts `workers` tasks on the runtime of `handle`, and a [`Lookout`] for them.
  pub(super) fn on_tasks(handle: &Handle, workers: NonZeroUsize, runs_per_yield: NonZeroU32) -> Self {
    let queue = Arc::new(RunQueue::new(workers.get(), Some(handle.clone())));
    for _ in 0..workers.get() {
      drop(handle.spawn(Worker::new(Arc::clone(&queue), runs_per_yield).work()));
    }
    Lookout::start(&queue, handle);
    Self { queue, refusal: None }
  }

  /// Starts one thread named after `name`, whose tasks can use the runtime of `handle`.
  pub(super) fn on_thread(handle: &Handle, name: &str, runs_per_yield: NonZeroU32) -> Self {
    let queue = Arc::new(RunQueue::new(1, None));
    let worker = Worker::new(Arc::clone(&queue), runs_per_yield);
    let handle = handle.clone();
    let started: io::Result<thread::JoinHandle<()>> = Builder::new().name(format!("{name}-1")).spawn(move || {
      let _context = handle.enter();
      block_until(worker.work(), None);
    });
    Self { queue, refusal: started.err().map(Arc::new) }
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
    self.queue.close();
  }
}

impl Drop for TokioDispatcherExecutor {
  fn drop(&mut self) {
    self.queue.close();
  }
}
