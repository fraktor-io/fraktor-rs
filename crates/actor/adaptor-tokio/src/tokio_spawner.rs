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

use core::cell::Cell;
use core::future::Future;

use fraktor_actor_port::TaskSpawner;
use tokio::runtime::Handle;
use tokio::task::{JoinError, JoinHandle};

#[cfg(test)]
#[path = "tokio_spawner_test.rs"]
mod tests;

thread_local! {
  /// Whether this thread is running blocking work launched via
  /// [`TokioSpawner::spawn_blocking`] and polls no async task.
  static ON_BLOCKING_THREAD: Cell<bool> = const { Cell::new(false) };
}

struct BlockingThreadGuard {
  previous: bool,
}

impl BlockingThreadGuard {
  fn enter() -> Self {
    let previous = ON_BLOCKING_THREAD.replace(true);
    Self { previous }
  }
}

impl Drop for BlockingThreadGuard {
  fn drop(&mut self) {
    ON_BLOCKING_THREAD.set(self.previous);
  }
}

/// Places a task on the Tokio runtime selected by the caller.
#[derive(Clone)]
pub struct TokioSpawner(Handle);

impl TokioSpawner {
  /// Uses the runtime named by `handle`.
  pub fn new(handle: &Handle) -> Self {
    Self(handle.clone())
  }

  /// Returns what Tokio knows about whether the calling thread may block.
  ///
  /// A thread with a current runtime polls the tasks of that runtime, in
  /// `block_on` as well as in a spawned task, so it may not (`Some(false)`).
  /// Threads running [`spawn_blocking`](TaskSpawner::spawn_blocking) work are
  /// controlled by Tokio's blocking pool and poll no async tasks, so they may
  /// block (`Some(true)`). A thread without a runtime may still belong to
  /// another one: `None`.
  pub fn caller_may_block() -> Option<bool> {
    if ON_BLOCKING_THREAD.get() {
      return Some(true);
    }
    Handle::try_current().is_ok().then_some(false)
  }
}

impl TaskSpawner for TokioSpawner {
  type Error = JoinError;
  type Join<T: Send + 'static> = JoinHandle<T>;

  fn spawn<T: Send + 'static>(&self, task: impl Future<Output = T> + Send + 'static) -> JoinHandle<T> {
    self.0.spawn(task)
  }

  fn spawn_blocking<T: Send + 'static>(&self, work: impl FnOnce() -> T + Send + 'static) -> JoinHandle<T> {
    self.0.spawn_blocking(move || {
      let _guard = BlockingThreadGuard::enter();
      work()
    })
  }
}
