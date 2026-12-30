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
use tokio::runtime::{Handle, Id};
use tokio::task::{JoinError, JoinHandle};

#[cfg(test)]
#[path = "tokio_spawner_test.rs"]
mod tests;

thread_local! {
  /// The Tokio runtime ID whose [`TokioSpawner::spawn_blocking`] pool owns
  /// the current thread while it is not polling async tasks.
  static BLOCKING_RUNTIME: Cell<Option<Id>> = const { Cell::new(None) };
}

struct BlockingThreadGuard {
  previous: Option<Id>,
}

impl BlockingThreadGuard {
  fn enter(runtime_id: Option<Id>) -> Self {
    let previous = BLOCKING_RUNTIME.replace(runtime_id);
    Self { previous }
  }
}

impl Drop for BlockingThreadGuard {
  fn drop(&mut self) {
    BLOCKING_RUNTIME.set(self.previous);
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
  /// block (`Some(true)`), unless they have entered a different nested runtime
  /// (detected via [`Handle::id`]) or an explicit
  /// [`without_blocking_permission`](Self::without_blocking_permission) scope.
  /// Code inside `spawn_blocking` that calls `Handle::current().block_on(...)`
  /// on the same runtime must wrap that call in
  /// [`without_blocking_permission`](Self::without_blocking_permission). A
  /// thread without a runtime may still belong to another one: `None`.
  pub fn caller_may_block() -> Option<bool> {
    let current = Handle::try_current().ok()?;
    Some(BLOCKING_RUNTIME.get() == Some(current.id()))
  }

  /// Runs `body` with blocking permission temporarily cleared on the current
  /// thread and restores the previous state afterwards (including on unwind).
  ///
  /// Wrap same-runtime `Handle::current().block_on(...)` calls made from inside
  /// a [`spawn_blocking`](TaskSpawner::spawn_blocking) closure so polled
  /// futures observe `caller_may_block() == Some(false)`.
  pub fn without_blocking_permission<R>(body: impl FnOnce() -> R) -> R {
    let _guard = BlockingThreadGuard::enter(None);
    body()
  }
}

impl TaskSpawner for TokioSpawner {
  type Error = JoinError;
  type Join<T: Send + 'static> = JoinHandle<T>;

  fn spawn<T: Send + 'static>(&self, task: impl Future<Output = T> + Send + 'static) -> JoinHandle<T> {
    self.0.spawn(task)
  }

  fn spawn_blocking<T: Send + 'static>(&self, work: impl FnOnce() -> T + Send + 'static) -> JoinHandle<T> {
    let runtime_id = self.0.id();
    self.0.spawn_blocking(move || {
      let _guard = BlockingThreadGuard::enter(Some(runtime_id));
      work()
    })
  }
}
