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
use std::thread;

use fraktor_actor_port::TaskSpawner;
use tokio::runtime::Handle;
use tokio::task::{JoinError, JoinHandle};

#[cfg(test)]
#[path = "tokio_spawner_test.rs"]
mod tests;

thread_local! {
  /// Whether this thread was started to drop one value, and polls no task.
  static DROPS_ONE_VALUE: Cell<bool> = const { Cell::new(false) };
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
  /// `block_on` as well as in a spawned task, so it may not (`Some(false)`). The
  /// threads that [`detached_dropper`](TaskSpawner::detached_dropper) starts have a
  /// runtime too, but nothing waits for them, so they may (`Some(true)`). A thread
  /// without a runtime may still belong to another one: `None`.
  pub fn caller_may_block() -> Option<bool> {
    if DROPS_ONE_VALUE.get() {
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
    self.0.spawn_blocking(work)
  }

  fn detached_dropper<T: Send + 'static>(&self) -> impl FnOnce(T) + Send + 'static + use<T> {
    let handle = self.0.clone();
    move |value| {
      drop(thread::spawn(move || {
        let _entered = handle.enter();
        DROPS_ONE_VALUE.set(true);
        drop(value);
      }));
    }
  }
}
