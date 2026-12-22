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

use core::future::Future;
use std::thread;

use fraktor_actor_port::TaskSpawner;
use tokio::runtime::Handle;
use tokio::task::{JoinError, JoinHandle};

#[cfg(test)]
#[path = "tokio_spawner_test.rs"]
mod tests;

/// Places a task on the Tokio runtime selected by the caller.
#[derive(Clone)]
pub struct TokioSpawner(Handle);

impl TokioSpawner {
  /// Uses the runtime named by `handle`.
  pub fn new(handle: &Handle) -> Self {
    Self(handle.clone())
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
        drop(value);
      }));
    }
  }
}
