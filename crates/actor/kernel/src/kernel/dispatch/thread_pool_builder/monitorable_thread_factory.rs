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

//! The factory that names and counts the threads of an actor system.

use alloc::boxed::Box;
use alloc::format;
use alloc::string::String;

use fraktor_actor_port::thread::{NewThread, NoThread, ThreadFactory, ThreadSpawner};
use portable_atomic::{AtomicUsize, Ordering};

use crate::kernel::actor::error::UnsupportedOperationException;
use crate::kernel::sync::Arc;

#[cfg(test)]
#[path = "monitorable_thread_factory_test.rs"]
mod tests;

/// Makes threads that are called `<name>-<number>`, counting from 1.
///
/// Mirrors Pekko's `MonitorableThreadFactory`
/// (`ThreadPoolBuilder.scala:235-261`). The factory of an actor system has the
/// name of the system. A copy [with another name](Self::with_name) shares the
/// counter, so all threads of a system are numbered in one row.
///
/// A thread takes its number when it is made. One that the platform refuses, or
/// that nobody starts, keeps its number, and the next thread gets the one after
/// it. On a platform without threads every start is refused.
#[derive(Clone)]
pub struct MonitorableThreadFactory {
  name: String,
  /// Starts the threads. `None` on a platform without threads.
  threads: Option<Arc<dyn ThreadSpawner>>,
  /// The last number that a thread took.
  counter: Arc<AtomicUsize>,
}

impl MonitorableThreadFactory {
  /// Creates a factory called `name` with a counter of its own.
  pub(crate) fn new(name: &str, threads: Option<Arc<dyn ThreadSpawner>>) -> Self {
    Self { name: String::from(name), threads, counter: Arc::new(AtomicUsize::new(0)) }
  }

  /// Returns the name of the factory, with which the names of its threads begin.
  pub fn name(&self) -> &str {
    &self.name
  }

  /// Returns a copy of the factory that is called `name` and shares the counter.
  #[must_use]
  pub fn with_name(&self, name: &str) -> Self {
    Self { name: String::from(name), ..self.clone() }
  }

  /// Returns whether the platform has threads.
  pub(crate) fn has_threads(&self) -> bool {
    self.threads.is_some()
  }
}

impl ThreadFactory for MonitorableThreadFactory {
  fn new_thread(&self, task: Box<dyn FnOnce() + Send>) -> NewThread {
    let number = self.counter.fetch_add(1, Ordering::Relaxed).wrapping_add(1);
    let threads = self.threads.clone();
    NewThread::new(format!("{}-{number}", self.name), move |name| match threads {
      | Some(threads) => threads.spawn(name, task),
      | None => {
        let cause = UnsupportedOperationException::new(String::from("the platform has no threads"));
        Err(NoThread::new(Box::new(cause)))
      },
    })
  }
}
