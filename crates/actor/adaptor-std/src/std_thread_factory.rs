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

//! The thread factory of the standard library.

use std::sync::atomic::{AtomicU64, Ordering};
use std::thread;

use fraktor_actor_port::ThreadFactory;

#[cfg(test)]
#[path = "std_thread_factory_test.rs"]
mod tests;

/// A [`ThreadFactory`] that starts operating system threads named after
/// its system.
///
/// Mirrors the `MonitorableThreadFactory` of `ActorSystemImpl`
/// (`ActorSystem.scala:926-927`, `ThreadPoolBuilder.scala:235-261`): the
/// `n`-th thread it starts is named `<name>-<n>`, counting from 1. A thread
/// of the standard library does not keep the process alive, as Pekko's
/// daemonic threads do not, and a panic ends only the thread it happens
/// on.
pub struct StdThreadFactory {
  name: String,
  counter: AtomicU64,
}

impl StdThreadFactory {
  /// Creates a factory whose threads are named after `name`.
  pub fn new(name: &str) -> Self {
    Self { name: String::from(name), counter: AtomicU64::new(0) }
  }
}

impl ThreadFactory for StdThreadFactory {
  fn spawn(&self, task: Box<dyn FnOnce() + Send>) {
    let number = self.counter.fetch_add(1, Ordering::Relaxed) + 1;
    let started = thread::Builder::new().name(format!("{}-{number}", self.name)).spawn(task);
    if let Err(error) = started {
      panic!("unable to start thread [{}-{number}]: {error}", self.name);
    }
  }
}
