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

//! A thread that has not started.

use alloc::boxed::Box;
use alloc::string::String;
use core::fmt;

use super::no_thread::NoThread;

#[cfg(test)]
#[path = "new_thread_test.rs"]
mod tests;

/// What starts the thread that it gets the name of.
type Start = Box<dyn FnOnce(&str) -> Result<(), NoThread> + Send>;

/// A thread that has its name and its task, and has not started.
///
/// Plays the part of the `java.lang.Thread` that a
/// `java.util.concurrent.ThreadFactory` returns. Whoever asked the factory for
/// the thread starts it, and hears there that the platform refuses it, as
/// Pekko's scheduler does (`LightArrayRevolverScheduler.scala:267,373`).
///
/// The task of a thread that is dropped before it starts never runs.
#[must_use = "the task of a thread runs only once the thread starts"]
pub struct NewThread {
  name: String,
  start: Start,
}

impl NewThread {
  /// Creates a thread called `name`, which `start` starts under that name. The
  /// task belongs to `start`.
  pub fn new<F>(name: String, start: F) -> Self
  where
    F: FnOnce(&str) -> Result<(), NoThread> + Send + 'static,
  {
    Self { name, start: Box::new(start) }
  }

  /// Returns the name of the thread.
  pub fn name(&self) -> &str {
    &self.name
  }

  /// Starts the thread, which then runs its task.
  ///
  /// # Errors
  ///
  /// Returns why the platform could not start the thread, where the JVM's
  /// `Thread.start` throws an `OutOfMemoryError`. The task has not run then, and
  /// will not.
  pub fn start(self) -> Result<(), NoThread> {
    (self.start)(&self.name)
  }
}

impl fmt::Debug for NewThread {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.debug_struct("NewThread").field("name", &self.name).finish_non_exhaustive()
  }
}
