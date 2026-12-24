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

//! A thread that did not start.

use alloc::boxed::Box;
use core::error::Error;
use core::fmt;

#[cfg(test)]
#[path = "no_thread_test.rs"]
mod tests;

/// Says that a platform could not start a thread, and why.
///
/// Plays the part of the `OutOfMemoryError` that `Thread.start` throws in
/// Java. Pekko's scheduler catches it when it replaces its thread
/// (`LightArrayRevolverScheduler.scala:316-322`).
pub struct NoThread {
  cause: Box<dyn Error + Send + Sync>,
}

impl NoThread {
  /// Creates the error with the reason the platform gave.
  pub fn new(cause: Box<dyn Error + Send + Sync>) -> Self {
    Self { cause }
  }

  /// Returns why the thread did not start.
  pub fn cause(&self) -> &(dyn Error + Send + Sync + 'static) {
    &*self.cause
  }
}

impl fmt::Debug for NoThread {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.debug_struct("NoThread").field("cause", &self.cause).finish()
  }
}

impl fmt::Display for NoThread {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    write!(f, "unable to start a thread: {}", self.cause)
  }
}

impl Error for NoThread {
  fn source(&self) -> Option<&(dyn Error + 'static)> {
    Some(&*self.cause)
  }
}
