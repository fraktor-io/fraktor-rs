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

//! The threads of the standard library.

use std::thread;

use fraktor_actor_port::thread::{NoThread, ThreadSpawner};

#[cfg(test)]
#[path = "std_thread_spawner_test.rs"]
mod tests;

/// A [`ThreadSpawner`] that starts threads of the operating system.
///
/// A thread of the standard library does not keep the process alive, and a
/// panic ends only the thread it happens on. Rust has no name with a NUL byte
/// for a thread, so such a byte is left out of the name.
pub struct StdThreadSpawner;

impl ThreadSpawner for StdThreadSpawner {
  fn spawn(&self, name: &str, task: Box<dyn FnOnce() + Send>) -> Result<(), NoThread> {
    let started = thread::Builder::new().name(name.replace('\0', "")).spawn(task);
    started.map(drop).map_err(|error| NoThread::new(Box::new(error)))
  }
}
