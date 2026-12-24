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

//! The port that starts a thread of the platform.

use alloc::boxed::Box;

use super::no_thread::NoThread;

/// Starts the threads of a platform that has them.
///
/// Plays the part of `new Thread(task, name).start()`. The kernel knows no
/// threads, so the adaptor of a platform that has them provides one of these.
/// The kernel builds its [`ThreadFactory`](super::ThreadFactory) on it, which
/// chooses the names.
pub trait ThreadSpawner: Send + Sync {
  /// Starts a new thread called `name` that runs `task`.
  ///
  /// # Errors
  ///
  /// Returns why the platform could not start the thread. `task` has not run
  /// then, and will not.
  fn spawn(&self, name: &str, task: Box<dyn FnOnce() + Send>) -> Result<(), NoThread>;
}
