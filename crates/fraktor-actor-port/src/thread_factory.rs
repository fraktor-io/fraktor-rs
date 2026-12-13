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

//! The port an actor system starts threads through.

use alloc::boxed::Box;

/// Starts new threads for an actor system.
///
/// Plays the part of the `java.util.concurrent.ThreadFactory` of Pekko's
/// `ActorSystem.threadFactory` (`ActorSystem.scala:85`), which a transport
/// or a library uses to run work on a thread of its own. The kernel knows
/// no threads, so the adaptor of a platform that has them provides one.
pub trait ThreadFactory: Send + Sync {
  /// Starts a new thread that runs `task`.
  ///
  /// Mirrors `threadFactory.newThread(task).start()`. A platform that
  /// cannot start a thread panics, as the JVM's `Thread.start` throws an
  /// `OutOfMemoryError`.
  fn spawn(&self, task: Box<dyn FnOnce() + Send>);
}
