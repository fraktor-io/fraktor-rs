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

//! The factory of the threads of an actor system.

use alloc::boxed::Box;
use core::any::Any;

use super::new_thread::NewThread;

/// Makes the threads of an actor system.
///
/// Plays the part of the `java.util.concurrent.ThreadFactory` of Pekko's
/// `ActorSystem.threadFactory` (`ActorSystem.scala:783`), which a transport
/// or a library uses to run work on a thread of its own.
///
/// A receiver can ask, through [`Any`], whether the factory is one that it
/// knows, as Pekko's pools do to give the factory of the system a name of
/// their own (`AbstractDispatcher.scala:517-520`).
pub trait ThreadFactory: Any + Send + Sync {
  /// Returns a new thread for `task`, which runs once the thread is
  /// [started](NewThread::start).
  ///
  /// Mirrors `ThreadFactory.newThread`.
  fn new_thread(&self, task: Box<dyn FnOnce() + Send>) -> NewThread;
}
