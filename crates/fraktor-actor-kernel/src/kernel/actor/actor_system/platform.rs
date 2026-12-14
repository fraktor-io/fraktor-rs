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

//! What an actor system takes from its platform: the time it has been up
//! and the factory of its threads.

use crate::kernel::actor::actor_system::ActorSystem;
use crate::kernel::sync::Arc;
use fraktor_actor_port::shutdown_hook::ShutdownHooks;
use fraktor_actor_port::ThreadFactory;

#[cfg(test)]
#[path = "platform_test.rs"]
mod tests;

impl ActorSystem {
  /// Returns how many whole seconds the system has been up.
  ///
  /// Mirrors `ActorSystem.uptime` (`ActorSystem.scala:576`), which counts
  /// from the time the system was created. The port reads the monotonic
  /// time of the system's shard boundary, so a clock installed with
  /// [`set_clock`](Self::set_clock) for the timers does not move it. On a
  /// boundary that reports no platform time, no time can be seen to pass,
  /// and the uptime stays 0.
  pub fn uptime(&self) -> u64 {
    let now = self.boundary.upgrade().and_then(|boundary| boundary.monotonic_time());
    self.platform.uptime(now)
  }

  /// Returns the factory of the system's threads, when its platform has
  /// threads.
  ///
  /// Mirrors `ActorSystem.threadFactory` (`ActorSystem.scala:783`), which
  /// names the threads it starts after the system. The factory is the one
  /// the shard boundary gave the system when it started; a boundary without
  /// threads gives none.
  pub fn thread_factory(&self) -> Option<Arc<dyn ThreadFactory>> {
    self.platform.thread_factory()
  }

  /// Returns the process shutdown hook registry supplied by the shard boundary.
  pub(crate) fn shutdown_hooks(&self) -> Option<Arc<dyn ShutdownHooks>> {
    self.platform.shutdown_hooks()
  }
}
