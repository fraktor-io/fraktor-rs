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

use crate::kernel::actor::actor_system::{ActorSystem, WeakActorSystem};
use crate::kernel::sync::Arc;
use fraktor_actor_port::thread::ThreadFactory;

#[cfg(test)]
#[path = "platform_test.rs"]
mod tests;

impl ActorSystem {
  /// Returns how many whole seconds the system has been up.
  ///
  /// Mirrors `ActorSystem.uptime` (`ActorSystem.scala:576`), which counts
  /// from the time the system was created. The port reads the monotonic
  /// time of the system's shard boundary, so a clock fixed with
  /// [`ClockSetup`](crate::kernel::actor::setup::ClockSetup) for the timers does not move it. On a
  /// boundary that reports no platform time, no time can be seen to pass,
  /// and the uptime stays 0.
  pub fn uptime(&self) -> u64 {
    let now = self.boundary.upgrade().and_then(|boundary| boundary.monotonic_time());
    self.platform.uptime(now)
  }

  /// Returns the factory of the system's threads.
  ///
  /// Mirrors `ActorSystem.threadFactory` (`ActorSystem.scala:783`). The
  /// factory is a [`MonitorableThreadFactory`] with the name of the system
  /// (`ActorSystem.scala:926-927`), which a receiver finds out through
  /// [`Any`](core::any::Any) when it wants a copy with a name of its own. It
  /// works after the system has ended. On a platform without threads every
  /// start is refused.
  ///
  /// [`MonitorableThreadFactory`]: crate::kernel::dispatch::thread_pool_builder::MonitorableThreadFactory
  pub fn thread_factory(&self) -> Arc<dyn ThreadFactory> {
    self.platform.shared_thread_factory()
  }
}

impl WeakActorSystem {
  /// Returns the factory of the system's threads, as
  /// [`ActorSystem::thread_factory`] does, from a handle an actor holds.
  ///
  /// Mirrors `context.system.threadFactory`.
  ///
  /// # Panics
  ///
  /// Panics when the system is gone.
  pub fn thread_factory(&self) -> Arc<dyn ThreadFactory> {
    self.upgrade().platform().shared_thread_factory()
  }
}
