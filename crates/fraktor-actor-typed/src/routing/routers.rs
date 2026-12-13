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

//! The factory of typed routers.

use crate::{behavior::Behavior, routing::PoolRouter};

/// Builds router behaviors.
///
/// Mirrors `org.apache.pekko.actor.typed.scaladsl.Routers`
/// (`scaladsl/Routers.scala:11-39`).
pub struct Routers;

impl Routers {
  /// Returns a pool that spawns `pool_size` children running `behavior`,
  /// and forwards the messages to them with round robin.
  ///
  /// A child that stops is removed from the pool; supervise `behavior` to
  /// have children restart on failure. When all children stopped, the pool
  /// stops itself. To stop the pool from the outside, stop it with
  /// `ActorContext::stop` from its parent.
  ///
  /// When a child stops, a message may still reach it, and be lost, before
  /// the pool sees that it stopped, so do not stop children arbitrarily.
  ///
  /// Mirrors `Routers.pool` (`scaladsl/Routers.scala:27-37`).
  ///
  /// # Panics
  ///
  /// Panics when `pool_size` is `0`, as Pekko throws
  /// `IllegalArgumentException`.
  #[must_use]
  pub fn pool<T: Send + 'static>(pool_size: usize, behavior: Behavior<T>) -> PoolRouter<T> {
    PoolRouter::new(pool_size, behavior)
  }
}
