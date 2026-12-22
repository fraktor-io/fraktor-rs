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

//! Configuration for process shutdown hooks of an actor system.

use crate::kernel::actor::setup::Setup;

/// Decides whether the actor system registers process shutdown hooks.
///
/// Mirrors `pekko.jvm-shutdown-hooks` (`reference.conf:95`,
/// `ActorSystem.Settings.JvmShutdownHooks` in `ActorSystem.scala:444`).
/// The default is on (`true`). When off (`false`), [`CoordinatedShutdown`]
/// does not register its system shutdown hook even when
/// `run-by-jvm-shutdown-hook` is on, while user calls to
/// [`CoordinatedShutdown::add_cancellable_jvm_shutdown_hook`] still register
/// hooks on the boundary's [`ShutdownHooks`] registry.
///
/// [`CoordinatedShutdown`]: crate::kernel::actor::actor_system::coordinated_shutdown::CoordinatedShutdown
/// [`CoordinatedShutdown::add_cancellable_jvm_shutdown_hook`]: crate::kernel::actor::actor_system::coordinated_shutdown::CoordinatedShutdown::add_cancellable_jvm_shutdown_hook
/// [`ShutdownHooks`]: fraktor_actor_port::shutdown_hook::ShutdownHooks
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ShutdownHooksSettings {
  jvm_shutdown_hooks: bool,
}

impl Setup for ShutdownHooksSettings {}

impl Default for ShutdownHooksSettings {
  fn default() -> Self {
    Self::defaults()
  }
}

impl ShutdownHooksSettings {
  /// Returns the default setting, which enables system shutdown hooks.
  pub const fn defaults() -> Self {
    Self::new(true)
  }

  /// Creates a setting that enables system shutdown hooks when
  /// `jvm_shutdown_hooks` is true.
  pub const fn new(jvm_shutdown_hooks: bool) -> Self {
    Self { jvm_shutdown_hooks }
  }

  /// Returns whether system shutdown hooks are enabled
  /// (`pekko.jvm-shutdown-hooks`).
  pub const fn jvm_shutdown_hooks(&self) -> bool {
    self.jvm_shutdown_hooks
  }
}
