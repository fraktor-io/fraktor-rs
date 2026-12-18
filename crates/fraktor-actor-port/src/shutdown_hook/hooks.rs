// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2016-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! The port that registers and removes process shutdown hooks.

use alloc::boxed::Box;

use super::{ShutdownHookError, ShutdownHookId};

/// Registry of callbacks invoked when the host process begins shutting down.
///
/// Mirrors Pekko's `JVMShutdownHooks`
/// (`actor/src/main/scala/org/apache/pekko/actor/CoordinatedShutdown.scala:371-383`).
/// Placing this port in `fraktor-actor-port` keeps the actor kernel `no_std`
/// while letting boundaries supply either an OS-backed registry or a
/// deterministic registry for verification.
pub trait ShutdownHooks: Send + Sync {
  /// Registers `hook` under `name` and returns its [`ShutdownHookId`].
  ///
  /// # Errors
  ///
  /// Returns [`ShutdownHookError::ShutdownInProgress`] if process shutdown has
  /// already begun.
  fn add_hook(&self, name: &str, hook: Box<dyn FnOnce() + Send + 'static>)
    -> Result<ShutdownHookId, ShutdownHookError>;

  /// Removes the hook identified by `id`.
  ///
  /// Returns `Ok(true)` if the hook was registered and removed, or `Ok(false)`
  /// if it was already removed or unknown.
  ///
  /// # Errors
  ///
  /// Returns [`ShutdownHookError::ShutdownInProgress`] if process shutdown has
  /// already begun.
  fn remove_hook(&self, id: ShutdownHookId) -> Result<bool, ShutdownHookError>;
}
