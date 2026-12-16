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

//! Process-wide `ShutdownHooks` adaptor backed by OS shutdown handlers.

use alloc::boxed::Box;
use std::sync::{Arc, OnceLock};

use fraktor_actor_port::shutdown_hook::{ShutdownHookError, ShutdownHookId, ShutdownHooks};

use super::shutdown_hook_registry::ShutdownHookRegistry;
#[cfg(unix)]
use super::unix_signal_handler;
#[cfg(windows)]
use super::windows_ctrl_handler;

static GLOBAL_REGISTRY: OnceLock<ShutdownHookRegistry> = OnceLock::new();

fn global_registry() -> &'static ShutdownHookRegistry {
  GLOBAL_REGISTRY.get_or_init(ShutdownHookRegistry::new)
}

fn install_os_handlers() {
  #[cfg(unix)]
  unix_signal_handler::install();
  #[cfg(windows)]
  windows_ctrl_handler::install();
}

#[cfg(any(unix, windows))]
pub(super) fn run_process_shutdown_hooks() {
  global_registry().run_hooks();
}

/// Process-wide [`ShutdownHooks`] implementation backed by OS shutdown handlers.
///
/// On Unix, the first `add_hook` lazily installs an `atexit` handler and an
/// async-signal-safe self-pipe watcher for `SIGTERM` and `SIGINT`. On Windows,
/// it installs `atexit` and `SetConsoleCtrlHandler`. Mirrors Pekko's
/// `JVMShutdownHooks` (`CoordinatedShutdown.scala:371-383`).
#[derive(Clone, Copy, Debug, Default)]
pub struct StdShutdownHooks;

impl StdShutdownHooks {
  /// Returns a shared handle to the process-wide shutdown hook registry.
  #[must_use]
  pub fn shared() -> Arc<dyn ShutdownHooks> {
    Arc::new(Self)
  }
}

impl ShutdownHooks for StdShutdownHooks {
  fn add_hook(
    &self,
    name: &str,
    hook: Box<dyn FnOnce() + Send + 'static>,
  ) -> Result<ShutdownHookId, ShutdownHookError> {
    install_os_handlers();
    global_registry().add_hook(name, hook)
  }

  fn remove_hook(&self, id: ShutdownHookId) -> Result<bool, ShutdownHookError> {
    global_registry().remove_hook(id)
  }
}
